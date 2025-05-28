# main.py
import asyncio
import json
import traceback

from fastapi import FastAPI, Depends as FastAPIDepends, Request, status, HTTPException, BackgroundTasks
from redis import exceptions as redis_exceptions
from typing import AsyncGenerator
from contextlib import asynccontextmanager
from sse_starlette import EventSourceResponse

from get_logger import logger
# 更新的导入：使用访问器函数
from config import get_scenario_configs, get_redis_key_custom_prefix
from redis_setup import init_redis_pool, get_redis_conn, load_lua_scripts_to_redis, shutdown_redis_pool
from models import InferRequest
from rate_limiter import RateLimiter


# --- FastAPI应用生命周期上下文管理器 ---
@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    logger.info("应用启动：正在初始化资源...")
    try:
        await init_redis_pool()  # 初始化连接池

        # 连接池初始化后获取用于启动任务的连接
        redis_conn_for_startup = await get_redis_conn()
        logger.info("应用启动：正在重置所有场景的并发计数器...")
        # 使用访问器函数获取配置
        scenario_configs = get_scenario_configs()
        redis_prefix = get_redis_key_custom_prefix()
        keys_to_reset = [f"{redis_prefix}{scenario_id}" for scenario_id in scenario_configs.keys()]

        if keys_to_reset:
            try:
                deleted_count = await redis_conn_for_startup.delete(*keys_to_reset)
                logger.info(
                    f"已成功删除 {deleted_count} 个并发计数键 (场景: {list(scenario_configs.keys())})。")
            except redis_exceptions.RedisError as e_delete:
                logger.warning(
                    f"警告：删除Redis并发计数键时出错：{e_delete}")
        else:
            logger.info("没有配置场景，无需重置并发计数键。")

        await load_lua_scripts_to_redis(redis_conn_for_startup)
    except redis_exceptions.ConnectionError as e:
        logger.critical(f"严重：启动时无法连接到Redis：{e}")
        raise
    except Exception as e:
        logger.critical(
            f"严重：启动时加载Lua脚本或重置计数器出错：{e}")
        logger.error(traceback.format_exc())
        raise
    yield

    logger.info("应用关闭：正在清理资源...")
    await shutdown_redis_pool()
    logger.info("Redis连接池已通过 lifespan 清理。")


# --- FastAPI应用设置 ---
app = FastAPI(title="速率限制服务", lifespan=lifespan)

limiter = RateLimiter()  # 创建 RateLimiter 实例


async def release_background_task(limiter_instance: RateLimiter, acquired_info: dict, scenario_id_for_log: str):
    """用于后台任务调用 release_concurrency 的辅助函数。"""
    if acquired_info and acquired_info.get("keys_to_release"):
        await limiter_instance.release_concurrency(acquired_info["keys_to_release"])
        logger.info(
            f"后台任务：已为键 {acquired_info['keys_to_release']} (原始场景: '{scenario_id_for_log}') 发起释放操作。")
    elif acquired_info is None:
        logger.info(
            f"后台任务：没有包含 keys_to_release 的获取信息，因此没有为原始场景 '{scenario_id_for_log}' 释放的键。这可能是由于 raise_on_limit=False。")
    elif not acquired_info.get("keys_to_release"):
        logger.info(
            f"后台任务：获取信息存在但没有 keys_to_release (例如 limit_reached_not_raised)，没有为原始场景 '{scenario_id_for_log}' 释放的键。")


@app.post("/gateway/infer")
async def process_item_manual_control(request: Request, body_data: InferRequest, background_tasks: BackgroundTasks):
    acquired_info = None
    try:
        # acquire_concurrency 方法内部将使用新的配置访问器
        acquired_info = await limiter.acquire_concurrency(body_data.scenario_id)

        if acquired_info is None: # 理论上不应发生，因为 acquire_concurrency 要么返回字典，要么抛出异常
            logger.error(f"推断接口：场景 '{body_data.scenario_id}' 的 acquire_concurrency 返回了 None，这是不期望的。")
            raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=f"获取场景 '{body_data.scenario_id}' 并发时发生内部错误。")


        if acquired_info.get("keys_to_release"):
            background_tasks.add_task(release_background_task, limiter, acquired_info, body_data.scenario_id)
        else:
            logger.info(
                f"推断接口：场景 '{body_data.scenario_id}' 没有获取到键 (状态: {acquired_info.get('status')})。未添加释放任务。")

        effective_scenario_id = acquired_info["effective_scenario_id"]
        original_scenario_id = acquired_info["original_scenario_id"]
        acquisition_status = acquired_info.get("status", "unknown")

        logger.info(
            f"推断接口：正在处理 original_scenario_id='{original_scenario_id}', effective_scenario_id='{effective_scenario_id}', status='{acquisition_status}'")

        response_payload_base = {
            "original_scenario_id": original_scenario_id,
            "effective_scenario_id": effective_scenario_id,
            "user_prompt": body_data.user_prompt,
            "acquisition_status": acquisition_status
        }

        if body_data.stream:
            async def gen():
                try:
                    for i in range(10):
                        await asyncio.sleep(0.1)
                        chunk_data = response_payload_base.copy()
                        chunk_data[
                            "message"] = f"有效场景 {effective_scenario_id} (原始场景: {original_scenario_id}) 处理成功。数据块 {i + 1}"
                        yield json.dumps(chunk_data, ensure_ascii=False)
                finally:
                    logger.debug(f"推断接口流式响应结束：original_scenario_id='{original_scenario_id}'")

            return EventSourceResponse(gen(), media_type="text/event-stream")
        else:
            await asyncio.sleep(1) # 模拟处理延迟
            final_data = response_payload_base.copy()
            final_data[
                "message"] = f"有效场景 {effective_scenario_id} (原始场景: {original_scenario_id}) 处理成功。"
            return final_data

    except HTTPException:
        # HTTPException 通常由 acquire_concurrency 内部或此处理器早期抛出
        # 日志记录应在抛出点或 acquire_concurrency 中处理
        logger.warning(
            f"推断接口：场景 '{body_data.scenario_id}' 发生 HTTPException。详细信息请查看先前日志或客户端响应。")
        raise
    except Exception as e:
        logger.error(f"推断接口：场景 '{body_data.scenario_id}' 处理出错: {e}", exc_info=True)
        # traceback.format_exc() 会被 exc_info=True 自动包含
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="内部处理错误。")


if __name__ == "__main__":
    import sys
    import uvicorn

    if sys.platform == "win32" and sys.version_info >= (3, 8):
        asyncio.set_event_loop_policy(asyncio.WindowsProactorEventLoopPolicy())
    # config.py 中的配置文件路径 ("config.json") 应该是正确的。
    uvicorn.run("main:app", host="0.0.0.0", port=8000,
                reload=False)  # 如果需要代码热重载，请使用 uvicorn 的 reload，而不是针对 config.json