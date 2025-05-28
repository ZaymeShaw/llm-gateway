# depends/main.py
import asyncio
import json
import traceback

from fastapi import FastAPI, Depends as FastAPIDepends, Request, status, HTTPException, BackgroundTasks
from redis import exceptions as redis_exceptions
from typing import AsyncGenerator
from contextlib import asynccontextmanager
from sse_starlette import EventSourceResponse

from get_logger import logger
# Updated import: Use accessor functions
from config import get_scenario_configs, get_redis_key_custom_prefix
from redis_setup import init_redis_pool, get_redis_conn, load_lua_scripts_to_redis, shutdown_redis_pool
from models import InferRequest
from rate_limiter import RateLimiter


# --- FastAPI应用生命周期上下文管理器 ---
@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    logger.info("应用启动：正在初始化资源...")
    try:
        await init_redis_pool()  # Initialize the pool

        # Get connection for startup tasks AFTER pool initialization
        redis_conn_for_startup = await get_redis_conn()
        logger.info(
            "应用启动：正在重置所有场景的并发计数器...")
        # Use accessor functions for config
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

limiter = RateLimiter()  # Create an instance of RateLimiter


async def release_background_task(limiter_instance: RateLimiter, acquired_info: dict, scenario_id_for_log: str):
    """Helper function for background task to call release_concurrency."""
    if acquired_info and acquired_info.get("keys_to_release"):
        await limiter_instance.release_concurrency(acquired_info["keys_to_release"])
        logger.info(
            f"BACKGROUND_TASK: Initiated release for keys: {acquired_info['keys_to_release']} (Original scenario: '{scenario_id_for_log}')")
    elif acquired_info is None:
        logger.info(
            f"BACKGROUND_TASK: No acquisition info with keys_to_release, so no keys to release for original scenario '{scenario_id_for_log}'. This might be due to raise_on_limit=False.")
    elif not acquired_info.get("keys_to_release"):
        logger.info(
            f"BACKGROUND_TASK: Acquisition info present but no keys_to_release (e.g. limit_reached_not_raised), no keys to release for original scenario '{scenario_id_for_log}'.")


@app.post("/gateway/infer")
async def process_item_manual_control(request: Request, body_data: InferRequest, background_tasks: BackgroundTasks):
    acquired_info = None
    try:
        # The acquire_concurrency method will internally use the new config accessors
        acquired_info = await limiter.acquire_concurrency(body_data.scenario_id)

        if acquired_info.get("keys_to_release"):
            background_tasks.add_task(release_background_task, limiter, acquired_info, body_data.scenario_id)
        else:
            logger.info(
                f"ENDPOINT_INFER: No keys acquired for scenario '{body_data.scenario_id}' (status: {acquired_info.get('status')}). No release task added.")

        effective_scenario_id = acquired_info["effective_scenario_id"]
        original_scenario_id = acquired_info["original_scenario_id"]
        acquisition_status = acquired_info.get("status", "unknown")

        logger.info(
            f"ENDPOINT_INFER: Processing for original_scenario_id='{original_scenario_id}', effective_scenario_id='{effective_scenario_id}', status='{acquisition_status}'")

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
                            "message"] = f"Processing successful for effective scenario {effective_scenario_id} (original: {original_scenario_id}). Chunk {i + 1}"
                        yield json.dumps(chunk_data, ensure_ascii=False)
                finally:
                    logger.debug(f"Stream finished for original_scenario_id='{original_scenario_id}'")

            return EventSourceResponse(gen(), media_type="text/event-stream")
        else:
            await asyncio.sleep(1)
            final_data = response_payload_base.copy()
            final_data[
                "message"] = f"Processing successful for effective scenario {effective_scenario_id} (original: {original_scenario_id})."
            return final_data

    except HTTPException:
        logger.warning(
            f"ENDPOINT_INFER: HTTPException for scenario '{body_data.scenario_id}'. Details in prior logs or client response.")
        raise
    except Exception as e:
        logger.error(f"ENDPOINT_INFER: Error for scenario '{body_data.scenario_id}': {e}")
        logger.error(traceback.format_exc())
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Internal processing error.")


if __name__ == "__main__":
    import sys
    import uvicorn

    if sys.platform == "win32" and sys.version_info >= (3, 8):
        asyncio.set_event_loop_policy(asyncio.WindowsProactorEventLoopPolicy())
    # If running this file directly (e.g. python depends/main.py from project root)
    # CWD will be project_root. 'depends.main:app' tells uvicorn where to find app.
    # The config file path in config.py ("depends/config.json") should be correct.
    uvicorn.run("depends.main:app", host="0.0.0.0", port=8000,
                reload=False)  # Use uvicorn's reload if desired for code, not for config.json