# main.py
import asyncio
import json
import traceback

from fastapi import FastAPI, Depends as FastAPIDepends, Request, status, HTTPException, BackgroundTasks
from redis import exceptions as redis_exceptions  #
from typing import AsyncGenerator  #
from contextlib import asynccontextmanager  #
from sse_starlette import EventSourceResponse  #

from __init__ import logger
from config import SCENARIO_CONFIGS, REDIS_KEY_CUSTOM_PREFIX  #
from redis_setup import init_redis_pool, get_redis_conn, load_lua_scripts_to_redis, redis_pool  #
from models import InferRequest  #
from rate_limiter import RateLimiter  #


# --- FastAPI应用生命周期上下文管理器 ---
# --- FastAPI Application Lifespan Context Manager ---
@asynccontextmanager  #
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:  #
    """
    FastAPI应用的生命周期管理器。
    在应用启动时初始化资源，在关闭时清理资源。
    Lifespan manager for the FastAPI application.
    Initializes resources on startup and cleans them up on shutdown.
    """
    logger.info("应用启动：正在初始化资源...")  # Application startup: Initializing resources...
    await init_redis_pool()  #
    # "Redis pool initialized." 消息在 init_redis_pool 内部打印

    try:
        redis_conn_for_startup = await get_redis_conn()  #

        # --- 重置并发计数器 ---
        # --- Resetting Concurrency Counters ---
        logger.info(
            "应用启动：正在重置所有场景的并发计数器...")  # Application startup: Resetting concurrency counters for all scenarios...
        keys_to_reset = [f"{REDIS_KEY_CUSTOM_PREFIX}{scenario_id}" for scenario_id in SCENARIO_CONFIGS.keys()]  #
        if keys_to_reset:
            try:
                deleted_count = await redis_conn_for_startup.delete(*keys_to_reset)
                logger.info(
                    f"已成功删除 {deleted_count} 个并发计数键 (场景: {list(SCENARIO_CONFIGS.keys())})。")  # Successfully deleted ... concurrency counter keys.
            except redis_exceptions.RedisError as e_delete:
                logger.info(
                    f"警告：删除Redis并发计数键时出错：{e_delete}")  # WARNING: Error while deleting Redis concurrency keys.
        else:
            logger.info("没有配置场景，无需重置并发计数键。")  # No scenarios configured, no concurrency keys to reset.
        # --- 重置逻辑结束 ---

        # load_lua_scripts_to_redis 会更新全局的SHA变量
        await load_lua_scripts_to_redis(redis_conn_for_startup)  #
        # "Lua scripts loaded into Redis." 消息在 load_lua_scripts_to_redis 内部打印
    except redis_exceptions.ConnectionError as e:  #
        logger.info(f"严重：启动时无法连接到Redis：{e}")  # CRITICAL: Could not connect to Redis on startup
        # 根据策略，如果Redis不可用，您可能希望退出应用程序
    except Exception as e:  #
        logger.info(
            f"严重：启动时加载Lua脚本或重置计数器出错：{e}")  # CRITICAL: Error loading Lua scripts or resetting counters on startup
        # 根据策略，您可能希望退出

    yield  #

    logger.info("应用关闭：正在清理资源...")  # Application shutdown: Cleaning up resources...
    if redis_pool:  #
        await redis_pool.disconnect()  #
        logger.info("Redis连接池已断开。")  # Redis pool disconnected.


# --- FastAPI应用设置 ---
# --- FastAPI Application Setup ---
app = FastAPI(title="速率限制服务", lifespan=lifespan)  #

rate_limiter_dependency = RateLimiter()  #


# --- 示例端点 ---
# --- Example Endpoints ---
@app.get("/")  #
async def read_root():  #
    """
    根端点，返回欢迎消息。
    Root endpoint, returns a welcome message.
    """
    return {"message": "欢迎来到速率限制服务。"}  # Welcome to the rate-limited service.


limiter = RateLimiter()


async def release(acquired_info, body_data):
    if acquired_info and acquired_info.get("keys_to_release"):
        await limiter.release_concurrency(acquired_info["keys_to_release"])
        logger.info(f"ENDPOINT (Manual): Released concurrency for keys: {acquired_info['keys_to_release']}")
    elif acquired_info is None:
        # This means acquisition failed before returning normally (e.g. bad scenario_id before script call)
        # or an exception occurred very early in acquire_concurrency.
        logger.info(
            f"ENDPOINT (Manual): No acquisition info, so no keys to release for scenario '{body_data.scenario_id}'.")


@app.post("/gateway/infer")
async def process_item_manual_control(request: Request, body_data: InferRequest, background_task: BackgroundTasks):  #
    acquired_info = None
    try:
        # 1. Acquire concurrency
        acquired_info = await limiter.acquire_concurrency(body_data.scenario_id)
        background_task.add_task(release, acquired_info, body_data)

        # You can access acquired_info["effective_scenario_id"], etc.
        effective_scenario_id = acquired_info["effective_scenario_id"]
        original_scenario_id = acquired_info["original_scenario_id"]

        logger.info(
            f"ENDPOINT (Manual): Processing for original_scenario_id='{original_scenario_id}', effective_scenario_id='{effective_scenario_id}'")  #

        if body_data.stream:
            async def gen():
                for i in range(10):
                    await asyncio.sleep(0.5)  #
                    yield json.dumps({  #
                        "message": f"Processing successful for effective scenario {effective_scenario_id} (original: {original_scenario_id}).",
                        #
                        "original_scenario_id": original_scenario_id,  #
                        "effective_scenario_id": effective_scenario_id,  #
                        "user_prompt": body_data.user_prompt  #
                    }, ensure_ascii=False)

            return EventSourceResponse(gen(), media_type="text/event-stream")
        else:
            # Simulate work
            await asyncio.sleep(5)  #

            return {  #
                "message": f"Processing successful for effective scenario {effective_scenario_id} (original: {original_scenario_id}).",
                #
                "original_scenario_id": original_scenario_id,  #
                "effective_scenario_id": effective_scenario_id,  #
                "user_prompt": body_data.user_prompt  #
            }

    except HTTPException:
        # HTTPException from acquire_concurrency (e.g., 429 Too Many Requests)
        # should be re-raised to be properly handled by FastAPI
        raise
    except Exception as e:
        # Handle any other unexpected errors during processing
        logger.info(f"Error in manual_infer endpoint: {e}")
        traceback.logger.info_exc()
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Internal processing error.")
    finally:
        ...
        # 2. Release concurrency
        # if acquired_info and acquired_info.get("keys_to_release"):
        #     await limiter.release_concurrency(acquired_info["keys_to_release"])
        #     logger.info(f"ENDPOINT (Manual): Released concurrency for keys: {acquired_info['keys_to_release']}")
        # elif acquired_info is None:
        #     # This means acquisition failed before returning normally (e.g. bad scenario_id before script call)
        #     # or an exception occurred very early in acquire_concurrency.
        #     logger.info(
        #         f"ENDPOINT (Manual): No acquisition info, so no keys to release for scenario '{body_data.scenario_id}'.")


if __name__ == "__main__":  #
    # 在Windows上如果使用asyncio与ProactorEventLoop，设置事件循环策略是一个好习惯
    import sys
    import uvicorn

    if sys.platform == "win32" and sys.version_info >= (3, 8):
        asyncio.set_event_loop_policy(asyncio.WindowsProactorEventLoopPolicy())
    uvicorn.run(app, host="0.0.0.0", port=8000)  #
