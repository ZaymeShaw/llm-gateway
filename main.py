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
from config import SCENARIO_CONFIGS, REDIS_KEY_CUSTOM_PREFIX
from redis_setup import init_redis_pool, get_redis_conn, load_lua_scripts_to_redis, redis_pool
from models import InferRequest
from rate_limiter import RateLimiter


# --- FastAPI应用生命周期上下文管理器 ---
@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    logger.info("应用启动：正在初始化资源...")
    await init_redis_pool()

    try:
        redis_conn_for_startup = await get_redis_conn()
        logger.info(
            "应用启动：正在重置所有场景的并发计数器...")
        keys_to_reset = [f"{REDIS_KEY_CUSTOM_PREFIX}{scenario_id}" for scenario_id in SCENARIO_CONFIGS.keys()]
        if keys_to_reset:
            try:
                deleted_count = await redis_conn_for_startup.delete(*keys_to_reset)
                logger.info(
                    f"已成功删除 {deleted_count} 个并发计数键 (场景: {list(SCENARIO_CONFIGS.keys())})。")
            except redis_exceptions.RedisError as e_delete:
                logger.warning(
                    f"警告：删除Redis并发计数键时出错：{e_delete}")
        else:
            logger.info("没有配置场景，无需重置并发计数键。")

        await load_lua_scripts_to_redis(redis_conn_for_startup)
    except redis_exceptions.ConnectionError as e:
        logger.critical(f"严重：启动时无法连接到Redis：{e}")
    except Exception as e:
        logger.critical(
            f"严重：启动时加载Lua脚本或重置计数器出错：{e}")
        logger.error(traceback.format_exc())
    yield

    logger.info("应用关闭：正在清理资源...")
    if redis_pool:
        await redis_pool.disconnect()
        logger.info("Redis连接池已断开。")


# --- FastAPI应用设置 ---
app = FastAPI(title="速率限制服务", lifespan=lifespan)


# rate_limiter_dependency = RateLimiter() # This instance is not used if creating 'limiter' below

# --- 示例端点 ---
@app.get("/")
async def read_root():
    return {"message": "欢迎来到速率限制服务。"}


limiter = RateLimiter()  # Create an instance of RateLimiter


async def release_background_task(limiter_instance: RateLimiter, acquired_info: dict, scenario_id_for_log: str):
    """Helper function for background task to call release_concurrency."""
    if acquired_info and acquired_info.get("keys_to_release"):
        await limiter_instance.release_concurrency(acquired_info["keys_to_release"])
        # The detailed logging of counts is now inside release_concurrency.
        # This log confirms the background task initiated the release.
        logger.info(
            f"BACKGROUND_TASK: Initiated release for keys: {acquired_info['keys_to_release']} (Original scenario: '{scenario_id_for_log}')")
    elif acquired_info is None:
        logger.info(
            f"BACKGROUND_TASK: No acquisition info, so no keys to release for original scenario '{scenario_id_for_log}'.")


@app.post("/gateway/infer")
async def process_item_manual_control(request: Request, body_data: InferRequest, background_tasks: BackgroundTasks):
    acquired_info = None
    try:
        acquired_info = await limiter.acquire_concurrency(body_data.scenario_id)

        # Add release task to background
        # Pass the 'limiter' instance and necessary info to the background task wrapper
        background_tasks.add_task(release_background_task, limiter, acquired_info, body_data.scenario_id)

        effective_scenario_id = acquired_info["effective_scenario_id"]
        original_scenario_id = acquired_info["original_scenario_id"]

        logger.info(
            f"ENDPOINT_INFER: Processing for original_scenario_id='{original_scenario_id}', effective_scenario_id='{effective_scenario_id}'")

        if body_data.stream:
            async def gen():
                try:
                    for i in range(10):  # Simulate work for stream
                        await asyncio.sleep(0.1)  # Reduced sleep for faster testing if needed
                        yield json.dumps({
                            "message": f"Processing successful for effective scenario {effective_scenario_id} (original: {original_scenario_id}). Chunk {i + 1}",
                            "original_scenario_id": original_scenario_id,
                            "effective_scenario_id": effective_scenario_id,
                            "user_prompt": body_data.user_prompt
                        }, ensure_ascii=False)
                finally:
                    # This block might be useful if release needed to happen *after* stream,
                    # but background task handles it upon successful acquisition.
                    logger.debug(f"Stream finished for original_scenario_id='{original_scenario_id}'")

            return EventSourceResponse(gen(), media_type="text/event-stream")
        else:
            await asyncio.sleep(1)  # Reduced sleep for faster testing if needed

            return {
                "message": f"Processing successful for effective scenario {effective_scenario_id} (original: {original_scenario_id}).",
                "original_scenario_id": original_scenario_id,
                "effective_scenario_id": effective_scenario_id,
                "user_prompt": body_data.user_prompt
            }

    except HTTPException:
        # Re-raise HTTPExceptions (like 429 Too Many Requests from acquire_concurrency)
        # The background task for release won't run if acquire_concurrency fails here.
        # If acquire_concurrency partially acquired something before failing (not current design),
        # more complex cleanup would be needed.
        logger.warning(
            f"ENDPOINT_INFER: HTTPException for scenario '{body_data.scenario_id}'. Details in prior logs or client response.")
        raise
    except Exception as e:
        logger.error(f"ENDPOINT_INFER: Error for scenario '{body_data.scenario_id}': {e}")
        logger.error(traceback.format_exc())
        # If acquired_info exists here, it means acquire_concurrency succeeded but a later part of the endpoint failed.
        # The background task for release should still have been added.
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Internal processing error.")
    # No 'finally' block needed here for release if using background_tasks correctly,
    # as the task is added upon successful acquisition.


if __name__ == "__main__":
    import sys
    import uvicorn

    if sys.platform == "win32" and sys.version_info >= (3, 8):
        asyncio.set_event_loop_policy(asyncio.WindowsProactorEventLoopPolicy())
    uvicorn.run(app, host="0.0.0.0", port=8000)