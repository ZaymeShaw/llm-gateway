# main.py
import asyncio
import json
import traceback
from contextlib import asynccontextmanager
from typing import AsyncGenerator

from fastapi import FastAPI, Request, status, HTTPException, BackgroundTasks
from redis import exceptions as redis_exceptions
from sse_starlette import EventSourceResponse

from config import (
    get_scenario_configs, get_redis_key_custom_prefix, is_degraded_mode_enabled,
    is_redis_cluster_enabled, get_redis_cluster_hash_tag # 新增导入
)
from get_logger import logger
from models import InferRequest
from rate_limiter import RateLimiter
from redis_setup import (
    init_redis_cluster, get_redis_conn, load_lua_scripts_to_redis,
    shutdown_redis_connection, redis_health_check_task, redis_connection_healthy
)


# --- FastAPI应用生命周期上下文管理器 ---
@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    logger.info("应用启动：正在初始化资源...") #

    health_check_task = asyncio.create_task(redis_health_check_task()) #

    try:
        await init_redis_cluster() #

        async with get_redis_conn() as redis_conn: #
            await load_lua_scripts_to_redis(redis_conn) #

            logger.info("应用启动：正在重置所有场景的并发计数器...") #
            scenario_configs = get_scenario_configs() #
            redis_prefix = get_redis_key_custom_prefix() #

            # --- 开始修改键名生成 ---
            hash_tag_segment = ""
            if is_redis_cluster_enabled():
                configured_tag = get_redis_cluster_hash_tag()
                if configured_tag and isinstance(configured_tag, str) and configured_tag.strip():
                    hash_tag_segment = f"{{{configured_tag.strip()}}}"
            # --- 结束修改键名生成 ---

            keys_to_reset = [f"{redis_prefix}{hash_tag_segment}{scenario_id}" for scenario_id in scenario_configs.keys()] #

            if keys_to_reset: #
                try:
                    deleted_count = await redis_conn.delete(*keys_to_reset) #
                    logger.info(f"已成功删除 {deleted_count} 个并发计数键") #
                except Exception as e:
                    logger.warning(f"删除Redis并发计数键时出错: {e}") #
                    if is_degraded_mode_enabled(): #
                        logger.warning("将在降级模式下运行") #
                    else:
                        logger.error("降级模式未启用，可能影响服务稳定性") #

    except redis_exceptions.ConnectionError as e: #
        logger.warning(f"启动时无法连接到Redis: {e}") #
        if is_degraded_mode_enabled(): #
            logger.warning("应用将在降级模式下启动，限流检查将被绕过") #
        else:
            logger.error("降级模式未启用，Redis连接失败可能导致服务不可用") #
    except Exception as e:
        logger.error(f"启动时出错: {e}") #
        logger.error(traceback.format_exc()) #

    yield #

    logger.info("应用关闭：正在清理资源...") #

    health_check_task.cancel() #
    try:
        await health_check_task #
    except asyncio.CancelledError: #
        pass #

    await shutdown_redis_connection() #
    logger.info("应用关闭完成") #


app = FastAPI( #
    title="速率限制服务", #
    lifespan=lifespan, #
    docs_url="/docs", #
    redoc_url="/redoc" #
)

limiter = RateLimiter() #


async def release_background_task( #
        limiter_instance: RateLimiter, #
        acquired_info: dict, #
        scenario_id_for_log: str #
):
    if acquired_info and acquired_info.get("keys_to_release"): #
        try:
            await limiter_instance.release_concurrency(acquired_info["keys_to_release"]) #
            logger.info( #
                f"后台任务：已释放键 {acquired_info['keys_to_release']} " #
                f"(场景: '{scenario_id_for_log}')" #
            )
        except Exception as e:
            logger.error(f"后台释放任务失败: {e}") #
    else:
        logger.debug(f"后台任务：场景 '{scenario_id_for_log}' 没有需要释放的键") #


@app.get("/health") #
async def health_check(): #
    is_healthy = redis_connection_healthy #
    degraded_mode_enabled = is_degraded_mode_enabled() #

    health_status = { #
        "status": "healthy" if is_healthy else ("degraded" if degraded_mode_enabled else "unhealthy"), #
        "redis_connected": redis_connection_healthy, #
        "degraded_mode_enabled": degraded_mode_enabled, #
        "service": "operational" #
    }

    if not is_healthy: #
        if degraded_mode_enabled: #
            health_status["message"] = "Redis连接不可用，运行在降级模式，限流检查已绕过" #
        else:
            health_status["message"] = "Redis连接不可用，降级模式未启用，服务可能不稳定" #

    return health_status #


@app.get("/metrics") #
async def get_metrics(): #
    try:
        scenario_configs = get_scenario_configs() #
        redis_prefix = get_redis_key_custom_prefix() #
        metrics = {} #

        # --- 开始修改键名生成 ---
        hash_tag_segment = ""
        if is_redis_cluster_enabled():
            configured_tag = get_redis_cluster_hash_tag()
            if configured_tag and isinstance(configured_tag, str) and configured_tag.strip():
                hash_tag_segment = f"{{{configured_tag.strip()}}}"
        # --- 结束修改键名生成 ---

        if not redis_connection_healthy and is_degraded_mode_enabled(): #
            for scenario_id, config in scenario_configs.items(): #
                metrics[scenario_id] = { #
                    "current": 0, #
                    "min": config["min"], #
                    "max": config["min"] + config.get("extra", 0), #
                    "available": config["min"], #
                    "status": "bypassed_due_to_redis_unavailable" #
                }
            return { #
                "redis_healthy": False, #
                "degraded_mode": True, #
                "scenarios": metrics, #
                "message": "Redis不可用，限流检查已绕过" #
            }

        async with get_redis_conn() as redis_conn: #
            for scenario_id, config in scenario_configs.items(): #
                key = f"{redis_prefix}{hash_tag_segment}{scenario_id}" #
                try:
                    current_count = int(await redis_conn.get(key) or 0) #
                    metrics[scenario_id] = { #
                        "current": current_count, #
                        "min": config["min"], #
                        "max": config["min"] + config.get("extra", 0), #
                        "available": max(0, config["min"] - current_count) #
                    }
                except Exception as e:
                    logger.error(f"获取场景 {scenario_id} 的度量失败: {e}") #
                    metrics[scenario_id] = {"error": str(e)} #

        return { #
            "redis_healthy": redis_connection_healthy, #
            "degraded_mode": False, #
            "scenarios": metrics #
        }
    except Exception as e:
        logger.error(f"获取度量失败: {e}") #
        return { #
            "error": "获取度量失败", #
            "redis_healthy": redis_connection_healthy, #
            "degraded_mode": is_degraded_mode_enabled() #
        }


@app.post("/gateway/infer") #
async def process_item_manual_control( #
        request: Request, #
        body_data: InferRequest, #
        background_tasks: BackgroundTasks #
):
    acquired_info = None #
    try:
        try:
            acquired_info = await limiter.acquire_concurrency(body_data.scenario_id) #
        except HTTPException: #
            raise #
        except Exception as e:
            logger.error(f"获取并发时发生意外错误: {e}") #
            if is_degraded_mode_enabled(): #
                logger.warning(f"意外错误发生，场景 '{body_data.scenario_id}' 绕过限流检查") #
                acquired_info = { #
                    "status": "unexpected_error_bypassed", #
                    "original_scenario_id": body_data.scenario_id, #
                    "effective_scenario_id": body_data.scenario_id, #
                    "keys_to_release": [], #
                    "message": "发生意外错误，已绕过限流检查" #
                }
            else:
                scenario_configs = get_scenario_configs() #
                if body_data.scenario_id in scenario_configs: #
                    raise_on_limit = scenario_configs[body_data.scenario_id].get("raise_on_limit", True) #
                    if raise_on_limit: #
                        raise HTTPException( #
                            status_code=status.HTTP_503_SERVICE_UNAVAILABLE, #
                            detail="速率限制服务暂时不可用" #
                        )
                acquired_info = { #
                    "status": "error_bypassed", #
                    "original_scenario_id": body_data.scenario_id, #
                    "effective_scenario_id": body_data.scenario_id, #
                    "keys_to_release": [] #
                }

        if acquired_info.get("keys_to_release"): #
            background_tasks.add_task( #
                release_background_task, #
                limiter, #
                acquired_info, #
                body_data.scenario_id #
            )

        effective_scenario_id = acquired_info.get("effective_scenario_id") #
        original_scenario_id = acquired_info.get("original_scenario_id") #
        acquisition_status = acquired_info.get("status", "unknown") #

        logger.info( #
            f"推断接口：正在处理 original_scenario_id='{original_scenario_id}', " #
            f"effective_scenario_id='{effective_scenario_id}', status='{acquisition_status}'" #
        )

        response_payload_base = { #
            "original_scenario_id": original_scenario_id, #
            "effective_scenario_id": effective_scenario_id, #
            "user_prompt": body_data.user_prompt, #
            "acquisition_status": acquisition_status, #
            "redis_healthy": redis_connection_healthy, #
            "rate_limit_bypassed": acquisition_status.endswith("_bypassed") #
        }

        if acquired_info.get("message"): #
            response_payload_base["rate_limit_message"] = acquired_info["message"] #

        if body_data.stream: #
            async def gen(): #
                try:
                    for i in range(10): #
                        await asyncio.sleep(0.5) #
                        chunk_data = response_payload_base.copy() #
                        chunk_data["message"] = ( #
                            f"有效场景 {effective_scenario_id} " #
                            f"(原始场景: {original_scenario_id}) 处理成功。数据块 {i + 1}" #
                        )
                        yield json.dumps(chunk_data, ensure_ascii=False) #
                finally:
                    logger.debug( #
                        f"推断接口流式响应结束：original_scenario_id='{original_scenario_id}'" #
                    )

            return EventSourceResponse(gen(), media_type="text/event-stream") #
        else:
            await asyncio.sleep(5) #
            final_data = response_payload_base.copy() #
            final_data["message"] = ( #
                f"有效场景 {effective_scenario_id} " #
                f"(原始场景: {original_scenario_id}) 处理成功。" #
            )
            return final_data #

    except HTTPException: #
        logger.warning( #
            f"推断接口：场景 '{body_data.scenario_id}' 发生 HTTPException" #
        )
        raise #
    except Exception as e:
        logger.error( #
            f"推断接口：场景 '{body_data.scenario_id}' 处理出错: {e}", #
            exc_info=True #
        )
        raise HTTPException( #
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, #
            detail="内部处理错误" #
        )


if __name__ == "__main__": #
    import sys #
    import uvicorn #

    if sys.platform == "win32" and sys.version_info >= (3, 8): #
        asyncio.set_event_loop_policy(asyncio.WindowsProactorEventLoopPolicy()) #

    uvicorn.run( #
        "main:app", #
        host="0.0.0.0", #
        port=8000, #
        reload=False, #
        log_level="info" #
    )