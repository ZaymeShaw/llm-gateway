# main.py
import asyncio
import json
import traceback
from contextlib import asynccontextmanager
from typing import AsyncGenerator

from fastapi import FastAPI, Request, status as _status, HTTPException, BackgroundTasks
from fastapi.staticfiles import StaticFiles
from fastapi.openapi.docs import get_swagger_ui_html, get_redoc_html
from fastapi.responses import HTMLResponse, JSONResponse
from redis import exceptions as redis_exceptions
from sse_starlette import EventSourceResponse

from config import get_scenario_configs, get_redis_key_custom_prefix, is_degraded_mode_enabled
from get_logger import logger
from models import InferRequest
from rate_limiter import RateLimiter
from redis_setup import (
    init_redis_cluster, get_redis_conn, load_lua_scripts_to_redis,
    shutdown_redis_connection, RedisDegradedMode
)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    logger.info("应用启动：正在初始化资源...")

    try:
        await init_redis_cluster()
        async with get_redis_conn() as redis_conn:
            # 如果不是降级模式，才加载脚本和重置key
            if not isinstance(redis_conn, RedisDegradedMode):
                await load_lua_scripts_to_redis(redis_conn)

                logger.info("应用启动：正在重置所有场景的并发计数器...")
                scenario_configs = get_scenario_configs()
                redis_prefix = get_redis_key_custom_prefix()
                keys_to_reset = [f"{redis_prefix}{scenario_id}" for scenario_id in scenario_configs.keys()]

                if keys_to_reset:
                    try:
                        deleted_count = await redis_conn.delete(*keys_to_reset)
                        logger.info(f"已成功删除 {deleted_count} 个并发计数键")
                    except Exception as e:
                        logger.warning(f"删除Redis并发计数键时出错: {e}")
                        if is_degraded_mode_enabled():
                            logger.warning("将在降级模式下运行")
                        else:
                            logger.error("降级模式未启用，可能影响服务稳定性")
    except Exception as e:
        logger.error(f"启动时出错: {e}")
        logger.error(traceback.format_exc())

    yield

    logger.info("应用关闭：正在清理资源...")
    await shutdown_redis_connection()
    logger.info("应用关闭完成")


app = FastAPI(
    title="速率限制服务",
    lifespan=lifespan,
    docs_url=None,
    redoc_url=None
)

app.mount("/static", StaticFiles(directory="static"), name="static")

# 创建一个新的路由来提供 Swagger UI 文档
@app.get("/docs", include_in_schema=False)
async def custom_swagger_ui_html() -> HTMLResponse:
    """
    提供自定义的 Swagger UI 页面，从本地加载静态资源。
    """
    return get_swagger_ui_html(
        openapi_url=app.openapi_url,
        title=app.title + " - Swagger UI",
        oauth2_redirect_url=app.swagger_ui_oauth2_redirect_url,
        # 指定使用我们本地的 JS 和 CSS 文件
        swagger_js_url="/static/swagger-ui-5.24.0/dist/swagger-ui-bundle.js",
        swagger_css_url="/static/swagger-ui-5.24.0/dist/swagger-ui.css",
    )

# 创建一个新的路由来提供 ReDoc 文档
@app.get("/redoc", include_in_schema=False)
async def redoc_html() -> HTMLResponse:
    """
    提供自定义的 ReDoc 页面，从本地加载静态资源。
    """
    return get_redoc_html(
        openapi_url=app.openapi_url,
        title=app.title + " - ReDoc",
        # 指定使用我们本地的 JS 文件
        redoc_js_url="/static/redoc-2.5.0/redoc.standalone.js",
    )

limiter = RateLimiter()


async def release_background_task(
        limiter_instance: RateLimiter,
        acquired_info: dict,
        scenario_id_for_log: str
):
    """后台释放并发槽的任务"""
    if acquired_info and acquired_info.get("keys_to_release"):
        try:
            await limiter_instance.release_concurrency(acquired_info["keys_to_release"])
            logger.info(
                f"后台任务：已释放键 {acquired_info['keys_to_release']} "
                f"(场景: '{scenario_id_for_log}')"
            )
        except Exception as e:
            logger.error(f"后台释放任务失败: {e}")
    else:
        logger.debug(f"后台任务：场景 '{scenario_id_for_log}' 没有需要释放的键")


@app.get("/health")
async def health_check():
    """健康检查端点，执行实时检查"""
    degraded_mode_enabled = is_degraded_mode_enabled()
    redis_is_healthy = False

    try:
        async with get_redis_conn() as conn:
            # 如果 get_redis_conn 返回的是降级模式的客户端，说明真实连接有问题
            if not isinstance(conn, RedisDegradedMode):
                await conn.ping()
                redis_is_healthy = True
    except redis_exceptions.ConnectionError:
        redis_is_healthy = False
    except Exception as e:
        logger.error(f"健康检查ping失败: {e}")
        redis_is_healthy = False

    health_status = {
        "status": "healthy" if redis_is_healthy else ("degraded" if degraded_mode_enabled else "unhealthy"),
        "redis_connected": redis_is_healthy,
        "degraded_mode_enabled": degraded_mode_enabled,
        "service": "operational"
    }

    if not redis_is_healthy:
        if degraded_mode_enabled:
            health_status["message"] = "Redis连接不可用，运行在降级模式，限流检查已绕过"
        else:
            health_status["message"] = "Redis连接不可用，降级模式未启用，服务可能不稳定"

    return health_status


@app.get("/metrics", tags=["监控"])
async def get_metrics():
    """
    以JSON格式提供所有场景的详细、实时状态指标。
    """
    final_metrics = {}
    scenario_configs = get_scenario_configs()
    redis_prefix = get_redis_key_custom_prefix()

    async with get_redis_conn() as redis_conn:
        if isinstance(redis_conn, RedisDegradedMode):
            return JSONResponse(
                status_code=_status.HTTP_503_SERVICE_UNAVAILABLE,
                content={"status": "error", "message": "Metrics are unavailable in Redis degraded mode."}
            )

        # 1. 预处理：找出谁溢出到了谁
        overflow_consumers = {}
        target_scenarios = set()

        for scenario_id, config in scenario_configs.items():
            overflow_target = config.get("overflow_to_scenario")
            if overflow_target:
                if overflow_target not in overflow_consumers:
                    overflow_consumers[overflow_target] = []
                overflow_consumers[overflow_target].append(scenario_id)
                target_scenarios.add(overflow_target)

        # 2. 构造所有需要查询的Redis Keys
        keys_to_fetch = {}

        for scenario_id, config in scenario_configs.items():
            # 判断是否为目标场景（被其他场景借用的场景）
            is_target_scenario = scenario_id in target_scenarios
            overflow_target = config.get("overflow_to_scenario")

            if is_target_scenario:
                # 目标场景使用新的键结构
                tag = scenario_id
                self_key = f"{redis_prefix}{{{tag}}}:{scenario_id}_self"
                borrowed_key = f"{redis_prefix}{{{tag}}}:{scenario_id}_borrowed"

                keys_to_fetch[self_key] = ('target_self', scenario_id)
                keys_to_fetch[borrowed_key] = ('target_borrowed', scenario_id)
            else:
                # 非目标场景使用原有键结构
                if overflow_target:
                    tag = min(scenario_id, overflow_target)  # 统一tag
                else:
                    tag = scenario_id

                main_key = f"{redis_prefix}{{{tag}}}:{scenario_id}"
                keys_to_fetch[main_key] = ('main', scenario_id)

            # 如果场景有溢出配置，还需要获取借用使用量
            if overflow_target:
                tag = min(scenario_id, overflow_target)
                borrower_usage_key = f"{redis_prefix}{{{tag}}}:{scenario_id}_borrowed_from_{overflow_target}"
                keys_to_fetch[borrower_usage_key] = ('borrower_usage', scenario_id)

        if not keys_to_fetch:
            return JSONResponse(content={})

        # 3. 并发获取所有Key的值
        key_list = list(keys_to_fetch.keys())
        tasks = [redis_conn.get(key) for key in key_list]
        values = await asyncio.gather(*tasks, return_exceptions=True)

        # 4. 聚合计算每个场景的各项指标
        scenario_metrics = {}
        for scenario_id in scenario_configs:
            scenario_metrics[scenario_id] = {
                'main_usage': 0,  # 主要使用量（min部分）
                'borrower_usage': 0,  # 借用使用量（extra部分）
                'target_self_usage': 0,  # 目标场景自身使用量
                'target_borrowed_usage': 0,  # 目标场景被借用使用量
                'total_usage': 0  # 总使用量
            }

        # 处理Redis查询结果
        for i, value in enumerate(values):
            if isinstance(value, Exception) or value is None:
                continue

            key = key_list[i]
            purpose, scenario_id = keys_to_fetch[key]
            val = int(value)

            if purpose == 'main':
                scenario_metrics[scenario_id]['main_usage'] = val
            elif purpose == 'borrower_usage':
                scenario_metrics[scenario_id]['borrower_usage'] = val
            elif purpose == 'target_self':
                scenario_metrics[scenario_id]['target_self_usage'] = val
            elif purpose == 'target_borrowed':
                scenario_metrics[scenario_id]['target_borrowed_usage'] = val

        # 5. 计算每个场景的总使用量和最终指标
        for scenario_id, config in scenario_configs.items():
            metrics = scenario_metrics[scenario_id]
            min_limit = config.get("min", 0)
            extra_allowance = config.get("extra", 0)
            overflow_target = config.get("overflow_to_scenario")
            is_target_scenario = scenario_id in target_scenarios

            # 计算总使用量
            if is_target_scenario:
                # 目标场景：总使用量 = 自身使用 + 被借用使用
                total_usage = metrics['target_self_usage'] + metrics['target_borrowed_usage']
                self_usage = metrics['target_self_usage']
                borrowed_from_others = metrics['target_borrowed_usage']  # 被其他场景借用的量
                borrowed_to_others = 0  # 目标场景本身不借用其他场景
            else:
                # 普通场景：总使用量 = 主要使用 + 借用使用
                total_usage = metrics['main_usage'] + metrics['borrower_usage']
                self_usage = metrics['main_usage']
                borrowed_from_others = 0
                borrowed_to_others = metrics['borrower_usage']  # 借用其他场景的量

            # 计算最大容量
            if overflow_target:
                max_limit = min_limit + extra_allowance
            else:
                max_limit = min_limit

            # 计算可用容量
            available = max(0, max_limit - total_usage)

            # 确定状态
            status = "available"
            if total_usage >= max_limit:
                status = "limited"
            elif total_usage >= min_limit:
                if overflow_target:
                    status = "overflowing"
                else:
                    status = "limited"

            # 构建最终指标
            final_metrics[scenario_id] = {
                "current": total_usage,
                "self_usage": self_usage,  # 自身使用量
                "borrowed_to_others": borrowed_to_others,  # 借用给其他场景的量
                "borrowed_from_others": borrowed_from_others,  # 被其他场景借用的量
                "min": min_limit,
                "max": max_limit,
                "available": available,
                "status": status,
                "is_target_scenario": is_target_scenario,
                "overflow_to": overflow_target,
                "consumers": overflow_consumers.get(scenario_id, [])  # 谁在借用这个场景
            }

    return final_metrics


@app.post("/gateway/infer")
async def process_item_manual_control(
        request: Request,
        body_data: InferRequest,
        background_tasks: BackgroundTasks
):
    """主要的推理端点"""
    acquired_info = None
    try:
        acquired_info = await limiter.acquire_concurrency(body_data.scenario_id)

        # 添加后台释放任务
        if acquired_info.get("keys_to_release"):
            background_tasks.add_task(
                release_background_task,
                limiter,
                acquired_info,
                body_data.scenario_id
            )

        effective_scenario_id = acquired_info.get("effective_scenario_id")
        original_scenario_id = acquired_info.get("original_scenario_id")
        acquisition_status = acquired_info.get("status", "unknown")

        logger.info(
            f"推断接口：正在处理 original_scenario_id='{original_scenario_id}', "
            f"effective_scenario_id='{effective_scenario_id}', status='{acquisition_status}'"
        )

        # 实时检查Redis健康状态用于响应
        redis_is_currently_healthy = True
        if acquisition_status.endswith("_bypassed"):
            redis_is_currently_healthy = False

        response_payload_base = {
            "original_scenario_id": original_scenario_id,
            "effective_scenario_id": effective_scenario_id,
            "user_prompt": body_data.user_prompt,
            "acquisition_status": acquisition_status,
            "redis_healthy": redis_is_currently_healthy,
            "rate_limit_bypassed": acquisition_status.endswith("_bypassed")
        }

        if acquired_info.get("message"):
            response_payload_base["rate_limit_message"] = acquired_info["message"]

        if body_data.stream:
            async def gen():
                try:
                    for i in range(10):
                        await asyncio.sleep(0.5)
                        chunk_data = response_payload_base.copy()
                        chunk_data["message"] = (
                            f"有效场景 {effective_scenario_id} "
                            f"(原始场景: {original_scenario_id}) 处理成功。数据块 {i + 1}"
                        )
                        yield json.dumps(chunk_data, ensure_ascii=False)
                finally:
                    logger.debug(
                        f"推断接口流式响应结束：original_scenario_id='{original_scenario_id}'"
                    )

            return EventSourceResponse(gen(), media_type="text/event-stream")
        else:
            await asyncio.sleep(5)
            final_data = response_payload_base.copy()
            final_data["message"] = (
                f"有效场景 {effective_scenario_id} "
                f"(原始场景: {original_scenario_id}) 处理成功。"
            )
            return final_data

    except HTTPException:
        logger.warning(
            f"推断接口：场景 '{body_data.scenario_id}' 发生 HTTPException"
        )
        raise
    except Exception as e:
        logger.error(
            f"推断接口：场景 '{body_data.scenario_id}' 处理出错: {e}",
            exc_info=True
        )
        raise HTTPException(
            status_code=_status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="内部处理错误"
        )


if __name__ == "__main__":
    import sys
    import uvicorn

    if sys.platform == "win32" and sys.version_info >= (3, 8):
        asyncio.set_event_loop_policy(asyncio.WindowsProactorEventLoopPolicy())

    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        reload=False,
        log_level="info"
    )