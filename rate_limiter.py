# depends/rate_limiter.py
import traceback
from typing import Dict, Any, List, Tuple

from fastapi import HTTPException, status
from redis import exceptions as redis_exceptions

from get_logger import logger
from config import get_scenario_configs, get_redis_key_custom_prefix, \
    get_default_redis_key_ttl_seconds, load_config_if_changed, is_degraded_mode_enabled
from redis_setup import get_redis_conn, load_lua_scripts_to_redis, get_loaded_script_shas, RedisDegradedMode, \
    redis_connection_healthy


class RateLimiter:
    """
    基于场景配置和Redis脚本的并发限流器
    支持Redis集群和降级模式
    """

    def __init__(self):
        self.degraded_mode_active = False

    async def _check_redis_health_and_decide_bypass(self, scenario_id: str) -> bool:
        """
        检查Redis健康状态，决定是否直接绕过限流
        返回True表示应该绕过限流，False表示继续限流检查
        """
        # 如果Redis连接不健康且启用了降级模式，直接绕过
        if not redis_connection_healthy and is_degraded_mode_enabled():
            logger.warning(f"Redis不可用，场景 '{scenario_id}' 绕过限流检查")
            return True

        # 如果Redis连接不健康且未启用降级模式，仍然尝试限流（会失败）
        if not redis_connection_healthy and not is_degraded_mode_enabled():
            logger.error(f"Redis不可用且降级模式未启用，场景 '{scenario_id}' 限流检查将失败")
            return False

        return False

    async def _get_script_shas_and_redis_conn(self) -> Tuple[str, str, Any]:
        """获取脚本SHA和Redis连接，处理脚本加载"""
        current_script_sha_attempt, current_script_sha_release = await get_loaded_script_shas()

        # 使用上下文管理器获取连接
        async with get_redis_conn() as redis_conn:
            # 检查是否在降级模式
            if isinstance(redis_conn, RedisDegradedMode):
                self.degraded_mode_active = True
                # 降级模式下使用固定的SHA
                return "attempt_sha_degraded", "release_sha_degraded", redis_conn
            else:
                self.degraded_mode_active = False

            if not current_script_sha_attempt or not current_script_sha_release:
                logger.warning("Lua脚本未加载，尝试重新加载...")
                try:
                    new_attempt_sha, new_release_sha = await load_lua_scripts_to_redis(redis_conn)
                    if not new_attempt_sha or not new_release_sha:
                        raise Exception("Lua脚本SHA在重新加载后仍然缺失")
                    current_script_sha_attempt, current_script_sha_release = new_attempt_sha, new_release_sha
                    logger.info("成功重新加载Lua脚本")
                except Exception as e:
                    logger.error(f"重新加载Lua脚本失败: {e}")
                    if not self.degraded_mode_active:
                        raise HTTPException(
                            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                            detail="速率限制服务暂时不可用"
                        )

            return current_script_sha_attempt, current_script_sha_release, redis_conn

    async def acquire_concurrency(self, original_scenario_id: str) -> Dict[str, Any]:
        """
        尝试为给定的场景ID获取一个并发槽
        """
        # 首先检查Redis健康状态，决定是否绕过限流
        should_bypass = await self._check_redis_health_and_decide_bypass(original_scenario_id)
        if should_bypass:
            return {
                "status": "redis_unavailable_bypassed",
                "original_scenario_id": original_scenario_id,
                "effective_scenario_id": original_scenario_id,
                "keys_to_release": [],
                "message": "Redis不可用，已绕过限流检查"
            }

        # 获取配置
        scenario_configs = get_scenario_configs()

        # 检查是否启用限流
        if original_scenario_id not in scenario_configs:
            logger.warning(f"无效的场景ID: '{original_scenario_id}'")
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"场景ID '{original_scenario_id}' 无效或缺失"
            )

        if not scenario_configs[original_scenario_id].get("enable_rate_limit", True):
            return {
                "status": "rate_limit_disabled",
                "original_scenario_id": original_scenario_id,
                "effective_scenario_id": original_scenario_id,
                "keys_to_release": []
            }

        try:
            # 获取脚本SHA和连接
            current_script_sha_attempt, _, redis_conn = await self._get_script_shas_and_redis_conn()

            redis_prefix = get_redis_key_custom_prefix()
            default_ttl = get_default_redis_key_ttl_seconds()

            config = scenario_configs[original_scenario_id]
            raise_on_limit_flag = config.get("raise_on_limit", True)

            scenario_key = f"{redis_prefix}{original_scenario_id}"
            scenario_min_val = config["min"]
            scenario_extra_to_borrow = config.get("extra", 0) if config.get("overflow_to_scenario") else 0

            overflow_scenario_id_cfg = config.get("overflow_to_scenario")
            overflow_scenario_key_arg = ""
            overflow_target_min_val = 0
            overflow_target_extra_val = 0
            is_overflow_target_extra_effective_str = "false"

            if overflow_scenario_id_cfg and overflow_scenario_id_cfg in scenario_configs:
                overflow_scenario_key_arg = f"{redis_prefix}{overflow_scenario_id_cfg}"
                overflow_config = scenario_configs[overflow_scenario_id_cfg]
                overflow_target_min_val = overflow_config["min"]
            elif overflow_scenario_id_cfg:
                logger.warning(f"溢出目标场景 '{overflow_scenario_id_cfg}' 未找到")
                scenario_extra_to_borrow = 0

            keys_for_attempt = [scenario_key]
            if overflow_scenario_key_arg:
                keys_for_attempt.append(overflow_scenario_key_arg)

            args_for_attempt = [
                scenario_min_val,
                scenario_extra_to_borrow,
                overflow_target_min_val,
                overflow_target_extra_val,
                is_overflow_target_extra_effective_str,
                default_ttl
            ]
            str_args_for_attempt = [str(arg) for arg in args_for_attempt]

            # 执行脚本
            async with get_redis_conn() as conn:
                result = await conn.evalsha(
                    current_script_sha_attempt,
                    len(keys_for_attempt),
                    *keys_for_attempt,
                    *str_args_for_attempt
                )

            # 解析结果
            success_code = int(result[0])
            primary_key_from_script_result = result[1]
            overflow_key_from_script_result = result[2]

            acquired_keys_to_release = []
            effective_scenario_id = original_scenario_id

            if self.degraded_mode_active:
                logger.info(f"[降级模式] 速率限制评估：场景 '{original_scenario_id}'")
            else:
                logger.info(f"速率限制评估：场景 '{original_scenario_id}'")

            if success_code == 0:  # 速率限制已超出
                async with get_redis_conn() as conn:
                    current_primary_val = int(await conn.get(scenario_key) or 0)

                log_msg = f"  状态：场景 '{original_scenario_id}' 速率限制已超出"
                logger.info(log_msg)

                if raise_on_limit_flag:
                    raise HTTPException(
                        status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                        detail=f"场景 {original_scenario_id} 的速率限制已超出"
                    )
                else:
                    return {
                        "status": "limit_reached_not_raised",
                        "original_scenario_id": original_scenario_id,
                        "effective_scenario_id": original_scenario_id,
                        "keys_to_release": [],
                        "detail": f"场景 {original_scenario_id} 的速率限制已超出，但按配置继续执行"
                    }

            # 获取成功
            if success_code == 1:  # 未使用溢出
                logger.info(f"  状态：场景 '{original_scenario_id}' 使用自身容量成功获取配额")
                acquired_keys_to_release.append(primary_key_from_script_result)

            elif success_code == 2:  # 通过溢出成功
                overflow_scenario_name = overflow_key_from_script_result.replace(redis_prefix, "")
                logger.info(f"  状态：场景 '{original_scenario_id}' 通过溢出到 '{overflow_scenario_name}' 成功获取配额")
                acquired_keys_to_release.append(primary_key_from_script_result)
                acquired_keys_to_release.append(overflow_key_from_script_result)

                if overflow_scenario_name in scenario_configs:
                    effective_scenario_id = overflow_scenario_name

            return {
                "status": "acquired",
                "original_scenario_id": original_scenario_id,
                "effective_scenario_id": effective_scenario_id,
                "keys_to_release": acquired_keys_to_release
            }

        except redis_exceptions.NoScriptError:
            logger.error("NoScriptError: Lua脚本可能已从Redis中刷新")
            # 尝试重新加载脚本
            try:
                async with get_redis_conn() as conn:
                    await load_lua_scripts_to_redis(conn)
                logger.info("成功重新加载Lua脚本")
            except Exception as e:
                logger.error(f"重新加载脚本失败: {e}")

            # 如果启用了降级模式，绕过限流
            if is_degraded_mode_enabled():
                logger.warning(f"脚本加载失败，场景 '{original_scenario_id}' 绕过限流检查")
                return {
                    "status": "script_error_bypassed",
                    "original_scenario_id": original_scenario_id,
                    "effective_scenario_id": original_scenario_id,
                    "keys_to_release": [],
                    "message": "Lua脚本不可用，已绕过限流检查"
                }

            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="速率限制服务暂时不可用，请重试"
            )

        except HTTPException:
            raise

        except redis_exceptions.ConnectionError as e:
            logger.error(f"Redis连接错误: {e}")
            # 如果启用了降级模式，绕过限流
            if is_degraded_mode_enabled():
                logger.warning(f"Redis连接失败，场景 '{original_scenario_id}' 绕过限流检查")
                return {
                    "status": "connection_error_bypassed",
                    "original_scenario_id": original_scenario_id,
                    "effective_scenario_id": original_scenario_id,
                    "keys_to_release": [],
                    "message": "Redis连接失败，已绕过限流检查"
                }
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="速率限制服务暂时不可用"
            )

        except Exception as e:
            logger.error(f"速率限制获取期间发生错误: {type(e).__name__} - {e}", exc_info=True)
            # 如果启用了降级模式，绕过限流
            if is_degraded_mode_enabled():
                logger.warning(f"限流检查发生错误，场景 '{original_scenario_id}' 绕过限流检查")
                return {
                    "status": "error_bypassed",
                    "original_scenario_id": original_scenario_id,
                    "effective_scenario_id": original_scenario_id,
                    "keys_to_release": [],
                    "message": "限流检查发生错误，已绕过限流检查"
                }
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="速率限制期间发生内部服务器错误"
            )

    async def release_concurrency(self, keys_acquired: List[str]):
        """
        释放并发槽
        """
        if not keys_acquired:
            logger.info("没有需要释放的键")
            return

        # 如果Redis不健康，直接跳过释放
        if not redis_connection_healthy and is_degraded_mode_enabled():
            logger.info(f"Redis不可用，跳过释放键: {keys_acquired}")
            return

        try:
            _, current_script_sha_release, _ = await self._get_script_shas_and_redis_conn()

            scenario_configs = get_scenario_configs()
            redis_prefix = get_redis_key_custom_prefix()
            default_ttl = get_default_redis_key_ttl_seconds()

            if not current_script_sha_release and not self.degraded_mode_active:
                logger.error(f"Lua释放脚本SHA不可用，无法释放键: {keys_acquired}")
                return

            keys_for_release = [keys_acquired[0]]
            if len(keys_acquired) > 1:
                keys_for_release.append(keys_acquired[1])
            else:
                keys_for_release.append("")

            async with get_redis_conn() as conn:
                results = await conn.evalsha(
                    current_script_sha_release,
                    len(keys_for_release),
                    *keys_for_release,
                    str(default_ttl)
                )

            # 记录释放结果
            for i, key_name in enumerate(keys_for_release):
                if key_name and i < len(results):
                    current_concurrency = results[i]
                    if isinstance(current_concurrency, (int, str)):
                        try:
                            current_concurrency = int(current_concurrency)
                            scenario_id = key_name.replace(redis_prefix, "")
                            if scenario_id in scenario_configs:
                                config_min = scenario_configs[scenario_id]["min"]
                                available_slots = max(0, config_min - current_concurrency)
                                logger.info(
                                    f"已释放并发: 场景 '{scenario_id}', "
                                    f"当前计数: {current_concurrency}, "
                                    f"可用槽位: {available_slots}"
                                )
                        except (ValueError, TypeError):
                            logger.warning(f"无法解析键 '{key_name}' 的释放结果")

        except Exception as e:
            logger.error(f"释放并发失败: {type(e).__name__} - {e}", exc_info=True)
            # 降级模式下的错误不应该导致系统崩溃
            if is_degraded_mode_enabled():
                logger.warning("降级模式下释放失败，继续运行")