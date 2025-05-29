# rate_limiter.py 的修复版本
import traceback
from typing import Dict, Any, List, Tuple

from fastapi import HTTPException, status
from redis import exceptions as redis_exceptions

from get_logger import logger
from config import (
    get_scenario_configs, get_redis_key_custom_prefix,
    get_default_redis_key_ttl_seconds, load_config_if_changed,
    is_degraded_mode_enabled, is_redis_cluster_enabled, get_redis_cluster_hash_tag  # 新增导入
)
from redis_setup import get_redis_conn, load_lua_scripts_to_redis, get_loaded_script_shas, RedisDegradedMode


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
        try:
            async with get_redis_conn() as redis_conn:  #
                if isinstance(redis_conn, RedisDegradedMode):  #
                    if is_degraded_mode_enabled():  #
                        logger.debug(f"Redis不可用，场景 '{scenario_id}' 使用降级模式")  #
                        return False  #
                    else:
                        logger.warning(f"Redis不可用且降级模式未启用，场景 '{scenario_id}' 绕过限流检查")  #
                        return True  #
                else:
                    await redis_conn.ping()  #
                    logger.debug(f"Redis连接正常，场景 '{scenario_id}' 执行正常限流检查")  #
                    return False  #
        except Exception as e:
            logger.error(f"Redis健康检查失败: {e}")  #
            if is_degraded_mode_enabled():  #
                logger.warning(f"Redis健康检查失败，场景 '{scenario_id}' 使用降级模式")  #
                return False  #
            else:
                logger.error(f"Redis健康检查失败且降级模式未启用，场景 '{scenario_id}' 绕过限流检查")  #
                return True  #

    async def _get_script_shas_and_redis_conn(self) -> Tuple[str, str, Any]:
        """获取脚本SHA和Redis连接，处理脚本加载"""
        current_script_sha_attempt, current_script_sha_release = await get_loaded_script_shas()  #

        async with get_redis_conn() as redis_conn:  #
            if isinstance(redis_conn, RedisDegradedMode):  #
                self.degraded_mode_active = True  #
                return "attempt_sha_degraded", "release_sha_degraded", redis_conn  #
            else:
                self.degraded_mode_active = False  #

            if not current_script_sha_attempt or not current_script_sha_release:  #
                logger.warning("Lua脚本未加载，尝试重新加载...")  #
                try:
                    new_attempt_sha, new_release_sha = await load_lua_scripts_to_redis(redis_conn)  #
                    if not new_attempt_sha or not new_release_sha:  #
                        raise Exception("Lua脚本SHA在重新加载后仍然缺失")  #
                    current_script_sha_attempt, current_script_sha_release = new_attempt_sha, new_release_sha  #
                    logger.info("成功重新加载Lua脚本")  #
                except Exception as e:
                    logger.error(f"重新加载Lua脚本失败: {e}")  #
                    if not self.degraded_mode_active:  #
                        raise HTTPException(  #
                            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,  #
                            detail="速率限制服务暂时不可用"  #
                        )
            if self.degraded_mode_active:  #
                return "attempt_sha_degraded", "release_sha_degraded", redis_conn  #

            return current_script_sha_attempt, current_script_sha_release, redis_conn  #

    async def acquire_concurrency(self, original_scenario_id: str) -> Dict[str, Any]:
        """
        尝试为给定的场景ID获取一个并发槽
        """
        should_bypass = await self._check_redis_health_and_decide_bypass(original_scenario_id)  #
        if should_bypass:  #
            return {  #
                "status": "redis_unavailable_bypassed",  #
                "original_scenario_id": original_scenario_id,  #
                "effective_scenario_id": original_scenario_id,  #
                "keys_to_release": [],  #
                "message": "Redis不可用，已绕过限流检查"  #
            }

        scenario_configs = get_scenario_configs()  #

        if original_scenario_id not in scenario_configs:  #
            logger.warning(f"无效的场景ID: '{original_scenario_id}'")  #
            raise HTTPException(  #
                status_code=status.HTTP_400_BAD_REQUEST,  #
                detail=f"场景ID '{original_scenario_id}' 无效或缺失"  #
            )

        if not scenario_configs[original_scenario_id].get("enable_rate_limit", True):  #
            return {  #
                "status": "rate_limit_disabled",  #
                "original_scenario_id": original_scenario_id,  #
                "effective_scenario_id": original_scenario_id,  #
                "keys_to_release": []  #
            }

        try:
            current_script_sha_attempt, _, _ = await self._get_script_shas_and_redis_conn()  #

            redis_prefix = get_redis_key_custom_prefix()  #
            default_ttl = get_default_redis_key_ttl_seconds()  #

            # --- 开始修改键名生成 ---
            hash_tag_segment = ""
            if is_redis_cluster_enabled():
                configured_tag = get_redis_cluster_hash_tag()
                if configured_tag and isinstance(configured_tag, str) and configured_tag.strip():
                    hash_tag_segment = f"{{{configured_tag.strip()}}}"
                else:
                    logger.warning(
                        "Redis集群已启用，但REDIS_CLUSTER_HASH_TAG无效或未配置。"
                        "Lua脚本可能因跨槽问题失败。"
                    )
            # --- 结束修改键名生成 ---

            config = scenario_configs[original_scenario_id]  #
            raise_on_limit_flag = config.get("raise_on_limit", True)  #

            # 应用哈希标签段到键名
            scenario_key = f"{redis_prefix}{hash_tag_segment}{original_scenario_id}"  #
            scenario_min_val = config["min"]  #
            scenario_extra_to_borrow = config.get("extra", 0) if config.get("overflow_to_scenario") else 0  #

            overflow_scenario_id_cfg = config.get("overflow_to_scenario")  #
            overflow_scenario_key_arg = ""  #
            overflow_target_min_val = 0  #

            if overflow_scenario_id_cfg and overflow_scenario_id_cfg in scenario_configs:  #
                # 应用哈希标签段到溢出键名
                overflow_scenario_key_arg = f"{redis_prefix}{hash_tag_segment}{overflow_scenario_id_cfg}"  #
                overflow_config = scenario_configs[overflow_scenario_id_cfg]  #
                overflow_target_min_val = overflow_config["min"]  #
            elif overflow_scenario_id_cfg:  #
                logger.warning(  #
                    f"场景 '{original_scenario_id}' 配置的溢出目标场景 '{overflow_scenario_id_cfg}' 未在 SCENARIO_CONFIGS 中找到或无效。将禁用借用。"
                    #
                )
                scenario_extra_to_borrow = 0  #

            keys_for_attempt = [scenario_key]  #
            if overflow_scenario_key_arg:  #
                keys_for_attempt.append(overflow_scenario_key_arg)  #

            args_for_attempt = [  #
                scenario_min_val,  #
                scenario_extra_to_borrow,  #
                overflow_target_min_val,  #
                default_ttl  #
            ]
            str_args_for_attempt = [str(arg) for arg in args_for_attempt]  #

            async with get_redis_conn() as redis_conn_for_eval:  #
                if isinstance(redis_conn_for_eval, RedisDegradedMode) and not self.degraded_mode_active:  #
                    self.degraded_mode_active = True  #
                    current_script_sha_attempt = "attempt_sha_degraded"  #

                if not current_script_sha_attempt and not self.degraded_mode_active:  #
                    logger.error("Lua脚本SHA缺失，无法执行速率限制脚本。")  #
                    raise HTTPException(  #
                        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,  #
                        detail="速率限制服务配置错误"  #
                    )

                result = await redis_conn_for_eval.evalsha(  #
                    current_script_sha_attempt,  #
                    len(keys_for_attempt),  #
                    *keys_for_attempt,  #
                    *str_args_for_attempt  #
                )

            if not isinstance(result, list) or not result:  #
                logger.error(f"Lua脚本返回了意外的结果格式: {result}")  #
                raise HTTPException(  #
                    status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,  #
                    detail="速率限制脚本返回结果无效"  #
                )

            success_code = int(result[0])  #
            primary_key_from_script_result = result[1] if len(result) > 1 else ""  #
            overflow_key_from_script_result = result[2] if len(result) > 2 else ""  #

            acquired_keys_to_release = []  #
            effective_scenario_id = original_scenario_id  #

            log_context = "[降级模式] " if self.degraded_mode_active else ""  #
            logger.info(f"{log_context}速率限制评估：场景 '{original_scenario_id}'")  #

            if success_code == 0:  #
                log_msg = f"  状态：场景 '{original_scenario_id}' 速率限制已超出"  #
                logger.info(log_msg)  #

                if raise_on_limit_flag:  #
                    raise HTTPException(  #
                        status_code=status.HTTP_429_TOO_MANY_REQUESTS,  #
                        detail=f"场景 {original_scenario_id} 的速率限制已超出"  #
                    )
                else:
                    return {  #
                        "status": "limit_reached_not_raised",  #
                        "original_scenario_id": original_scenario_id,  #
                        "effective_scenario_id": original_scenario_id,  #
                        "keys_to_release": [],  #
                        "detail": f"场景 {original_scenario_id} 的速率限制已超出，但按配置继续执行"  #
                    }

            if success_code == 1:  #
                logger.info(f"  状态：场景 '{original_scenario_id}' 使用自身容量成功获取配额")  #
                if primary_key_from_script_result:  #
                    acquired_keys_to_release.append(primary_key_from_script_result)  #

            elif success_code == 2:  #
                overflow_scenario_name = overflow_key_from_script_result.replace(f"{redis_prefix}{hash_tag_segment}",
                                                                                 "")  # 移除前缀和标签得到纯场景名
                logger.info(
                    f"  状态：场景 '{original_scenario_id}' 通过溢出到 '{overflow_scenario_name}' 成功获取配额")  #

                if primary_key_from_script_result:  #
                    acquired_keys_to_release.append(primary_key_from_script_result)  #
                if overflow_key_from_script_result:  #
                    acquired_keys_to_release.append(overflow_key_from_script_result)  #

                if overflow_scenario_name in scenario_configs:  #
                    effective_scenario_id = overflow_scenario_name  #
                else:  #
                    logger.warning(
                        f"溢出成功，但溢出场景名 '{overflow_scenario_name}' 在配置中未找到。有效场景ID将回退到原始ID。")  #

            return {  #
                "status": "acquired",  #
                "original_scenario_id": original_scenario_id,  #
                "effective_scenario_id": effective_scenario_id,  #
                "keys_to_release": acquired_keys_to_release  #
            }

        except redis_exceptions.NoScriptError:  #
            logger.error("NoScriptError: Lua脚本可能已从Redis中刷新。尝试重新加载...")  #
            if is_degraded_mode_enabled():  #
                logger.warning(
                    f"脚本加载失败 (NoScriptError)，场景 '{original_scenario_id}' 使用降级模式绕过限流检查")  #
                self.degraded_mode_active = True  #
                return {  #
                    "status": "script_error_bypassed",  #
                    "original_scenario_id": original_scenario_id,  #
                    "effective_scenario_id": original_scenario_id,  #
                    "keys_to_release": [],  #
                    "message": "Lua脚本不可用，已绕过限流检查"  #
                }

            raise HTTPException(  #
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,  #
                detail="速率限制服务暂时不可用，请重试 (脚本未加载)"  #
            )

        except HTTPException:  #
            raise  #

        except redis_exceptions.ConnectionError as e:  #
            logger.error(f"Redis连接错误: {e}")  #
            if is_degraded_mode_enabled():  #
                logger.warning(f"Redis连接失败，场景 '{original_scenario_id}' 使用降级模式绕过限流检查")  #
                self.degraded_mode_active = True  #
                return {  #
                    "status": "connection_error_bypassed",  #
                    "original_scenario_id": original_scenario_id,  #
                    "effective_scenario_id": original_scenario_id,  #
                    "keys_to_release": [],  #
                    "message": "Redis连接失败，已绕过限流检查"  #
                }
            raise HTTPException(  #
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,  #
                detail="速率限制服务暂时不可用 (Redis连接问题)"  #
            )

        except Exception as e:  #
            logger.error(f"速率限制获取期间发生未知错误: {type(e).__name__} - {e}", exc_info=True)  #
            if is_degraded_mode_enabled():  #
                logger.warning(f"限流检查期间发生未知错误，场景 '{original_scenario_id}' 使用降级模式绕过限流检查")  #
                self.degraded_mode_active = True  #
                return {  #
                    "status": "unknown_error_bypassed",  #
                    "original_scenario_id": original_scenario_id,  #
                    "effective_scenario_id": original_scenario_id,  #
                    "keys_to_release": [],  #
                    "message": "限流检查期间发生未知错误，已绕过限流检查"  #
                }
            raise HTTPException(  #
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,  #
                detail="速率限制期间发生内部服务器错误"  #
            )

    async def release_concurrency(self, keys_acquired: List[str]):
        """
        释放并发槽
        """
        if not keys_acquired:  #
            logger.info("没有需要释放的键")  #
            return  #

        try:
            async with get_redis_conn() as redis_conn_for_release:  #
                if isinstance(redis_conn_for_release, RedisDegradedMode):  #
                    logger.debug(f"[降级模式] 尝试释放键: {keys_acquired}")  #
                    self.degraded_mode_active = True  #
                else:
                    logger.debug(f"使用正常Redis连接尝试释放键: {keys_acquired}")  #
                    self.degraded_mode_active = False  #
        except Exception as e:  #
            logger.error(f"获取Redis连接以释放键失败，跳过释放: {e}")  #
            if is_degraded_mode_enabled():  #
                logger.warning(f"由于Redis连接获取失败，在降级模式下跳过释放键: {keys_acquired}")  #
                self.degraded_mode_active = True  #
            return  #

        try:
            _, current_script_sha_release, _ = await self._get_script_shas_and_redis_conn()  #

            scenario_configs = get_scenario_configs()  #
            redis_prefix = get_redis_key_custom_prefix()  #
            default_ttl = get_default_redis_key_ttl_seconds()  #

            if not current_script_sha_release and not self.degraded_mode_active:  #
                logger.error(f"Lua释放脚本SHA不可用，无法释放键: {keys_acquired}")  #
                return  #

            key1_to_release = keys_acquired[0] if keys_acquired else ""  #
            key2_to_release = keys_acquired[1] if len(keys_acquired) > 1 else ""  #

            if not key1_to_release:  #
                logger.warning("尝试释放但没有提供主键。")  #
                return  #

            keys_for_release_script = [key1_to_release]  #
            if key2_to_release:  #
                keys_for_release_script.append(key2_to_release)  #

            args_for_release_script = [str(default_ttl)]  #

            async with get_redis_conn() as conn_for_release_eval:  #
                if isinstance(conn_for_release_eval, RedisDegradedMode) and not self.degraded_mode_active:  #
                    self.degraded_mode_active = True  #
                    current_script_sha_release = "release_sha_degraded"  #

                if not current_script_sha_release and not self.degraded_mode_active:  #
                    logger.error(f"Lua释放脚本SHA仍然不可用，无法释放键: {keys_acquired}")  #
                    return  #

                results = await conn_for_release_eval.evalsha(  #
                    current_script_sha_release,  #
                    len(keys_for_release_script),  #
                    *keys_for_release_script,  #
                    *args_for_release_script  #
                )

            if isinstance(results, list):  #
                # --- 修改释放日志中的场景ID提取 ---
                hash_tag_segment_for_log_strip = ""
                if is_redis_cluster_enabled():
                    configured_tag_for_log = get_redis_cluster_hash_tag()
                    if configured_tag_for_log and isinstance(configured_tag_for_log,
                                                             str) and configured_tag_for_log.strip():
                        hash_tag_segment_for_log_strip = f"{{{configured_tag_for_log.strip()}}}"

                for i, key_name in enumerate(keys_for_release_script):  #
                    if key_name and i < len(results):  #
                        current_concurrency = results[i]  #
                        if isinstance(current_concurrency, (int, str)):  #
                            try:
                                current_concurrency_int = int(current_concurrency)  #
                                # 移除前缀和哈希标签段以获取纯场景ID
                                scenario_id_released = key_name.replace(redis_prefix, "").replace(
                                    hash_tag_segment_for_log_strip, "")

                                if scenario_id_released in scenario_configs:  #
                                    # config_min = scenario_configs[scenario_id_released]["min"] #
                                    logger.info(  #
                                        f"已释放并发: 场景 '{scenario_id_released}', "  #
                                        f"当前Redis计数: {current_concurrency_int}"  #
                                    )
                                else:
                                    logger.info(  #
                                        f"已释放并发: 键 '{key_name}', "  #
                                        f"当前Redis计数: {current_concurrency_int} (场景配置未找到)"  #
                                    )
                            except (ValueError, TypeError):  #
                                logger.warning(  #
                                    f"无法解析键 '{key_name}' 的释放后计数值: '{current_concurrency}'"  #
                                )
                        else:
                            logger.warning(  #
                                f"键 '{key_name}' 的释放后计数值类型意外: {type(current_concurrency)}"  #
                            )
            else:
                logger.warning(f"释放脚本返回结果类型意外: {type(results)}, 结果: {results}")  #


        except redis_exceptions.NoScriptError:  #
            logger.error(f"释放并发失败 (NoScriptError): Lua脚本可能已从Redis中刷新: {keys_acquired}")  #
            if self.degraded_mode_active:  #
                logger.warning(f"降级模式下释放并发失败 (NoScriptError): {keys_acquired}")  #

        except Exception as e:  #
            logger.error(f"释放并发失败: {type(e).__name__} - {e}", exc_info=True)  #
            if self.degraded_mode_active:  #
                logger.warning(f"降级模式下释放并发时发生错误: {keys_acquired}, 错误: {e}")  #