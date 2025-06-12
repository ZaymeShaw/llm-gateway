# llm-gateway/rate_limiter.py
import traceback
from typing import Dict, Any, List, Tuple

from fastapi import HTTPException, status
from redis import exceptions as redis_exceptions

from get_logger import logger
from config import get_scenario_configs, get_redis_key_custom_prefix, \
    get_default_redis_key_ttl_seconds, load_config_if_changed, is_degraded_mode_enabled
from redis_setup import get_redis_conn, load_lua_scripts_to_redis, get_loaded_script_shas, RedisDegradedMode


class RateLimiter:
    """
    基于场景配置和Redis脚本的并发限流器
    支持Redis集群和降级模式
    """

    def __init__(self):
        self.degraded_mode_active = False

    @staticmethod
    async def get_unified_tag(original_scenario_id: str, overflow_scenario_id: str = None):
        if overflow_scenario_id:
            # 使用字典序较小的场景ID作为统一tag
            return min(original_scenario_id, overflow_scenario_id)
        return original_scenario_id

    async def _get_script_shas_and_redis_conn(self) -> Tuple[str, str, str, Any]:
        """获取脚本SHA和Redis连接，处理脚本加载"""
        try:
            current_script_sha_attempt, current_script_sha_release, current_script_sha_target = await get_loaded_script_shas()
        except Exception as e:
            logger.error(f"获取脚本SHA失败: {e}")
            # 如果启用降级模式，返回降级连接
            if is_degraded_mode_enabled():
                async with get_redis_conn() as redis_conn:
                    self.degraded_mode_active = True
                    return "attempt_sha_degraded", "release_sha_degraded", "target_sha_degraded", redis_conn
            raise

        async with get_redis_conn() as redis_conn:
            if isinstance(redis_conn, RedisDegradedMode):
                self.degraded_mode_active = True
                logger.info("Redis处于降级模式")
                return "attempt_sha_degraded", "release_sha_degraded", "target_sha_degraded", redis_conn
            else:
                self.degraded_mode_active = False

            if not current_script_sha_attempt or not current_script_sha_release or not current_script_sha_target:
                logger.warning("Lua脚本未加载，尝试重新加载...")
                try:
                    new_attempt_sha, new_release_sha, new_target_sha = await load_lua_scripts_to_redis(redis_conn)
                    if not new_attempt_sha or not new_release_sha or not new_target_sha:
                        raise Exception("Lua脚本SHA在重新加载后仍然缺失")
                    current_script_sha_attempt, current_script_sha_release, current_script_sha_target = new_attempt_sha, new_release_sha, new_target_sha
                    logger.info("成功重新加载所有Lua脚本")
                except Exception as e:
                    logger.error(f"重新加载Lua脚本失败: {e}")
                    if not self.degraded_mode_active and is_degraded_mode_enabled():
                        self.degraded_mode_active = True
                        return "attempt_sha_degraded", "release_sha_degraded", "target_sha_degraded", redis_conn

                    raise HTTPException(
                        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                        detail="速率限制服务暂时不可用"
                    )

            return current_script_sha_attempt, current_script_sha_release, current_script_sha_target, redis_conn

    async def acquire_concurrency(self, original_scenario_id: str) -> Dict[str, Any]:
        """
        尝试为给定的场景ID获取一个并发槽
        """
        scenario_configs = get_scenario_configs()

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
            current_script_sha_attempt, _, current_script_sha_target, redis_conn = await self._get_script_shas_and_redis_conn()

            if self.degraded_mode_active:
                logger.warning(f"Redis连接不可用，场景 '{original_scenario_id}' 绕过限流检查")
                return {
                    "status": "redis_unavailable_bypassed",
                    "original_scenario_id": original_scenario_id,
                    "effective_scenario_id": original_scenario_id,
                    "keys_to_release": [],
                    "message": "Redis不可用，已绕过限流检查"
                }

            redis_prefix = get_redis_key_custom_prefix()
            default_ttl = get_default_redis_key_ttl_seconds()

            config = scenario_configs[original_scenario_id]
            raise_on_limit_flag = config.get("raise_on_limit", True)

            # 检查是否是目标场景自身的请求
            overflow_scenario_id_cfg = config.get("overflow_to_scenario")
            is_target_scenario = self._is_target_scenario(original_scenario_id, scenario_configs)

            if is_target_scenario and not overflow_scenario_id_cfg:
                # 这是一个被其他场景借用的目标场景，且自身不借用其他场景
                return await self._handle_target_scenario_request(
                    original_scenario_id, config, redis_conn, redis_prefix,
                    default_ttl, raise_on_limit_flag, current_script_sha_target
                )

            # 使用统一tag确保Redis Cluster兼容性
            tag = await self.get_unified_tag(original_scenario_id, overflow_scenario_id_cfg)
            scenario_key = f"{redis_prefix}{{{tag}}}:{original_scenario_id}"
            borrower_usage_key = f"{redis_prefix}{{{tag}}}:{original_scenario_id}_borrowed_from_{overflow_scenario_id_cfg}"

            # 修改键结构：区分目标场景的自身使用和被借用使用
            overflow_target_self_key = ""
            overflow_target_borrowed_key = ""
            borrower_extra_allowance = 0
            overflow_target_min_val = 0

            if overflow_scenario_id_cfg and overflow_scenario_id_cfg in scenario_configs:
                borrower_extra_allowance = config.get("extra", 0)
                overflow_target_self_key = f"{redis_prefix}{{{tag}}}:{overflow_scenario_id_cfg}_self"
                overflow_target_borrowed_key = f"{redis_prefix}{{{tag}}}:{overflow_scenario_id_cfg}_borrowed"

                overflow_config = scenario_configs[overflow_scenario_id_cfg]
                overflow_target_min_val = overflow_config["min"]
            elif overflow_scenario_id_cfg:
                logger.warning(f"溢出目标场景 '{overflow_scenario_id_cfg}' 在配置中未找到。")

            # 为Lua脚本组装键列表
            keys_for_attempt = [
                scenario_key,
                borrower_usage_key,
                overflow_target_self_key,
                overflow_target_borrowed_key
            ]

            # 计算主场景的总容量
            main_total_capacity = config["min"] + config.get("extra", 0)

            # 为Lua脚本组装参数列表
            args_for_attempt = [
                config["min"],
                borrower_extra_allowance,
                overflow_target_min_val,
                default_ttl,
                main_total_capacity  # 新增：主场景总容量参数
            ]
            str_args_for_attempt = [str(arg) for arg in args_for_attempt]

            result = await redis_conn.evalsha(
                current_script_sha_attempt,
                len(keys_for_attempt),
                *keys_for_attempt,
                *str_args_for_attempt
            )

            if not result or len(result) < 3:
                logger.error("Lua脚本返回了意外的结果格式")
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="速率限制服务内部错误"
                )

            success_code = int(result[0]) if str(result[0]).isdigit() else 0
            key1_from_script = result[1] if len(result) > 1 else ""
            key2_from_script = result[2] if len(result) > 2 else ""

            acquired_keys_to_release = []
            effective_scenario_id = original_scenario_id

            logger.info(f"速率限制评估：场景 '{original_scenario_id}'")

            if success_code == 0:
                # 速率限制已达到
                log_msg = f"  状态：场景 '{original_scenario_id}' 速率限制已超出（总容量：{main_total_capacity}）"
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

            elif success_code == 1:
                # 使用主场景容量成功
                logger.info(f"  状态：场景 '{original_scenario_id}' 使用自身容量成功获取配额")
                if key1_from_script:
                    acquired_keys_to_release.append(key1_from_script)

            elif success_code == 2:
                # 通过溢出成功
                overflow_scenario_name = await self.extract_scenario_id_from_borrowed_key(overflow_target_borrowed_key,
                                                                                          redis_prefix)
                logger.info(
                    f"  状态：场景 '{original_scenario_id}' 通过溢出到 '{overflow_scenario_name}' 成功获取配额"
                )

                if key1_from_script:
                    acquired_keys_to_release.append(key1_from_script)
                if key2_from_script:
                    acquired_keys_to_release.append(key2_from_script)

                if overflow_scenario_name in scenario_configs:
                    effective_scenario_id = overflow_scenario_name

            else:
                logger.warning(f"收到未知的成功代码: {success_code}")
                return {
                    "status": "unknown_success_code",
                    "original_scenario_id": original_scenario_id,
                    "effective_scenario_id": original_scenario_id,
                    "keys_to_release": [],
                    "detail": f"收到未知的成功代码: {success_code}"
                }

            return {
                "status": "acquired",
                "original_scenario_id": original_scenario_id,
                "effective_scenario_id": effective_scenario_id,
                "keys_to_release": acquired_keys_to_release
            }

        except redis_exceptions.NoScriptError:
            logger.error("NoScriptError: Lua脚本可能已从Redis中刷新")
            try:
                async with get_redis_conn() as conn:
                    if not isinstance(conn, RedisDegradedMode):
                        await load_lua_scripts_to_redis(conn)
                        logger.info("成功重新加载所有Lua脚本")
            except Exception as e:
                logger.error(f"重新加载脚本失败: {e}")
                raise e
        except HTTPException as e:
            raise e
        except Exception as e:
            logger.error(f"速率限制评估失败: {e}")
            return {
                "status": "acquired",
                "original_scenario_id": original_scenario_id,
                "effective_scenario_id": "",
                "keys_to_release": []
            }



        except redis_exceptions.NoScriptError:
            logger.error("NoScriptError: Lua脚本可能已从Redis中刷新")
            try:
                async with get_redis_conn() as conn:
                    if not isinstance(conn, RedisDegradedMode):
                        await load_lua_scripts_to_redis(conn)  # 现在会加载所有三个脚本
                        logger.info("成功重新加载所有Lua脚本")

            except Exception as e:
                logger.error(f"重新加载脚本失败: {e}")
                raise e
        except Exception as e:
            logger.error(f"速率限制评估失败: {e}")
            return {
                "status": "acquired",
                "original_scenario_id": original_scenario_id,
                "effective_scenario_id": "",
                "keys_to_release": []
            }

    async def extract_scenario_id_from_key(self, key: str, redis_prefix: str) -> str:
        """Extract scenario ID from Redis key, handling hash tags and borrowed keys"""
        # Remove prefix
        key_without_prefix = key.replace(redis_prefix, "")

        # Remove hash tag if present
        if key_without_prefix.startswith("{") and "}" in key_without_prefix:
            key_without_prefix = key_without_prefix.split("}", 1)[1]

        # Remove leading colon
        if key_without_prefix.startswith(":"):
            key_without_prefix = key_without_prefix[1:]

        # Handle borrowed keys
        if "_borrowed_from_" in key_without_prefix:
            return key_without_prefix.split("_borrowed_from_")[0]

        return key_without_prefix

    def _is_target_scenario(self, scenario_id: str, scenario_configs: dict) -> bool:
        """检查场景是否是其他场景的借用目标"""
        for config in scenario_configs.values():
            if config.get("overflow_to_scenario") == scenario_id:
                return True
        return False

    async def _handle_target_scenario_request(self, scenario_id: str, config: dict, redis_conn,
                                              redis_prefix: str, default_ttl: int, raise_on_limit_flag: bool,
                                              target_script_sha: str) -> Dict[str, Any]:
        """处理目标场景自身的请求"""
        try:
            tag = scenario_id  # 目标场景使用自身ID作为tag
            target_self_key = f"{redis_prefix}{{{tag}}}:{scenario_id}_self"
            target_borrowed_key = f"{redis_prefix}{{{tag}}}:{scenario_id}_borrowed"

            keys_for_target = [target_self_key, target_borrowed_key]
            args_for_target = [str(config["min"]), str(default_ttl)]

            result = await redis_conn.evalsha(
                target_script_sha,
                len(keys_for_target),
                *keys_for_target,
                *args_for_target
            )

            if not result or len(result) < 2:
                logger.error("目标场景Lua脚本返回了意外的结果格式")
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="速率限制服务内部错误"
                )

            success_code = int(result[0]) if str(result[0]).isdigit() else 0
            key_from_script = result[1] if len(result) > 1 else ""

            if success_code == 0:
                logger.info(f"目标场景 '{scenario_id}' 容量已满")
                if raise_on_limit_flag:
                    raise HTTPException(
                        status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                        detail=f"场景 {scenario_id} 的速率限制已超出"
                    )
                else:
                    return {
                        "status": "limit_reached_not_raised",
                        "original_scenario_id": scenario_id,
                        "effective_scenario_id": scenario_id,
                        "keys_to_release": []
                    }

            acquired_keys_to_release = []
            if key_from_script:
                acquired_keys_to_release.append(key_from_script)

            logger.info(f"目标场景 '{scenario_id}' 自身请求成功获取配额")

            return {
                "status": "acquired",
                "original_scenario_id": scenario_id,
                "effective_scenario_id": scenario_id,
                "keys_to_release": acquired_keys_to_release
            }

        except Exception as e:
            logger.error(f"处理目标场景请求时发生错误: {e}")
            raise

    async def extract_scenario_id_from_borrowed_key(self, key: str, redis_prefix: str) -> str:
        """从borrowed key中提取场景ID"""
        key_without_prefix = key.replace(redis_prefix, "")

        if key_without_prefix.startswith("{") and "}" in key_without_prefix:
            key_without_prefix = key_without_prefix.split("}", 1)[1]

        if key_without_prefix.startswith(":"):
            key_without_prefix = key_without_prefix[1:]

        if key_without_prefix.endswith("_borrowed"):
            return key_without_prefix.replace("_borrowed", "")

        return key_without_prefix

    async def release_concurrency(self, keys_acquired: List[str]):
        """
        释放并发槽。
        """
        if not keys_acquired:
            logger.info("没有需要释放的键")
            return

        try:
            async with get_redis_conn() as conn:
                if isinstance(conn, RedisDegradedMode):
                    logger.info(f"Redis不可用，跳过释放键: {keys_acquired}")
                    return

                _, current_script_sha_release, _, _ = await self._get_script_shas_and_redis_conn()

                if not current_script_sha_release and not self.degraded_mode_active:
                    logger.error(f"Lua释放脚本SHA不可用，无法释放键: {keys_acquired}")
                    return

                redis_prefix = get_redis_key_custom_prefix()
                default_ttl = get_default_redis_key_ttl_seconds()

                i = 0
                while i < len(keys_acquired):
                    key1 = keys_acquired[i]
                    if not key1:
                        i += 1
                        continue

                    # 检查下一个键是否存在且应该一起处理
                    key2 = ""
                    keys_count = 1

                    if i + 1 < len(keys_acquired) and keys_acquired[i + 1]:
                        key2 = keys_acquired[i + 1]
                        # 检查两个键是否有相同的hash tag（同一个slot）
                        if self._keys_have_same_hash_tag(key1, key2):
                            keys_count = 2
                            i += 2
                        else:
                            # 单独处理key1
                            i += 1
                    else:
                        i += 1

                    try:
                        # 调用释放脚本
                        if keys_count == 1:
                            results = await conn.evalsha(
                                current_script_sha_release,
                                1,
                                key1,
                                str(default_ttl)
                            )
                        else:
                            results = await conn.evalsha(
                                current_script_sha_release,
                                2,
                                key1,
                                key2,
                                str(default_ttl)
                            )

                        # 记录释放结果
                        if results and len(results) >= 1:
                            await self._log_release_result(results[0], key1, redis_prefix)
                            if keys_count == 2 and len(results) >= 2:
                                await self._log_release_result(results[1], key2, redis_prefix)

                    except redis_exceptions.NoScriptError:
                        logger.error(f"释放脚本不存在，键: {key1}, {key2}")
                        # 尝试重新加载脚本
                        try:
                            await load_lua_scripts_to_redis(conn)
                            logger.info("重新加载脚本成功，重试释放")
                            # 重试释放操作...
                        except Exception as reload_e:
                            logger.error(f"重新加载脚本失败: {reload_e}")
                    except Exception as e:
                        logger.error(f"释放键时发生错误: {e}, 键: {key1}, {key2}")

        except redis_exceptions.ConnectionError as e:
            logger.warning(f"释放并发时Redis连接失败: {e}。键: {keys_acquired}")
        except Exception as e:
            logger.error(f"释放并发失败: {type(e).__name__} - {e}", exc_info=True)

    async def _log_release_result(self, result, key: str, redis_prefix: str):
        """记录释放结果的辅助方法"""
        if isinstance(result, (int, str)) and str(result).isdigit():
            scenario_id = await self.extract_scenario_id_from_key(key, redis_prefix)
            logger.info(f"已释放并发: 场景 '{scenario_id}', 当前计数: {result}")
        else:
            logger.warning(f"释放键 {key} 返回了非数字结果: {result}")

    def _keys_have_same_hash_tag(self, key1: str, key2: str) -> bool:
        """Check if two keys have the same hash tag for Redis Cluster"""

        def extract_hash_tag(key):
            if '{' in key and '}' in key:
                start = key.find('{')
                end = key.find('}', start)
                if end > start:
                    return key[start:end + 1]
            return None

        tag1 = extract_hash_tag(key1)
        tag2 = extract_hash_tag(key2)

        # If both have tags, they must be the same
        if tag1 and tag2:
            return tag1 == tag2

        # If neither has tags, they're processed separately anyway
        return False
