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

    async def _get_script_shas_and_redis_conn(self) -> Tuple[str, str, Any]:
        """获取脚本SHA和Redis连接，处理脚本加载"""
        current_script_sha_attempt, current_script_sha_release = await get_loaded_script_shas()

        async with get_redis_conn() as redis_conn:
            if isinstance(redis_conn, RedisDegradedMode):
                self.degraded_mode_active = True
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
                    if not self.degraded_mode_active and is_degraded_mode_enabled():
                        # 在脚本加载失败时，如果启用降级模式，我们应该能够优雅地处理
                        self.degraded_mode_active = True
                        return "attempt_sha_degraded", "release_sha_degraded", redis_conn

                    raise HTTPException(
                        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                        detail="速率限制服务暂时不可用"
                    )

            return current_script_sha_attempt, current_script_sha_release, redis_conn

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
            current_script_sha_attempt, _, redis_conn = await self._get_script_shas_and_redis_conn()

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

            # --- 代码修改开始 ---

            # 使用 Hash Tag 来确保相关的key在Redis Cluster中位于同一个slot
            # 我们统一使用 original_scenario_id 作为 tag
            tag = original_scenario_id

            # 主场景的键和min值
            scenario_key = f"{redis_prefix}{{{tag}}}:{original_scenario_id}"
            scenario_min_val = config["min"]

            # 准备溢出相关的键和参数
            borrower_usage_key = ""
            overflow_target_key = ""
            borrower_extra_allowance = 0
            overflow_target_min_val = 0

            overflow_scenario_id_cfg = config.get("overflow_to_scenario")
            if overflow_scenario_id_cfg and overflow_scenario_id_cfg in scenario_configs:
                borrower_extra_allowance = config.get("extra", 0)

                # 为借用键和溢出目标键也使用相同的tag，以确保集群兼容性
                borrower_usage_key = f"{redis_prefix}{{{tag}}}:{original_scenario_id}_borrowed_from_{overflow_scenario_id_cfg}"
                overflow_target_key = f"{redis_prefix}{{{tag}}}:{overflow_scenario_id_cfg}"

                overflow_config = scenario_configs[overflow_scenario_id_cfg]
                overflow_target_min_val = overflow_config["min"]
            elif overflow_scenario_id_cfg:
                logger.warning(f"溢出目标场景 '{overflow_scenario_id_cfg}' 在配置中未找到。")

            # --- 代码修改结束 ---

            # 为Lua脚本组装键列表
            keys_for_attempt = [
                scenario_key,
                borrower_usage_key,
                overflow_target_key
            ]

            # 为Lua脚本组装参数列表
            args_for_attempt = [
                scenario_min_val,
                borrower_extra_allowance,
                overflow_target_min_val,
                default_ttl
            ]
            str_args_for_attempt = [str(arg) for arg in args_for_attempt]

            result = await redis_conn.evalsha(
                current_script_sha_attempt,
                len(keys_for_attempt),
                *keys_for_attempt,
                *str_args_for_attempt
            )

            success_code = int(result[0])
            key1_from_script = result[1]
            key2_from_script = result[2]

            acquired_keys_to_release = []
            effective_scenario_id = original_scenario_id

            logger.info(f"速率限制评估：场景 '{original_scenario_id}'")

            if success_code == 0:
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

            if success_code == 1:  # 使用主场景容量成功
                logger.info(f"  状态：场景 '{original_scenario_id}' 使用自身容量成功获取配额")
                acquired_keys_to_release.append(key1_from_script)
            elif success_code == 2:  # 通过溢出成功
                # 注意：由于使用了hash tag，key的名称包含了tag，这里的解析可能需要调整
                overflow_scenario_name = overflow_target_key.replace(redis_prefix, "").split(":")[-1]
                logger.info(f"  状态：场景 '{original_scenario_id}' 通过溢出到 '{overflow_scenario_name}' 成功获取配额")
                # 新脚本返回了两个需要释放的键
                if key1_from_script: acquired_keys_to_release.append(key1_from_script)
                if key2_from_script: acquired_keys_to_release.append(key2_from_script)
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
            try:
                async with get_redis_conn() as conn:
                    if not isinstance(conn, RedisDegradedMode):
                        await load_lua_scripts_to_redis(conn)
                        logger.info("成功重新加载Lua脚本")
            except Exception as e:
                logger.error(f"重新加载脚本失败: {e}")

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
        释放并发槽。
        此版本经过修改，以兼容Redis集群模式，并修正了Lua脚本的参数传递。
        """
        if not keys_acquired:
            logger.info("没有需要释放的键")
            return

        try:
            async with get_redis_conn() as conn:
                if isinstance(conn, RedisDegradedMode):
                    logger.info(f"Redis不可用，跳过释放键: {keys_acquired}")
                    return

                _, current_script_sha_release, _ = await self._get_script_shas_and_redis_conn()

                if not current_script_sha_release and not self.degraded_mode_active:
                    logger.error(f"Lua释放脚本SHA不可用，无法释放键: {keys_acquired}")
                    return

                scenario_configs = get_scenario_configs()
                redis_prefix = get_redis_key_custom_prefix()
                default_ttl = get_default_redis_key_ttl_seconds()

                # --- 代码修改开始 ---
                # 为了兼容Redis集群，我们遍历每个获取到的key，并单独调用EVALSHA进行释放。

                for key_to_release in keys_acquired:
                    if not key_to_release:
                        continue

                    try:
                        # 正确的调用方式：
                        # numkeys = 1: 告知Redis只有一个Key需要路由。
                        # key_to_release: 作为 KEYS[1] 传递。
                        # str(default_ttl): 作为 ARGV[1] 传递。
                        # Lua脚本内部会判断KEYS的数量，并安全地处理只有一个Key的情况。
                        results = await conn.evalsha(
                            current_script_sha_release,
                            1,  # 告知Redis命令中只有1个key用于路由
                            key_to_release,
                            str(default_ttl)
                        )

                        # Lua脚本返回一个包含两个元素（new_val1, new_val2）的列表。
                        # 我们只关心第一个与我们释放的key相关的结果。
                        if results and len(results) > 0:
                            current_concurrency = results[0]
                            if isinstance(current_concurrency, (int, str)):
                                try:
                                    current_concurrency = int(current_concurrency)
                                    scenario_id_from_key = key_to_release.replace(redis_prefix, "").split(":")[-1]
                                    if scenario_id_from_key in scenario_configs:
                                        config_min = scenario_configs[scenario_id_from_key]["min"]
                                        available_slots = max(0, config_min - current_concurrency)
                                        logger.info(
                                            f"已释放并发: 场景 '{scenario_id_from_key}', "
                                            f"当前计数: {current_concurrency}, "
                                            f"可用槽位: {available_slots}"
                                        )
                                    else:
                                        logger.info(
                                            f"已释放并发: 键 '{key_to_release}', "
                                            f"当前计数: {current_concurrency}"
                                        )
                                except (ValueError, TypeError):
                                    logger.warning(f"无法解析键 '{key_to_release}' 的释放结果")

                    except redis_exceptions.ResponseError as e:
                        # 专门捕获并记录来自Lua脚本的执行错误
                        logger.error(f"释放键 '{key_to_release}' 时发生Lua脚本错误: {e}", exc_info=True)
                    except Exception as e:
                        logger.error(f"释放键 '{key_to_release}' 时发生未知错误: {e}", exc_info=True)

        except redis_exceptions.ConnectionError as e:
            logger.warning(f"释放并发时Redis连接失败: {e}。键: {keys_acquired}")
        except Exception as e:
            logger.error(f"释放并发失败: {type(e).__name__} - {e}", exc_info=True)
