# depends/rate_limiter.py
import traceback
from typing import Dict, Any, List, Tuple

from fastapi import HTTPException, status
from redis import exceptions as redis_exceptions

from get_logger import logger
# 更新的导入：使用访问器函数
from config import get_scenario_configs, get_redis_key_custom_prefix, \
    get_default_redis_key_ttl_seconds, load_config_if_changed
from redis_setup import get_redis_conn, load_lua_scripts_to_redis, get_loaded_script_shas


class RateLimiter:
    """
    一个提供基于场景配置和 Redis Lua 脚本手动获取和释放并发槽方法的类。
    """

    def __init__(self):
        pass

    async def _get_script_shas_and_redis_conn(self) -> Tuple[str, str, Any]:
        """辅助函数，用于获取脚本 SHA 和 Redis 连接，处理脚本加载。"""
        current_script_sha_attempt, current_script_sha_release = await get_loaded_script_shas()

        if not current_script_sha_attempt or not current_script_sha_release:
            logger.warning("Lua 脚本未加载。尝试重新加载...")
            try:
                from redis_setup import redis_pool, init_redis_pool # 局部导入以避免循环依赖问题
                if not redis_pool:
                    await init_redis_pool()

                redis_conn_for_reload = await get_redis_conn()
                new_attempt_sha, new_release_sha = await load_lua_scripts_to_redis(redis_conn_for_reload)
                if not new_attempt_sha or not new_release_sha:
                    # 这个异常应该足够具体，指示脚本SHA在重新加载后仍然缺失
                    raise Exception("Lua 脚本 SHA 在重新加载后仍然缺失。")
                current_script_sha_attempt, current_script_sha_release = new_attempt_sha, new_release_sha
                logger.info("在 _get_script_shas_and_redis_conn 期间成功重新加载 Lua 脚本。")
            except Exception as e_reload:
                logger.error(f"严重错误：重新加载 Lua 脚本失败：{e_reload}")
                # 此处抛出的异常将由调用方捕获
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="速率限制服务尚未准备好 (脚本加载问题)。"
                )

        redis_conn = await get_redis_conn()
        return current_script_sha_attempt, current_script_sha_release, redis_conn

    async def acquire_concurrency(self, original_scenario_id: str) -> Dict[str, Any]:
        """
        尝试为给定的场景 ID 获取一个并发槽。
        """
        # 使用访问器函数获取配置
        # load_config_if_changed()
        scenario_configs = get_scenario_configs()
        print(scenario_configs)
        if not scenario_configs[original_scenario_id].get("enable_rate_limit"):
            return {}

        current_script_sha_attempt, _, redis_conn = await self._get_script_shas_and_redis_conn()


        redis_prefix = get_redis_key_custom_prefix()
        default_ttl = get_default_redis_key_ttl_seconds()

        if not original_scenario_id or original_scenario_id not in scenario_configs:
            logger.warning(f"尝试获取并发：无效或缺失的场景 ID '{original_scenario_id}'。")
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"场景 ID '{original_scenario_id}' 无效或缺失。"
            )

        config = scenario_configs[original_scenario_id]
        raise_on_limit_flag = config.get("raise_on_limit", True) # 默认为 True

        scenario_key = f"{redis_prefix}{original_scenario_id}"
        scenario_min_val = config["min"]
        # 如果定义了 overflow_to_scenario，则 extra 生效，否则为 0
        scenario_extra_to_borrow = config.get("extra", 0) if config.get("overflow_to_scenario") else 0


        overflow_scenario_id_cfg = config.get("overflow_to_scenario")
        overflow_scenario_key_arg = ""
        overflow_target_min_val = 0
        # 这两个参数在当前 Lua 脚本中不再有效，但为了脚本签名而保留
        overflow_target_extra_val = 0
        is_overflow_target_extra_effective_str = "false"


        if overflow_scenario_id_cfg and overflow_scenario_id_cfg in scenario_configs:
            overflow_scenario_key_arg = f"{redis_prefix}{overflow_scenario_id_cfg}"
            overflow_config = scenario_configs[overflow_scenario_id_cfg]
            overflow_target_min_val = overflow_config["min"]
            # 注意：Lua 脚本当前不使用 overflow_config 的 "extra" 值
        elif overflow_scenario_id_cfg:
            # 配置了溢出场景，但在场景配置中找不到
            logger.warning(f"场景 '{original_scenario_id}' 配置的溢出目标场景 '{overflow_scenario_id_cfg}' 未在 SCENARIO_CONFIGS 中找到。将忽略溢出。")
            # scenario_extra_to_borrow 依赖于有效的溢出目标，因此也应重置或在脚本中处理
            scenario_extra_to_borrow = 0 # 如果溢出目标无效，则不能借用

        keys_for_attempt = [scenario_key]
        if overflow_scenario_key_arg: # 仅当 overflow_scenario_key_arg 有效时才添加
            keys_for_attempt.append(overflow_scenario_key_arg)

        args_for_attempt = [
            scenario_min_val,
            scenario_extra_to_borrow,
            overflow_target_min_val,
            overflow_target_extra_val, # Lua 脚本中未使用
            is_overflow_target_extra_effective_str, # Lua 脚本中未使用
            default_ttl
        ]
        # 将所有参数转换为字符串，因为 Redis evalsha 需要字符串参数
        str_args_for_attempt = [str(arg) for arg in args_for_attempt]

        try:
            # 调用 Lua 脚本
            result = await redis_conn.evalsha(
                current_script_sha_attempt,
                len(keys_for_attempt),
                *keys_for_attempt,
                *str_args_for_attempt
            )

            # 从 Lua 脚本解析结果
            success_code = int(result[0])
            primary_key_from_script_result = result[1] # string or nil
            overflow_key_from_script_result = result[2] # string or nil

            acquired_keys_to_release = []
            effective_scenario_id = original_scenario_id # 默认为原始场景 ID

            logger.info(f"速率限制评估：场景 '{original_scenario_id}'")

            if success_code == 0:  # 速率限制已超出
                # 获取失败时的当前计数值以供日志记录
                current_primary_val_on_fail = int(await redis_conn.get(scenario_key) or 0)
                log_message_on_fail = (
                    f"  状态：场景 '{original_scenario_id}' 速率限制已超出 (或无法获取)。"
                    f"    主场景 '{original_scenario_id}' 当前并发: {current_primary_val_on_fail} (配置 min: {scenario_min_val}, 配置可借用 extra: {scenario_extra_to_borrow})"
                )
                if overflow_scenario_key_arg: # 仅当尝试了溢出时记录溢出信息
                    current_overflow_val_on_fail = int(await redis_conn.get(overflow_scenario_key_arg) or 0)
                    # Lua 脚本中，溢出目标的借用上限是其 'min' 值
                    limit_of_overflow_target_for_borrowing_on_fail = overflow_target_min_val
                    log_message_on_fail += (
                        f"    尝试溢出到 '{overflow_scenario_id_cfg}'。"
                        f"      其当前并发: {current_overflow_val_on_fail}"
                        f"      其可借用上限 (min 容量): {limit_of_overflow_target_for_borrowing_on_fail}"
                    )
                    borrowed_by_primary_debug = max(0, current_primary_val_on_fail - scenario_min_val)
                    log_message_on_fail += (
                        f"    主场景 '{original_scenario_id}' 已超出其 min 的部分 (已借用/尝试借用): {borrowed_by_primary_debug} (最大可借用: {scenario_extra_to_borrow})"
                    )
                logger.info(log_message_on_fail)


                if raise_on_limit_flag:
                    logger.warning(
                        f"场景 '{original_scenario_id}' 的速率限制已超出。将引发 HTTPException 429 (raise_on_limit=True)。"
                    )
                    raise HTTPException(
                        status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                        detail=f"场景 {original_scenario_id} 的速率限制已超出。"
                    )
                else:
                    logger.info(
                        f"场景 '{original_scenario_id}' 的速率限制已超出，但按配置继续执行而不获取锁 (raise_on_limit=False)。"
                    )
                    return {
                        "status": "limit_reached_not_raised",
                        "original_scenario_id": original_scenario_id,
                        "effective_scenario_id": original_scenario_id, # 没有获取锁，有效场景是其自身
                        "keys_to_release": [], # 没有获取到键
                        "detail": f"场景 {original_scenario_id} 的速率限制已超出，但按配置继续执行 (未获取锁)。"
                    }

            # 获取成功后的主键当前值
            # primary_key_from_script_result 此时不应为 nil，因为 success_code 不是 0
            val_primary_after_incr = int(await redis_conn.get(primary_key_from_script_result) or 0)

            if success_code == 1: # 成功获取（未使用溢出）
                logger.info(f"  状态：场景 '{original_scenario_id}' 使用自身容量成功获取配额。")
                logger.info(
                    f"    主场景 '{original_scenario_id}' 新并发: {val_primary_after_incr} (Min 容量: {scenario_min_val})")
                acquired_keys_to_release.append(primary_key_from_script_result)
                # effective_scenario_id 保持为 original_scenario_id

            elif success_code == 2: # 通过溢出成功获取
                # overflow_key_from_script_result 此时不应为 nil
                val_overflow_after_incr = int(await redis_conn.get(overflow_key_from_script_result) or 0)
                # 从键名中提取溢出场景的名称
                overflow_scenario_name_from_key = overflow_key_from_script_result.replace(redis_prefix, "")

                logger.info(
                    f"  状态：场景 '{original_scenario_id}' 通过溢出到 '{overflow_scenario_name_from_key}' 成功获取配额。")
                logger.info(
                    f"    主场景 '{original_scenario_id}' 新并发: {val_primary_after_incr} (Min 容量: {scenario_min_val})")
                logger.info(
                    f"    溢出场景 '{overflow_scenario_name_from_key}' 新并发: {val_overflow_after_incr}")

                acquired_keys_to_release.append(primary_key_from_script_result)
                acquired_keys_to_release.append(overflow_key_from_script_result)

                # 更新 effective_scenario_id
                if overflow_key_from_script_result and overflow_key_from_script_result.startswith(redis_prefix):
                    resolved_overflow_name = overflow_key_from_script_result.replace(redis_prefix, "")
                    if resolved_overflow_name in scenario_configs: # 再次检查解析出的名称是否存在于当前配置中
                        effective_scenario_id = resolved_overflow_name
                        logger.info(
                            f"  有效场景：对 '{original_scenario_id}' 的请求由于溢出，现在实际使用 '{effective_scenario_id}' 的容量。")
                    else:
                        # 这不应该发生，因为 Lua 脚本返回的键应该是有效的
                        logger.warning(
                            f"  有效场景：无法将溢出键 '{overflow_key_from_script_result}' 解析为已知的场景配置。将使用原始场景 ID '{original_scenario_id}' 作为有效 ID。")
                        # effective_scenario_id 保持为 original_scenario_id
                else: # Lua 脚本返回了意外的溢出键格式
                     logger.warning(
                            f"  有效场景：Lua 脚本返回的溢出键 '{overflow_key_from_script_result}' 格式意外。将使用原始场景 ID '{original_scenario_id}' 作为有效 ID。")


            return {
                "status": "acquired",
                "original_scenario_id": original_scenario_id,
                "effective_scenario_id": effective_scenario_id,
                "keys_to_release": acquired_keys_to_release
            }

        except redis_exceptions.NoScriptError:
            logger.critical(
                "获取并发时遇到 NoScriptError。Lua 脚本可能已从 Redis 中刷新。将在下次调用时尝试重新加载。")
            # 尝试立即重新加载脚本，以便下一次请求可能成功
            try:
                redis_conn_for_reload = await get_redis_conn() # 获取新的连接以进行重新加载
                await load_lua_scripts_to_redis(redis_conn_for_reload)
                logger.info("在获取并发期间发生 NoScriptError 后成功重新加载 Lua 脚本。")
            except Exception as e_reload:
                logger.error(f"NoScriptError 后重新加载 Lua 脚本失败：{e_reload}")
            # 无论重新加载是否成功，本次请求都失败
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="速率限制服务暂时不可用 (脚本错误，请重试)。"
            )
        except HTTPException: # 重新抛出已捕获的 HTTPException (例如 429 或 400)
            raise
        except Exception as e:
            logger.error(
                f"场景 {original_scenario_id} 的速率限制获取期间发生错误: {type(e).__name__} - {e}", exc_info=True)
            # traceback.format_exc() 会被 exc_info=True 自动包含
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="速率限制期间发生内部服务器错误。"
            )

    async def release_concurrency(self, keys_acquired: List[str]):
        """
        释放由键标识的并发槽，并记录详细信息。
        """
        if not keys_acquired:
            logger.info("调用 release_concurrency 时没有 acquired_keys。不执行任何操作。")
            return

        _, current_script_sha_release, redis_conn = await self._get_script_shas_and_redis_conn()

        # 使用访问器函数获取配置
        scenario_configs = get_scenario_configs() # 用于日志记录中的 min 值
        redis_prefix = get_redis_key_custom_prefix() # 用于从键中提取场景 ID
        default_ttl = get_default_redis_key_ttl_seconds() # 传递给 Lua 脚本

        if not current_script_sha_release:
            logger.critical(f"Lua 释放脚本 SHA 不可用。无法释放键：{keys_acquired}")
            # _get_script_shas_and_redis_conn 内部会尝试重新加载，如果失败则会抛出异常，
            # 因此如果到达这里，意味着重新加载尝试也可能失败了，或者在获取 SHA 之后 SHA 被清除了。
            # 这种情况不应该频繁发生。
            return # 无法执行释放

        # Lua 脚本期望两个键，第二个键可以为空字符串
        keys_for_release_script_final = [keys_acquired[0]]
        if len(keys_acquired) > 1:
            keys_for_release_script_final.append(keys_acquired[1])
        else:
            # 如果只获取了一个键 (没有溢出)，则第二个键参数为空字符串
            keys_for_release_script_final.append("")


        try:
            results = await redis_conn.evalsha(
                current_script_sha_release,
                len(keys_for_release_script_final), # 总是 2 (key1, key2 或 key1, "")
                *keys_for_release_script_final,
                str(default_ttl) # TTL 作为 ARGV[1]
            )

            # Lua 脚本返回 [new_val1, new_val2]
            # results[0] 对应 keys_for_release_script_final[0]
            # results[1] 对应 keys_for_release_script_final[1] (如果提供了)
            for i, key_name_from_list in enumerate(keys_for_release_script_final):
                if key_name_from_list: # 跳过空的第二个键名
                    current_concurrency_after_release = results[i]
                    if not isinstance(current_concurrency_after_release, int):
                        try:
                            # Redis Lua 脚本返回的数字有时可能是字符串形式
                            current_concurrency_after_release = int(current_concurrency_after_release)
                        except (ValueError, TypeError):
                            logger.warning(
                                f"在释放期间无法将键 '{key_name_from_list}' 的结果 '{results[i]}' 转换为整数。跳过此键的日志记录。")
                            continue # 跳过此键的日志记录

                    if current_concurrency_after_release >= 0: # 计数应 >= 0
                        scenario_id_from_key = key_name_from_list.replace(redis_prefix, "")
                        if scenario_id_from_key in scenario_configs: # 检查场景 ID 是否仍在配置中
                            config_min_for_scenario = scenario_configs[scenario_id_from_key]["min"]
                            available_min_slots = max(0, config_min_for_scenario - current_concurrency_after_release)
                            logger.info(
                                f"已释放场景键的并发: '{key_name_from_list}'。"
                                f" 场景 ID: '{scenario_id_from_key}'。"
                                f" 释放后计数: {current_concurrency_after_release}。"
                                f" 配置的 min 容量: {config_min_for_scenario}。"
                                f" 可用的保证 'min' 槽位: {available_min_slots}。"
                            )
                        else: # 场景 ID 不再存在于配置中 (可能在运行时被移除)
                            logger.warning(
                                f"已释放键 '{key_name_from_list}' (当前计数: {current_concurrency_after_release}) "
                                f"但场景 ID '{scenario_id_from_key}' 未在 SCENARIO_CONFIGS 中找到。"
                            )
                    # else: current_concurrency_after_release < 0，这不应该发生

        except redis_exceptions.NoScriptError:
            logger.critical(
                f"释放键 {keys_for_release_script_final} 时发生 NoScriptError。释放脚本 SHA: {current_script_sha_release}。脚本可能已被刷新。")
            # 尝试重新加载脚本，以便未来的释放操作可以成功
            try:
                logger.warning("由于释放期间发生 NoScriptError，尝试重新加载 Lua 脚本。")
                conn_for_reload = await get_redis_conn() # 获取新连接
                await load_lua_scripts_to_redis(conn_for_reload)
            except Exception as e_reload_noscript:
                logger.error(f"释放期间 NoScriptError 后重新加载脚本失败：{e_reload_noscript}")
        except Exception as e_release:
            logger.critical(
                f"释放键 {keys_for_release_script_final} 的并发失败。错误: {type(e_release).__name__} - {e_release}", exc_info=True)
            # traceback.format_exc() 会被 exc_info=True 自动包含