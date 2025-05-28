# rate_limiter.py
import traceback
from typing import Dict, Any, List, Tuple

from fastapi import HTTPException, status
from redis import exceptions as redis_exceptions

from get_logger import logger
from config import SCENARIO_CONFIGS, REDIS_KEY_CUSTOM_PREFIX, \
    DEFAULT_REDIS_KEY_TTL_SECONDS
from redis_setup import get_redis_conn, load_lua_scripts_to_redis, get_loaded_script_shas


class RateLimiter:
    """
    A class providing methods to manually acquire and release concurrency slots
    based on scenario configurations and Redis Lua scripts.
    """

    def __init__(self):
        pass

    async def _get_script_shas_and_redis_conn(self) -> Tuple[str, str, Any]:
        """Helper to get script SHAs and Redis connection, handling script loading."""
        current_script_sha_attempt, current_script_sha_release = await get_loaded_script_shas()

        if not current_script_sha_attempt or not current_script_sha_release:
            logger.warning("Lua scripts not loaded. Attempting to reload...")
            try:
                from redis_setup import redis_pool, init_redis_pool
                if not redis_pool:
                    await init_redis_pool()

                redis_conn_for_reload = await get_redis_conn()
                new_attempt_sha, new_release_sha = await load_lua_scripts_to_redis(redis_conn_for_reload)
                if not new_attempt_sha or not new_release_sha:
                    raise Exception("Script SHAs still missing after reload.")
                current_script_sha_attempt, current_script_sha_release = new_attempt_sha, new_release_sha
                logger.info("Lua scripts reloaded successfully during _get_script_shas_and_redis_conn.")
            except Exception as e_reload:
                logger.error(f"CRITICAL: Failed to reload Lua scripts: {e_reload}")
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="Rate limiting service not ready (script loading issue)."
                )

        redis_conn = await get_redis_conn()
        return current_script_sha_attempt, current_script_sha_release, redis_conn

    async def acquire_concurrency(self, original_scenario_id: str) -> Dict[str, Any]:
        """
        Attempts to acquire a concurrency slot for the given scenario ID.
        """
        current_script_sha_attempt, _, redis_conn = await self._get_script_shas_and_redis_conn()

        if not original_scenario_id or original_scenario_id not in SCENARIO_CONFIGS:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Scenario ID '{original_scenario_id}' is invalid or missing."
            )

        config = SCENARIO_CONFIGS[original_scenario_id]
        # Get the raise_on_limit flag, defaulting to True for safety if somehow not defined
        raise_on_limit_flag = config.get("raise_on_limit", True)

        scenario_key = f"{REDIS_KEY_CUSTOM_PREFIX}{original_scenario_id}"
        scenario_min_val = config["min"]
        # scenario_extra_to_borrow is the 'extra' of the current scenario, used IF it overflows
        scenario_extra_to_borrow = config.get("extra", 0) if config.get("overflow_to_scenario") else 0

        overflow_scenario_id_cfg = config.get("overflow_to_scenario")
        overflow_scenario_key_arg = ""
        overflow_target_min_val = 0
        overflow_target_extra_val = 0
        is_overflow_target_extra_effective_str = "false"

        if overflow_scenario_id_cfg and overflow_scenario_id_cfg in SCENARIO_CONFIGS:
            overflow_scenario_key_arg = f"{REDIS_KEY_CUSTOM_PREFIX}{overflow_scenario_id_cfg}"
            overflow_config = SCENARIO_CONFIGS[overflow_scenario_id_cfg]
            overflow_target_min_val = overflow_config["min"]
            overflow_target_extra_val = overflow_config.get("extra", 0)
            # is_overflow_target_extra_effective: true if the overflow target ITSELF can also overflow and has 'extra'
            if overflow_config.get("overflow_to_scenario") and overflow_target_extra_val > 0:
                is_overflow_target_extra_effective_str = "true"

        keys_for_attempt = [scenario_key]
        if overflow_scenario_key_arg:
            keys_for_attempt.append(overflow_scenario_key_arg)

        args_for_attempt = [
            scenario_min_val,
            scenario_extra_to_borrow,
            overflow_target_min_val,
            overflow_target_extra_val,
            is_overflow_target_extra_effective_str,
            DEFAULT_REDIS_KEY_TTL_SECONDS
        ]
        str_args_for_attempt = [str(arg) for arg in args_for_attempt]

        try:
            result = await redis_conn.evalsha(
                current_script_sha_attempt,
                len(keys_for_attempt),
                *keys_for_attempt,
                *str_args_for_attempt
            )

            success_code = int(result[0])
            primary_key_from_script_result = result[1]
            overflow_key_from_script_result = result[2]

            acquired_keys_to_release = []
            effective_scenario_id = original_scenario_id

            logger.info(f"Log: Rate limit evaluation for scenario '{original_scenario_id}':")

            if success_code == 0:  # Rate limit exceeded
                current_primary_val_on_fail = int(await redis_conn.get(scenario_key) or 0)
                logger.info(f"  Status: Scenario '{original_scenario_id}' rate limit exceeded (or could not acquire).")
                logger.info(
                    f"    Primary scenario '{original_scenario_id}' current concurrency: {current_primary_val_on_fail} (Config min: {scenario_min_val}, Config extra to borrow: {scenario_extra_to_borrow})")
                if overflow_scenario_key_arg:
                    current_overflow_val_on_fail = int(await redis_conn.get(overflow_scenario_key_arg) or 0)
                    limit_of_overflow_target_for_borrowing_on_fail = overflow_target_min_val
                    if is_overflow_target_extra_effective_str == "true":
                        limit_of_overflow_target_for_borrowing_on_fail += overflow_target_extra_val
                    logger.info(f"    Attempted overflow to '{overflow_scenario_id_cfg}'.")
                    logger.info(f"      Its current concurrency: {current_overflow_val_on_fail}")
                    logger.info(
                        f"      Its borrowable limit (based on its config and ARGV[5]): {limit_of_overflow_target_for_borrowing_on_fail}")
                    borrowed_by_primary_debug = max(0, current_primary_val_on_fail - scenario_min_val)
                    logger.info(
                        f"    Primary scenario '{original_scenario_id}' had utilized beyond its min (borrowed/attempted): {borrowed_by_primary_debug} (Max it can borrow: {scenario_extra_to_borrow})")

                if raise_on_limit_flag:
                    logger.warning(
                        f"Rate limit exceeded for scenario '{original_scenario_id}'. Raising HTTPException 429 (raise_on_limit=True)."
                    )
                    raise HTTPException(
                        status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                        detail=f"Rate limit exceeded for scenario {original_scenario_id}."
                    )
                else:
                    logger.info(
                        f"Rate limit exceeded for scenario '{original_scenario_id}', but proceeding without lock as configured (raise_on_limit=False)."
                    )
                    return {
                        "status": "limit_reached_not_raised",
                        "original_scenario_id": original_scenario_id,
                        "effective_scenario_id": original_scenario_id,  # No lock, so effectively original
                        "keys_to_release": [],  # CRITICAL: No keys were acquired
                        "detail": f"Rate limit exceeded for scenario {original_scenario_id}, but proceeding as configured (no lock acquired)."
                    }

            val_primary_after_incr = int(await redis_conn.get(primary_key_from_script_result) or 0)

            if success_code == 1:  # Acquired from self
                logger.info(f"  Status: Quota acquired for scenario '{original_scenario_id}' using its own capacity.")
                logger.info(
                    f"    Primary scenario '{original_scenario_id}' new concurrency: {val_primary_after_incr} (Min capacity: {scenario_min_val})")
                acquired_keys_to_release.append(primary_key_from_script_result)

            elif success_code == 2:  # Acquired through overflow
                val_overflow_after_incr = int(await redis_conn.get(overflow_key_from_script_result) or 0)
                overflow_scenario_name_from_key = overflow_key_from_script_result.replace(REDIS_KEY_CUSTOM_PREFIX, "")

                logger.info(
                    f"  Status: Quota acquired for scenario '{original_scenario_id}' by overflowing to '{overflow_scenario_name_from_key}'.")
                logger.info(
                    f"    Primary scenario '{original_scenario_id}' new concurrency: {val_primary_after_incr} (Min capacity: {scenario_min_val})")
                logger.info(
                    f"    Overflow scenario '{overflow_scenario_name_from_key}' new concurrency: {val_overflow_after_incr}")

                acquired_keys_to_release.append(primary_key_from_script_result)
                acquired_keys_to_release.append(overflow_key_from_script_result)

                if overflow_key_from_script_result and overflow_key_from_script_result.startswith(
                        REDIS_KEY_CUSTOM_PREFIX):
                    resolved_overflow_name = overflow_key_from_script_result.replace(REDIS_KEY_CUSTOM_PREFIX, "")
                    if resolved_overflow_name in SCENARIO_CONFIGS:
                        effective_scenario_id = resolved_overflow_name  # Set effective ID to the one providing capacity
                        logger.info(
                            f"  Effective Scenario: Request for '{original_scenario_id}' now effectively using capacity from '{effective_scenario_id}' due to overflow.")
                    else:  # Should not happen if keys are well-formed
                        logger.warning(
                            f"  Effective Scenario: Could not resolve overflow key '{overflow_key_from_script_result}' to a known scenario config.")

            return {
                "status": "acquired",
                "original_scenario_id": original_scenario_id,
                "effective_scenario_id": effective_scenario_id,
                "keys_to_release": acquired_keys_to_release
            }

        except redis_exceptions.NoScriptError:
            logger.critical(
                "NoScriptError encountered for acquisition. Lua script might have been flushed from Redis. Attempting reload on next call.")
            try:
                redis_conn_for_reload = await get_redis_conn()
                await load_lua_scripts_to_redis(redis_conn_for_reload)
                logger.info("Lua scripts reloaded successfully after NoScriptError during acquisition.")
            except Exception as e_reload:
                logger.error(f"Failed to reload Lua scripts after NoScriptError: {e_reload}")

            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Rate limiting service temporarily unavailable (script error, please retry)."
            )
        except HTTPException:  # Re-raise HTTPExceptions (like 429 if raise_on_limit_flag was true)
            raise
        except Exception as e:
            logger.error(
                f"Error during rate limit acquisition for scenario {original_scenario_id}: {type(e).__name__} - {e}")
            logger.error(traceback.format_exc())
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Internal server error during rate limiting."
            )

    async def release_concurrency(self, keys_acquired: List[str]):
        """
        Releases the concurrency slot(s) identified by the keys and logs details.
        """
        if not keys_acquired:  # This can happen if acquire_concurrency returned without keys (e.g. limit_reached_not_raised)
            logger.info("Release concurrency called with no keys_acquired. No action taken.")
            return

        _, current_script_sha_release, redis_conn = await self._get_script_shas_and_redis_conn()

        if not current_script_sha_release:
            logger.critical(f"Lua release script SHA not available. Cannot release keys: {keys_acquired}")
            try:
                logger.warning(
                    "Attempting to reload Lua scripts because release SHA is missing for release_concurrency.")
                from redis_setup import redis_pool, init_redis_pool  # Ensure pool is available
                if not redis_pool: await init_redis_pool()
                conn_for_reload = await get_redis_conn()
                _, current_script_sha_release = await load_lua_scripts_to_redis(conn_for_reload)  # Reload both
                if not current_script_sha_release:
                    logger.critical(
                        "Failed to reload release script SHA. Concurrency release for {keys_acquired} will be skipped.")
                    return
                logger.info("Release script SHA reloaded successfully during release_concurrency.")
            except Exception as e_reload:
                logger.critical(
                    f"Error reloading release script SHA during release_concurrency: {e_reload}. Release for {keys_acquired} skipped.")
                return

        keys_for_release_script_final = [keys_acquired[0]]
        if len(keys_acquired) > 1:
            keys_for_release_script_final.append(keys_acquired[1])
        else:
            keys_for_release_script_final.append("")  # Lua script expects two KEY args

        try:
            results = await redis_conn.evalsha(
                current_script_sha_release,
                len(keys_for_release_script_final),
                *keys_for_release_script_final,
                str(DEFAULT_REDIS_KEY_TTL_SECONDS)
            )

            for i, key_name_from_list in enumerate(keys_for_release_script_final):
                if key_name_from_list:
                    current_concurrency_after_release = results[i]
                    if not isinstance(current_concurrency_after_release, int):
                        try:
                            current_concurrency_after_release = int(current_concurrency_after_release)
                        except (ValueError, TypeError):
                            logger.warning(
                                f"Could not convert result '{results[i]}' to int for key '{key_name_from_list}' during release. Skipping log for this key.")
                            continue

                    if current_concurrency_after_release >= 0:
                        scenario_id_from_key = key_name_from_list.replace(REDIS_KEY_CUSTOM_PREFIX, "")
                        if scenario_id_from_key in SCENARIO_CONFIGS:
                            config_min_for_scenario = SCENARIO_CONFIGS[scenario_id_from_key]["min"]
                            available_min_slots = max(0, config_min_for_scenario - current_concurrency_after_release)
                            logger.info(
                                f"Concurrency released for scenario_key: '{key_name_from_list}'. "
                                f"Scenario ID: '{scenario_id_from_key}'. "
                                f"Count after release: {current_concurrency_after_release}. "
                                f"Configured min capacity: {config_min_for_scenario}. "
                                f"Available guaranteed 'min' slots: {available_min_slots}."
                            )
                        else:
                            logger.warning(
                                f"Released key '{key_name_from_list}' (current count: {current_concurrency_after_release}) "
                                f"but scenario ID '{scenario_id_from_key}' not found in SCENARIO_CONFIGS."
                            )

        except redis_exceptions.NoScriptError:
            logger.critical(
                f"NoScriptError on release for keys {keys_for_release_script_final}. Release script SHA: {current_script_sha_release}. Scripts might have been flushed.")
            try:
                logger.warning("Attempting to reload Lua scripts because of NoScriptError during release.")
                conn_for_reload = await get_redis_conn()
                await load_lua_scripts_to_redis(conn_for_reload)
            except Exception as e_reload_noscript:
                logger.error(f"Failed to reload scripts after NoScriptError during release: {e_reload_noscript}")
        except Exception as e_release:
            logger.critical(
                f"Failed to release concurrency for keys {keys_for_release_script_final}. Error: {type(e_release).__name__} - {e_release}")
            logger.error(traceback.format_exc())