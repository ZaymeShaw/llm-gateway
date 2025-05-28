# rate_limiter.py
import traceback  #
from typing import Dict, Any, List, Tuple  # Added for type hints

from fastapi import HTTPException, status
from redis import exceptions as redis_exceptions  #

from __init__ import logger
from config import SCENARIO_CONFIGS, REDIS_KEY_CUSTOM_PREFIX, \
    DEFAULT_REDIS_KEY_TTL_SECONDS  # Added DEFAULT_REDIS_KEY_TTL_SECONDS
from redis_setup import get_redis_conn, load_lua_scripts_to_redis, get_loaded_script_shas  #


# InferRequest model is used for type hinting if __call__ is kept or adapted.
# from models import InferRequest

# --- Rate Limiter Class with Manual Acquire/Release ---
class RateLimiter:
    """
    A class providing methods to manually acquire and release concurrency slots
    based on scenario configurations and Redis Lua scripts.
    """

    def __init__(self):
        pass

    async def _get_script_shas_and_redis_conn(self) -> Tuple[str, str, Any]:
        """Helper to get script SHAs and Redis connection, handling script loading."""
        current_script_sha_attempt, current_script_sha_release = await get_loaded_script_shas()  #

        if not current_script_sha_attempt or not current_script_sha_release:  #
            logger.info("Error: Lua scripts not loaded. Attempting to reload...")  #
            try:
                redis_conn_for_reload = await get_redis_conn()
                new_attempt_sha, new_release_sha = await load_lua_scripts_to_redis(redis_conn_for_reload)  #
                if not new_attempt_sha or not new_release_sha:  #
                    raise Exception("Script SHAs still missing after reload.")  #
                current_script_sha_attempt, current_script_sha_release = new_attempt_sha, new_release_sha
                logger.info("Lua scripts reloaded successfully.")  #
            except Exception as e_reload:
                logger.info(f"ERROR: Failed to reload Lua scripts: {e_reload}")  #
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,  #
                    detail="Rate limiting service not ready (script loading issue)."  #
                )

        redis_conn = await get_redis_conn()  #
        return current_script_sha_attempt, current_script_sha_release, redis_conn

    async def acquire_concurrency(self, original_scenario_id: str) -> Dict[str, Any]:
        """
        Attempts to acquire a concurrency slot for the given scenario ID.

        Args:
            original_scenario_id: The scenario ID for which to acquire a slot.

        Returns:
            A dictionary containing the status, original_scenario_id,
            effective_scenario_id, and keys_to_release if successful.
            Example:
            {
                "status": "acquired",
                "original_scenario_id": "S1",
                "effective_scenario_id": "S2", # Can be same as original_scenario_id
                "keys_to_release": ["llm_gateway_limit_S1", "llm_gateway_limit_S2"]
            }

        Raises:
            HTTPException: If scenario ID is invalid, scripts are not loaded,
                           or rate limit is exceeded.
        """
        current_script_sha_attempt, _, redis_conn = await self._get_script_shas_and_redis_conn()

        if not original_scenario_id or original_scenario_id not in SCENARIO_CONFIGS:  #
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,  #
                detail=f"Scenario ID '{original_scenario_id}' is invalid or missing."  #
            )

        config = SCENARIO_CONFIGS[original_scenario_id]  #
        scenario_key = f"{REDIS_KEY_CUSTOM_PREFIX}{original_scenario_id}"  #
        scenario_min_val = config["min"]  #
        scenario_extra_to_borrow = config.get("extra", 0) if config.get("overflow_to_scenario") else 0  #

        overflow_scenario_id_cfg = config.get("overflow_to_scenario")  #
        overflow_scenario_key_arg = ""  #
        overflow_target_min_val = 0  #
        overflow_target_extra_val = 0  #
        is_overflow_target_extra_effective_str = "false"  #

        if overflow_scenario_id_cfg and overflow_scenario_id_cfg in SCENARIO_CONFIGS:  #
            overflow_scenario_key_arg = f"{REDIS_KEY_CUSTOM_PREFIX}{overflow_scenario_id_cfg}"  #
            overflow_config = SCENARIO_CONFIGS[overflow_scenario_id_cfg]  #
            overflow_target_min_val = overflow_config["min"]  #
            overflow_target_extra_val = overflow_config.get("extra", 0)  #
            # The condition for 'is_overflow_target_extra_effective_str' in the original code was:
            # if overflow_config.get("overflow_to_scenario") and overflow_config.get("extra", 0) > 0:
            # This means the *target's* extra is only effective for borrowing if the *target itself* can overflow
            # and has extra. This logic is preserved.
            if overflow_config.get("overflow_to_scenario") and overflow_target_extra_val > 0:  #
                is_overflow_target_extra_effective_str = "true"  #

        keys_for_attempt = [scenario_key]  #
        if overflow_scenario_key_arg:  #
            keys_for_attempt.append(overflow_scenario_key_arg)  #

        args_for_attempt = [  #
            scenario_min_val,  #
            scenario_extra_to_borrow,  #
            overflow_target_min_val,  #
            overflow_target_extra_val,  #
            is_overflow_target_extra_effective_str,  #
            DEFAULT_REDIS_KEY_TTL_SECONDS  #
        ]
        str_args_for_attempt = [str(arg) for arg in args_for_attempt]  #

        try:
            result = await redis_conn.evalsha(  #
                current_script_sha_attempt,  #
                len(keys_for_attempt),  #
                *keys_for_attempt,  #
                *str_args_for_attempt  #
            )

            success_code = int(result[0])  #
            primary_key_from_script_result = result[1]  #
            overflow_key_from_script_result = result[2]  #

            acquired_keys_to_release = []
            effective_scenario_id = original_scenario_id

            logger.info(f"Log: Rate limit evaluation for scenario '{original_scenario_id}':")  #

            if success_code == 0:  # Rate limit exceeded
                # Detailed logging from original __call__
                current_primary_val_on_fail = int(await redis_conn.get(scenario_key) or 0)
                logger.info(f"  Status: Scenario '{original_scenario_id}' rate limit exceeded.")  #
                logger.info(
                    f"    Primary scenario '{original_scenario_id}' current concurrency: {current_primary_val_on_fail} (Limit: {scenario_min_val})")  #
                if overflow_scenario_key_arg:
                    current_overflow_val_on_fail = int(await redis_conn.get(overflow_scenario_key_arg) or 0)
                    limit_of_overflow_target_for_borrowing_on_fail = overflow_target_min_val
                    if is_overflow_target_extra_effective_str == "true":  #
                        limit_of_overflow_target_for_borrowing_on_fail += overflow_target_extra_val
                    logger.info(f"    Overflow option was to '{overflow_scenario_id_cfg}'.")  #
                    logger.info(f"      Its current concurrency: {current_overflow_val_on_fail}")  #
                    logger.info(
                        f"      Its borrowable limit (for this rule): {limit_of_overflow_target_for_borrowing_on_fail}")  #
                    borrowed_by_primary = max(0, current_primary_val_on_fail - scenario_min_val)  #
                    logger.info(
                        f"    Primary scenario '{original_scenario_id}' had borrowed/attempted: {borrowed_by_primary} (Max borrowable: {scenario_extra_to_borrow})")  #

                raise HTTPException(
                    status_code=status.HTTP_429_TOO_MANY_REQUESTS,  #
                    detail=f"Rate limit exceeded for scenario {original_scenario_id}."  #
                )

            val_primary_after_incr = int(await redis_conn.get(primary_key_from_script_result) or 0)  #

            if success_code == 1:  # Acquired from self
                logger.info(f"  Status: Quota acquired for scenario '{original_scenario_id}' using its own capacity.")  #
                logger.info(
                    f"    Primary scenario '{original_scenario_id}' new concurrency: {val_primary_after_incr} (Min capacity: {scenario_min_val})")  #
                acquired_keys_to_release.append(primary_key_from_script_result)  #

            elif success_code == 2:  # Acquired through overflow
                val_overflow_after_incr = int(await redis_conn.get(overflow_key_from_script_result) or 0)  #
                overflow_scenario_name_from_key = overflow_key_from_script_result.replace(REDIS_KEY_CUSTOM_PREFIX,
                                                                                          "")  #

                logger.info(
                    f"  Status: Quota acquired for scenario '{original_scenario_id}' by overflowing to '{overflow_scenario_name_from_key}'.")  #
                # ... (other detailed logger.info statements from original __call__)
                acquired_keys_to_release.append(primary_key_from_script_result)  #
                acquired_keys_to_release.append(overflow_key_from_script_result)  #

                if overflow_key_from_script_result and overflow_key_from_script_result.startswith(
                        REDIS_KEY_CUSTOM_PREFIX):  #
                    resolved_overflow_name = overflow_key_from_script_result.replace(REDIS_KEY_CUSTOM_PREFIX, "")  #
                    if resolved_overflow_name in SCENARIO_CONFIGS:  #
                        effective_scenario_id = resolved_overflow_name  #
                        logger.info(
                            f"  Effective Scenario: Request for '{original_scenario_id}' now effectively using '{effective_scenario_id}' due to overflow.")  #

            return {
                "status": "acquired",
                "original_scenario_id": original_scenario_id,
                "effective_scenario_id": effective_scenario_id,
                "keys_to_release": acquired_keys_to_release
            }

        except redis_exceptions.NoScriptError:  #
            logger.info("CRITICAL: NoScriptError encountered. Lua script might have been flushed from Redis.")  #
            # Attempting to reload SHAs is handled by _get_script_shas_and_redis_conn on next call
            # or could force a reload here and retry. For now, raise.
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,  #
                detail="Rate limiting service temporarily unavailable (script error, please retry)."  #
            )
        except HTTPException:  #
            raise  #
        except Exception as e:  #
            logger.info(
                f"Error during rate limit acquisition for scenario {original_scenario_id}: {type(e).__name__} - {e}")  #
            traceback.logger.info_exc()  #
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,  #
                detail="Internal server error during rate limiting."  #
            )

    async def release_concurrency(self, keys_acquired: List[str]):
        """
        Releases the concurrency slot(s) identified by the keys.

        Args:
            keys_acquired: A list of Redis keys that were acquired.
                           Typically, this comes from the result of `acquire_concurrency`.
                           Example: ["llm_gateway_limit_S1", "llm_gateway_limit_S2"]
                                 or ["llm_gateway_limit_S1"]
        """
        if not keys_acquired:
            return

        _, current_script_sha_release, redis_conn = await self._get_script_shas_and_redis_conn()

        if not current_script_sha_release:
            logger.info(f"CRITICAL: Lua release script SHA not available. Cannot release keys: {keys_acquired}")
            return  # Or raise an error

        keys_for_release_script_final = [keys_acquired[0]]  #
        if len(keys_acquired) > 1:  #
            keys_for_release_script_final.append(keys_acquired[1])  #
        else:
            keys_for_release_script_final.append("")  # Lua script expects a second key, even if empty

        try:
            # logger.info(f"Debug: Releasing keys: {keys_for_release_script_final} with TTL {DEFAULT_REDIS_KEY_TTL_SECONDS}")
            await redis_conn.evalsha(  #
                current_script_sha_release,  #
                len(keys_for_release_script_final),  #
                *keys_for_release_script_final,  #
                str(DEFAULT_REDIS_KEY_TTL_SECONDS)  #
            )
            # logger.info(f"Debug: Successfully released keys: {keys_for_release_script_final}")
        except redis_exceptions.NoScriptError:
            logger.info(
                f"CRITICAL: NoScriptError on release for keys {keys_for_release_script_final}. Release script SHA: {current_script_sha_release}. Scripts might have been flushed.")
            # Consider re-loading scripts here as well if this becomes common.
        except Exception as e_release:  #
            logger.info(
                f"CRITICAL: Failed to release concurrency for keys {keys_for_release_script_final}. Error: {type(e_release).__name__} - {e_release}")  #

    # The original __call__ method could be adapted to use these,
    # or removed if you are only using manual acquire/release.
    # For completeness, here's how it might look if kept as a FastAPI dependency:
    #
    # async def __call__(self, request: Request, body_data: InferRequest):
    #     acquired_info = None
    #     try:
    #         # Assuming InferRequest model is imported
    #         acquired_info = await self.acquire_concurrency(body_data.scenario_id)
    #
    #         # Store info for the request if needed by the endpoint
    #         request.state.effective_scenario_id = acquired_info["effective_scenario_id"]
    #         request.state.original_scenario_id = acquired_info["original_scenario_id"]
    #
    #         yield # Let the request proceed
    #
    #     finally:
    #         if acquired_info and acquired_info.get("keys_to_release"):
    #             await self.release_concurrency(acquired_info["keys_to_release"])