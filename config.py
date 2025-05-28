# config.py
from typing import Dict, Any

# --- 配置 ---
# --- Configurations ---

SCENARIO_CONFIGS: Dict[str, Dict[str, Any]] = {
    "S1": {
        "min": 20, # Guaranteed minimum concurrent slots for S1.
        "extra": 20, # Additional slots S1 can *borrow* from its 'overflow_to_scenario' (S2) after its own 'min' is used.
                     # This 'extra' is NOT automatically added to S1's own capacity if it doesn't define an overflow target.
        "overflow_to_scenario": "S2",
        "raise_on_limit": True # If True, raise HTTP 429 when rate limited. If False, proceed without acquiring lock.
    },
    "S2": {
        "min": 20,   # Guaranteed minimum concurrent slots for S2.
        "extra": 20, # When another scenario (e.g., S1) overflows TO S2:
                     # S2 acts as the 'overflow_target'. Its 'min' (20) is available for borrowing.
                     # Its 'extra' (20) here would only become available for borrowing if S2 itself
                     # had an 'overflow_to_scenario' defined and a positive 'extra' (making ARGV[5] 'true' in Lua).
                     # Since S2 doesn't have its own 'overflow_to_scenario' in this config, only its 'min' can be borrowed from.
                     # For S2's OWN requests (when S2 is the primary scenario): S2's 'extra' is NOT used to
                     # increase its capacity beyond 'min', as it has no 'overflow_to_scenario' to trigger borrowing.
                     # So, S2's own max capacity for its requests is 'min' (20).
        "raise_on_limit": True
    },
    "S3": {
        "min": 5,
        "extra": 60, # S3 can borrow up to 60 slots from S2 (limited by S2's availability and S2's rules for lending).
        "overflow_to_scenario": "S2",
        "raise_on_limit": True
    },
    "S4": {
        "min": 0,    # S4 has min 0.
        "extra": 10, # This 'extra' is unused for S4's own requests as it has no 'overflow_to_scenario'.
                     # Effectively, S4 cannot acquire any slots for its own requests.
        "raise_on_limit": True
    },
    "S5": {
        "min": 10,
        "extra": 10, # Unused for S5's own requests as no 'overflow_to_scenario'. Max capacity for S5's requests is 'min' (10).
        "raise_on_limit": False # Example: S5 will not raise 429; will proceed without lock if limit is hit.
    }
}

REDIS_URL: str = "redis://localhost:6379"
"""Redis连接URL"""

REDIS_KEY_CUSTOM_PREFIX: str = "llm_gateway_limit_"
"""Redis键的自定义前缀"""

DEFAULT_REDIS_KEY_TTL_SECONDS: int = 3600 # 1 hour
"""Redis键的默认生存时间（秒）。 用于自动清理未正确释放的计数器。"""
"""Default Time-To-Live for Redis keys in seconds. Used for auto-cleanup of counters not properly released."""