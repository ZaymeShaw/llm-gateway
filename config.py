# config.py
from typing import Dict, Any

# --- 配置 ---
# --- Configurations ---

SCENARIO_CONFIGS: Dict[str, Dict[str, Any]] = {
    "S1": {"min": 20, "extra": 20, "overflow_to_scenario": "S2"}, # 场景S1配置：最小并发20，可额外借用20，溢出到S2
    "S2": {"min": 20, "extra": 20}, # 场景S2配置：最小并发20，可额外借用20
    "S3": {"min": 5, "extra": 60, "overflow_to_scenario": "S2"}, # 场景S3配置：最小并发5，可额外借用60，溢出到S2
    "S4": {"min": 0, "extra": 10}, # 场景S4配置：最小并发0，可额外借用10
    "S5": {"min": 10, "extra": 10}  # 场景S5配置：最小并发10，可额外借用10
}
"""场景配置字典"""

REDIS_URL: str = "redis://localhost:6379"
"""Redis连接URL"""

REDIS_KEY_CUSTOM_PREFIX: str = "llm_gateway_limit_"
"""Redis键的自定义前缀"""

DEFAULT_REDIS_KEY_TTL_SECONDS: int = 3600 # 1 hour
"""Redis键的默认生存时间（秒）。 用于自动清理未正确释放的计数器。"""
"""Default Time-To-Live for Redis keys in seconds. Used for auto-cleanup of counters not properly released."""