# depends/redis_setup.py
import redis.asyncio as aioredis
from redis import exceptions as redis_exceptions
from typing import Optional, Tuple

from get_logger import logger
from lua_scripts import LUA_SCRIPT_ATTEMPT_INCREMENT, LUA_SCRIPT_RELEASE_CONCURRENCY

REDIS_URL = "redis://localhost:6379"

# --- 全局变量：Redis连接池和脚本SHA ---
# --- Global Variables for Redis Pool and Script SHAs ---
redis_pool: Optional[aioredis.ConnectionPool] = None
"""全局Redis连接池实例"""

SCRIPT_SHA_ATTEMPT: Optional[str] = None
"""尝试获取名额Lua脚本的SHA校验和"""
SCRIPT_SHA_RELEASE: Optional[str] = None
"""释放名额Lua脚本的SHA校验和"""


async def init_redis_pool():
    """
    初始化全局Redis连接池。
    Initializes the global Redis connection pool.
    """
    global redis_pool
    if not redis_pool:
        try:
            redis_pool = aioredis.ConnectionPool.from_url(REDIS_URL, decode_responses=True)
            logger.info("Redis连接池已初始化。")  # Redis pool initialized.
        except Exception as e:
            logger.critical(f"严重：初始化Redis连接池失败：{e}")
            redis_pool = None  # Ensure pool is None if initialization fails
            raise  # Re-raise the exception to signal failure


async def shutdown_redis_pool():  # New function
    """
    安全地关闭并重置全局Redis连接池。
    Safely disconnects and resets the global Redis connection pool.
    """
    global redis_pool
    if redis_pool:
        try:
            await redis_pool.disconnect()
            logger.info("Redis连接池已通过 shutdown_redis_pool 安全断开。")
        except Exception as e:
            logger.error(f"关闭Redis连接池时出错：{e}")
        finally:
            redis_pool = None  # Always reset to None


async def get_redis_conn() -> aioredis.Redis:
    """
    从连接池获取一个Redis连接。
    Gets a Redis connection from the pool.

    Returns:
        aioredis.Redis: Redis连接实例。
                        Redis connection instance.
    """
    global redis_pool  # Ensure we're checking the global
    if not redis_pool:
        # This might be called if init_redis_pool hasn't run or failed.
        # It's better for init_redis_pool to be explicitly called by app lifespan.
        # Consider raising an error here if pool is not initialized,
        # or attempt re-initialization, depending on desired strictness.
        logger.warning("get_redis_conn 调用时 Redis 连接池未初始化，尝试初始化...")
        await init_redis_pool()
        if not redis_pool:  # If still not initialized after attempt
            raise redis_exceptions.ConnectionError("无法获取Redis连接：连接池初始化失败。")

    # `redis_pool` 在 `init_redis_pool` 中被确保初始化，所以这里的类型忽略是安全的
    # `redis_pool` is ensured to be initialized in `init_redis_pool`, so type ignore is safe here
    return aioredis.Redis(connection_pool=redis_pool)  # type: ignore


async def load_lua_scripts_to_redis(redis_conn: aioredis.Redis) -> Tuple[Optional[str], Optional[str]]:
    """
    将Lua脚本加载到Redis并存储SHA校验和。
    Loads Lua scripts into Redis and stores their SHA checksums.

    Args:
        redis_conn (aioredis.Redis): 用于加载脚本的Redis连接。
                                     Redis connection to use for loading scripts.
    Returns:
        Tuple[Optional[str], Optional[str]]: 分别为尝试脚本和释放脚本的SHA值。
                                             SHA values for attempt and release scripts respectively.
    """
    global SCRIPT_SHA_ATTEMPT, SCRIPT_SHA_RELEASE
    loaded_attempt_sha = SCRIPT_SHA_ATTEMPT
    loaded_release_sha = SCRIPT_SHA_RELEASE

    # Allow re-loading if SHAs are None, even if previously loaded then cleared (e.g. by tests)
    # This logic seems fine.

    if loaded_attempt_sha is None:
        try:
            loaded_attempt_sha = await redis_conn.script_load(LUA_SCRIPT_ATTEMPT_INCREMENT)
            SCRIPT_SHA_ATTEMPT = loaded_attempt_sha  # 更新全局变量
            logger.info(
                f"已加载 LUA_SCRIPT_ATTEMPT_INCREMENT SHA: {loaded_attempt_sha}")  # Loaded LUA_SCRIPT_ATTEMPT_INCREMENT SHA
        except redis_exceptions.RedisError as e:
            logger.info(f"加载 LUA_SCRIPT_ATTEMPT_INCREMENT 失败: {e}")  # Failed to load LUA_SCRIPT_ATTEMPT_INCREMENT
            SCRIPT_SHA_ATTEMPT = None  # Explicitly reset on failure
            loaded_attempt_sha = None  # 加载失败，重置为None

    if loaded_release_sha is None:
        try:
            loaded_release_sha = await redis_conn.script_load(LUA_SCRIPT_RELEASE_CONCURRENCY)
            SCRIPT_SHA_RELEASE = loaded_release_sha  # 更新全局变量
            logger.info(
                f"已加载 LUA_SCRIPT_RELEASE_CONCURRENCY SHA: {loaded_release_sha}")  # Loaded LUA_SCRIPT_RELEASE_CONCURRENCY SHA
        except redis_exceptions.RedisError as e:
            logger.info(
                f"加载 LUA_SCRIPT_RELEASE_CONCURRENCY 失败: {e}")  # Failed to load LUA_SCRIPT_RELEASE_CONCURRENCY
            SCRIPT_SHA_RELEASE = None  # Explicitly reset on failure
            loaded_release_sha = None  # 加载失败，重置为None

    return loaded_attempt_sha, loaded_release_sha


async def get_loaded_script_shas() -> Tuple[Optional[str], Optional[str]]:
    """
    获取已加载的Lua脚本的SHA校验和。
    Gets the SHA checksums of the loaded Lua scripts.

    Returns:
        Tuple[Optional[str], Optional[str]]: 尝试脚本和释放脚本的SHA值。
                                             SHA values for attempt and release scripts.
    """
    return SCRIPT_SHA_ATTEMPT, SCRIPT_SHA_RELEASE
