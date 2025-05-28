# redis_setup.py
import redis.asyncio as aioredis
from redis import exceptions as redis_exceptions
from typing import Optional, Tuple

from get_logger import logger
from lua_scripts import LUA_SCRIPT_ATTEMPT_INCREMENT, LUA_SCRIPT_RELEASE_CONCURRENCY
from config import REDIS_URL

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
        redis_pool = aioredis.ConnectionPool.from_url(REDIS_URL, decode_responses=True)
        logger.info("Redis连接池已初始化。") # Redis pool initialized.

async def get_redis_conn() -> aioredis.Redis:
    """
    从连接池获取一个Redis连接。
    Gets a Redis connection from the pool.

    Returns:
        aioredis.Redis: Redis连接实例。
                        Redis connection instance.
    """
    if not redis_pool:
        await init_redis_pool()
    # `redis_pool` 在 `init_redis_pool` 中被确保初始化，所以这里的类型忽略是安全的
    # `redis_pool` is ensured to be initialized in `init_redis_pool`, so type ignore is safe here
    return aioredis.Redis(connection_pool=redis_pool) # type: ignore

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

    if loaded_attempt_sha is None:
        try:
            loaded_attempt_sha = await redis_conn.script_load(LUA_SCRIPT_ATTEMPT_INCREMENT)
            SCRIPT_SHA_ATTEMPT = loaded_attempt_sha # 更新全局变量
            logger.info(f"已加载 LUA_SCRIPT_ATTEMPT_INCREMENT SHA: {loaded_attempt_sha}") # Loaded LUA_SCRIPT_ATTEMPT_INCREMENT SHA
        except redis_exceptions.RedisError as e:
            logger.info(f"加载 LUA_SCRIPT_ATTEMPT_INCREMENT 失败: {e}") # Failed to load LUA_SCRIPT_ATTEMPT_INCREMENT
            loaded_attempt_sha = None # 加载失败，重置为None

    if loaded_release_sha is None:
        try:
            loaded_release_sha = await redis_conn.script_load(LUA_SCRIPT_RELEASE_CONCURRENCY)
            SCRIPT_SHA_RELEASE = loaded_release_sha # 更新全局变量
            logger.info(f"已加载 LUA_SCRIPT_RELEASE_CONCURRENCY SHA: {loaded_release_sha}") # Loaded LUA_SCRIPT_RELEASE_CONCURRENCY SHA
        except redis_exceptions.RedisError as e:
            logger.info(f"加载 LUA_SCRIPT_RELEASE_CONCURRENCY 失败: {e}") # Failed to load LUA_SCRIPT_RELEASE_CONCURRENCY
            loaded_release_sha = None # 加载失败，重置为None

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