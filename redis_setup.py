# depends/redis_setup.py
import redis.asyncio as aioredis
from redis import exceptions as redis_exceptions
from typing import Optional, Tuple

from get_logger import logger
# 确保从正确的模块导入 Lua 脚本字符串
from lua_scripts import LUA_SCRIPT_ATTEMPT_INCREMENT, LUA_SCRIPT_RELEASE_CONCURRENCY

# 此处的 REDIS_URL 将被 config.py 中的 get_redis_url() 覆盖，
# 但可以保留一个默认值以防直接使用此模块的某些部分 (尽管不推荐)
REDIS_URL = "redis://localhost:6379" # 默认值

# --- 全局变量：Redis连接池和脚本SHA ---
redis_pool: Optional[aioredis.ConnectionPool] = None
"""全局Redis连接池实例"""

SCRIPT_SHA_ATTEMPT: Optional[str] = None
"""尝试获取名额Lua脚本的SHA校验和"""
SCRIPT_SHA_RELEASE: Optional[str] = None
"""释放名额Lua脚本的SHA校验和"""


async def init_redis_pool():
    """
    初始化全局Redis连接池。
    使用来自配置的 REDIS_URL。
    """
    global redis_pool
    if not redis_pool:
        try:
            from config import get_redis_url # 延迟导入以避免循环依赖和确保配置已加载
            actual_redis_url = get_redis_url()
            redis_pool = aioredis.ConnectionPool.from_url(actual_redis_url, decode_responses=True)
            logger.info(f"Redis连接池已使用URL '{actual_redis_url}' 初始化。")
        except Exception as e:
            logger.critical(f"严重：初始化Redis连接池失败：{e}")
            redis_pool = None  # 确保初始化失败时连接池为 None
            raise  # 重新抛出异常以指示失败


async def shutdown_redis_pool():
    """
    安全地关闭并重置全局Redis连接池。
    """
    global redis_pool
    if redis_pool:
        try:
            await redis_pool.disconnect()
            logger.info("Redis连接池已通过 shutdown_redis_pool 安全断开。")
        except Exception as e:
            logger.error(f"关闭Redis连接池时出错：{e}")
        finally:
            redis_pool = None  # 始终重置为 None


async def get_redis_conn() -> aioredis.Redis:
    """
    从连接池获取一个Redis连接。
    如果连接池未初始化，则尝试初始化它。
    """
    global redis_pool
    if not redis_pool:
        logger.warning("调用 get_redis_conn 时 Redis 连接池未初始化，尝试初始化...")
        await init_redis_pool() # init_redis_pool 内部会处理来自配置的 URL
        if not redis_pool:  # 如果在尝试后仍未初始化
            raise redis_exceptions.ConnectionError("无法获取Redis连接：连接池初始化失败。")

    # `redis_pool` 在 `init_redis_pool` 中被确保初始化，所以这里的类型忽略是安全的
    return aioredis.Redis(connection_pool=redis_pool) # type: ignore


async def load_lua_scripts_to_redis(redis_conn: aioredis.Redis) -> Tuple[Optional[str], Optional[str]]:
    """
    将Lua脚本加载到Redis并存储SHA校验和。
    如果脚本已加载 (全局 SHA 存在)，则不重新加载。
    """
    global SCRIPT_SHA_ATTEMPT, SCRIPT_SHA_RELEASE
    loaded_attempt_sha = SCRIPT_SHA_ATTEMPT
    loaded_release_sha = SCRIPT_SHA_RELEASE

    # 即使之前加载过然后被清除 (例如通过测试)，如果 SHA 为 None，也允许重新加载
    if loaded_attempt_sha is None:
        try:
            loaded_attempt_sha = await redis_conn.script_load(LUA_SCRIPT_ATTEMPT_INCREMENT)
            SCRIPT_SHA_ATTEMPT = loaded_attempt_sha  # 更新全局变量
            logger.info(
                f"已加载 LUA_SCRIPT_ATTEMPT_INCREMENT SHA: {loaded_attempt_sha}")
        except redis_exceptions.RedisError as e:
            logger.error(f"加载 LUA_SCRIPT_ATTEMPT_INCREMENT 失败: {e}") # 改为 error 级别
            SCRIPT_SHA_ATTEMPT = None  # 失败时显式重置
            loaded_attempt_sha = None
            # 考虑是否应该在这里重新抛出异常，因为脚本加载失败是关键问题
            # raise # 如果希望应用程序在脚本无法加载时停止

    if loaded_release_sha is None:
        try:
            loaded_release_sha = await redis_conn.script_load(LUA_SCRIPT_RELEASE_CONCURRENCY)
            SCRIPT_SHA_RELEASE = loaded_release_sha  # 更新全局变量
            logger.info(
                f"已加载 LUA_SCRIPT_RELEASE_CONCURRENCY SHA: {loaded_release_sha}")
        except redis_exceptions.RedisError as e:
            logger.error(
                f"加载 LUA_SCRIPT_RELEASE_CONCURRENCY 失败: {e}") # 改为 error 级别
            SCRIPT_SHA_RELEASE = None  # 失败时显式重置
            loaded_release_sha = None
            # raise

    # 如果任一脚本加载失败，记录一个更通用的警告或错误
    if loaded_attempt_sha is None or loaded_release_sha is None:
        logger.warning("一个或多个 Lua 脚本未能成功加载到 Redis。")


    return loaded_attempt_sha, loaded_release_sha


async def get_loaded_script_shas() -> Tuple[Optional[str], Optional[str]]:
    """
    获取已加载的Lua脚本的SHA校验和。
    """
    return SCRIPT_SHA_ATTEMPT, SCRIPT_SHA_RELEASE