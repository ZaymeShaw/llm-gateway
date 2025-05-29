# depends/redis_setup.py
import redis.asyncio as aioredis
from redis.asyncio.cluster import RedisCluster
from redis import exceptions as redis_exceptions
from typing import Optional, Tuple, Union
import asyncio
from contextlib import asynccontextmanager

from get_logger import logger
from lua_scripts import LUA_SCRIPT_ATTEMPT_INCREMENT, LUA_SCRIPT_RELEASE_CONCURRENCY

# Redis配置
REDIS_URL = "redis://localhost:6379"  # 默认值，将被config覆盖
REDIS_CLUSTER_NODES = []  # 集群节点列表，如果为空则使用单节点模式

# --- 全局变量 ---
redis_client: Optional[Union[aioredis.Redis, RedisCluster]] = None
"""全局Redis客户端实例（单节点或集群）"""

redis_connection_healthy: bool = False
"""Redis连接健康状态标志"""

SCRIPT_SHA_ATTEMPT: Optional[str] = None
"""尝试获取名额Lua脚本的SHA校验和"""

SCRIPT_SHA_RELEASE: Optional[str] = None
"""释放名额Lua脚本的SHA校验和"""

# 降级模式的内存存储
fallback_memory_store: dict = {}
"""当Redis不可用时的内存存储"""

fallback_lock = asyncio.Lock()
"""内存存储的并发锁"""


class RedisDegradedMode:
    """Redis降级模式的内存实现"""

    def __init__(self):
        self.store = {}
        self.lock = asyncio.Lock()

    async def get(self, key: str) -> Optional[str]:
        async with self.lock:
            return self.store.get(key, None)

    async def set(self, key: str, value: str, ex: Optional[int] = None):
        async with self.lock:
            self.store[key] = value
            # 简化的TTL实现（实际生产中应该使用更复杂的机制）
            if ex:
                asyncio.create_task(self._expire_key(key, ex))

    async def incr(self, key: str) -> int:
        async with self.lock:
            current = int(self.store.get(key, 0))
            new_val = current + 1
            self.store[key] = str(new_val)
            return new_val

    async def decr(self, key: str) -> int:
        async with self.lock:
            current = int(self.store.get(key, 0))
            new_val = max(0, current - 1)
            if new_val == 0:
                self.store.pop(key, None)
            else:
                self.store[key] = str(new_val)
            return new_val

    async def delete(self, *keys: str) -> int:
        async with self.lock:
            deleted = 0
            for key in keys:
                if key in self.store:
                    del self.store[key]
                    deleted += 1
            return deleted

    async def exists(self, key: str) -> int:
        async with self.lock:
            return 1 if key in self.store else 0

    async def expire(self, key: str, seconds: int) -> bool:
        async with self.lock:
            if key in self.store:
                asyncio.create_task(self._expire_key(key, seconds))
                return True
            return False

    async def _expire_key(self, key: str, seconds: int):
        """简单的过期机制"""
        await asyncio.sleep(seconds)
        async with self.lock:
            self.store.pop(key, None)

    # 模拟的脚本功能
    async def evalsha(self, sha: str, numkeys: int, *args):
        """降级模式下的简化脚本执行"""
        # 这里需要实现简化版的Lua脚本逻辑
        if sha == SCRIPT_SHA_ATTEMPT:
            return await self._degraded_attempt_increment(numkeys, *args)
        elif sha == SCRIPT_SHA_RELEASE:
            return await self._degraded_release_concurrency(numkeys, *args)
        else:
            raise redis_exceptions.NoScriptError("Script not found in degraded mode")

    async def _degraded_attempt_increment(self, numkeys: int, *args):
        """降级模式下的获取并发逻辑"""
        async with self.lock:
            scenario_key = args[0]
            scenario_min = int(args[numkeys])

            current_val = int(self.store.get(scenario_key, 0))

            # 简化逻辑：只检查是否超过min值
            if current_val < scenario_min:
                new_val = current_val + 1
                self.store[scenario_key] = str(new_val)
                return [1, scenario_key, ""]  # 成功
            else:
                return [0, "", ""]  # 失败

    async def _degraded_release_concurrency(self, numkeys: int, *args):
        """降级模式下的释放并发逻辑"""
        results = []
        for i in range(min(numkeys, 2)):
            if i < len(args) and args[i]:
                key = args[i]
                new_val = await self.decr(key)
                results.append(new_val)
            else:
                results.append(-1)
        return results

    async def script_load(self, script: str) -> str:
        """模拟脚本加载，返回固定的SHA"""
        if script == LUA_SCRIPT_ATTEMPT_INCREMENT:
            return "attempt_sha_degraded"
        elif script == LUA_SCRIPT_RELEASE_CONCURRENCY:
            return "release_sha_degraded"
        return "unknown_sha"


# 降级模式实例
degraded_redis = RedisDegradedMode()


async def init_redis_cluster():
    """初始化Redis集群连接"""
    global redis_client, redis_connection_healthy

    try:
        from config import (
            get_redis_url, get_redis_cluster_nodes, is_redis_cluster_enabled,
            get_redis_connection_timeout, get_redis_socket_timeout,
            get_redis_max_connections, is_degraded_mode_enabled
        )

        if not is_degraded_mode_enabled():
            # 如果禁用了降级模式，Redis连接失败将导致应用失败
            logger.warning("降级模式已禁用，Redis连接失败将导致服务不可用")

        if is_redis_cluster_enabled():
            # 使用集群模式
            cluster_nodes = get_redis_cluster_nodes()
            if not cluster_nodes:
                raise ValueError("启用了集群模式但未配置集群节点")

            logger.info(f"正在初始化Redis集群，节点: {cluster_nodes}")
            redis_client = await RedisCluster(
                startup_nodes=[{"host": node.split(":")[0], "port": int(node.split(":")[1])}
                               for node in cluster_nodes],
                decode_responses=True,
                skip_full_coverage_check=True,
                max_connections_per_node=get_redis_max_connections() // len(cluster_nodes),
                socket_connect_timeout=get_redis_connection_timeout(),
                socket_timeout=get_redis_socket_timeout()
            )
        else:
            # 使用单节点模式
            actual_redis_url = get_redis_url()
            logger.info(f"正在初始化Redis单节点连接: {actual_redis_url}")
            redis_client = aioredis.from_url(
                actual_redis_url,
                decode_responses=True,
                max_connections=get_redis_max_connections(),
                socket_connect_timeout=get_redis_connection_timeout(),
                socket_timeout=get_redis_socket_timeout(),
                retry_on_timeout=True,
                retry_on_error=[redis_exceptions.ConnectionError, redis_exceptions.TimeoutError]
            )

        # 测试连接
        await redis_client.ping()
        redis_connection_healthy = True
        logger.info("Redis连接初始化成功")

    except Exception as e:
        logger.error(f"Redis连接初始化失败: {e}")
        redis_client = None
        redis_connection_healthy = False

        if not is_degraded_mode_enabled():
            raise Exception(f"Redis连接失败且降级模式已禁用: {e}")

        logger.warning("将使用降级模式（内存存储）")


async def shutdown_redis_connection():
    """关闭Redis连接"""
    global redis_client, redis_connection_healthy

    if redis_client:
        try:
            if isinstance(redis_client, RedisCluster):
                await redis_client.close()
            else:
                await redis_client.close()
            logger.info("Redis连接已安全关闭")
        except Exception as e:
            logger.error(f"关闭Redis连接时出错: {e}")
        finally:
            redis_client = None
            redis_connection_healthy = False


@asynccontextmanager
async def get_redis_conn():
    """
    获取Redis连接的上下文管理器
    如果Redis不可用，返回降级模式客户端
    """
    global redis_client, redis_connection_healthy

    # 尝试获取或重新初始化连接
    if not redis_client or not redis_connection_healthy:
        await init_redis_cluster()

    # 如果仍然没有连接，使用降级模式
    if not redis_client or not redis_connection_healthy:
        logger.warning("使用降级模式处理请求")
        yield degraded_redis
        return

    # 测试连接健康性
    try:
        await redis_client.ping()
        redis_connection_healthy = True
        yield redis_client
    except Exception as e:
        logger.error(f"Redis连接失败: {e}")
        redis_connection_healthy = False
        logger.warning("切换到降级模式")
        yield degraded_redis


async def load_lua_scripts_to_redis(redis_conn) -> Tuple[Optional[str], Optional[str]]:
    """
    将Lua脚本加载到Redis并存储SHA校验和
    支持降级模式
    """
    global SCRIPT_SHA_ATTEMPT, SCRIPT_SHA_RELEASE

    # 如果是降级模式
    if isinstance(redis_conn, RedisDegradedMode):
        SCRIPT_SHA_ATTEMPT = "attempt_sha_degraded"
        SCRIPT_SHA_RELEASE = "release_sha_degraded"
        logger.info("降级模式：使用模拟的脚本SHA")
        return SCRIPT_SHA_ATTEMPT, SCRIPT_SHA_RELEASE

    loaded_attempt_sha = SCRIPT_SHA_ATTEMPT
    loaded_release_sha = SCRIPT_SHA_RELEASE

    if loaded_attempt_sha is None:
        try:
            loaded_attempt_sha = await redis_conn.script_load(LUA_SCRIPT_ATTEMPT_INCREMENT)
            SCRIPT_SHA_ATTEMPT = loaded_attempt_sha
            logger.info(f"已加载 LUA_SCRIPT_ATTEMPT_INCREMENT SHA: {loaded_attempt_sha}")
        except Exception as e:
            logger.error(f"加载 LUA_SCRIPT_ATTEMPT_INCREMENT 失败: {e}")
            loaded_attempt_sha = None

    if loaded_release_sha is None:
        try:
            loaded_release_sha = await redis_conn.script_load(LUA_SCRIPT_RELEASE_CONCURRENCY)
            SCRIPT_SHA_RELEASE = loaded_release_sha
            logger.info(f"已加载 LUA_SCRIPT_RELEASE_CONCURRENCY SHA: {loaded_release_sha}")
        except Exception as e:
            logger.error(f"加载 LUA_SCRIPT_RELEASE_CONCURRENCY 失败: {e}")
            loaded_release_sha = None

    return loaded_attempt_sha, loaded_release_sha


async def get_loaded_script_shas() -> Tuple[Optional[str], Optional[str]]:
    """获取已加载的Lua脚本的SHA校验和"""
    return SCRIPT_SHA_ATTEMPT, SCRIPT_SHA_RELEASE


# 健康检查任务
async def redis_health_check_task():
    """定期检查Redis连接健康状态"""
    global redis_connection_healthy

    while True:
        if redis_client:
            try:
                await redis_client.ping()
                if not redis_connection_healthy:
                    logger.info("Redis连接已恢复")
                    redis_connection_healthy = True
            except Exception:
                if redis_connection_healthy:
                    logger.warning("Redis连接已断开")
                    redis_connection_healthy = False

        await asyncio.sleep(30)  # 每30秒检查一次


# 兼容性别名
init_redis_pool = init_redis_cluster
shutdown_redis_pool = shutdown_redis_connection