# redis_setup.py 的修复版本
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

_last_health_check_time: float = 0.0
"""上次健康检查的时间戳"""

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


async def _test_redis_connection(client) -> bool:
    """测试Redis连接是否可用"""
    try:
        await client.ping()
        return True
    except Exception as e:
        logger.debug(f"Redis连接测试失败: {e}")
        return False


async def _update_connection_health_status():
    """更新Redis连接健康状态"""
    global redis_connection_healthy, _last_health_check_time
    import time

    current_time = time.time()

    # 如果距离上次检查不到5秒，跳过检查以避免频繁测试
    if current_time - _last_health_check_time < 5.0 and redis_connection_healthy:
        return redis_connection_healthy

    if redis_client:
        is_healthy = await _test_redis_connection(redis_client)
        if is_healthy != redis_connection_healthy:
            status_change = "恢复" if is_healthy else "断开"
            logger.info(f"Redis连接状态变更: {status_change}")
        redis_connection_healthy = is_healthy
    else:
        redis_connection_healthy = False

    _last_health_check_time = current_time
    return redis_connection_healthy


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

        # 测试连接并更新状态
        redis_connection_healthy = await _test_redis_connection(redis_client)

        if redis_connection_healthy:
            logger.info("Redis连接初始化成功")
        else:
            logger.error("Redis连接初始化后测试失败")
            raise Exception("Redis连接测试失败")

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

    # 实时检测连接健康状态
    if redis_client:
        await _update_connection_health_status()

    # 如果没有连接或连接不健康，尝试重新初始化
    if not redis_client or not redis_connection_healthy:
        logger.debug("尝试重新初始化Redis连接")
        await init_redis_cluster()

    # 如果仍然没有连接或连接不健康，使用降级模式
    if not redis_client or not redis_connection_healthy:
        from config import is_degraded_mode_enabled
        if is_degraded_mode_enabled():
            logger.debug("使用降级模式处理请求")
            yield degraded_redis
            return
        else:
            raise redis_exceptions.ConnectionError("Redis连接不可用且降级模式已禁用")

    # 返回正常的Redis连接
    try:
        yield redis_client
    except Exception as e:
        logger.error(f"Redis操作失败: {e}")
        # 更新健康状态
        redis_connection_healthy = False
        raise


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
        try:
            if redis_client:
                is_healthy = await _test_redis_connection(redis_client)
                if is_healthy != redis_connection_healthy:
                    status_change = "恢复" if is_healthy else "断开"
                    logger.info(f"定期健康检查: Redis连接{status_change}")
                    redis_connection_healthy = is_healthy
            else:
                if redis_connection_healthy:
                    logger.warning("定期健康检查: Redis客户端未初始化")
                    redis_connection_healthy = False

            await asyncio.sleep(30)  # 每30秒检查一次
        except asyncio.CancelledError:
            logger.info("Redis健康检查任务已取消")
            break
        except Exception as e:
            logger.error(f"Redis健康检查任务异常: {e}")
            await asyncio.sleep(30)


# 兼容性别名
init_redis_pool = init_redis_cluster
shutdown_redis_pool = shutdown_redis_connection