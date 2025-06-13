# llm-gateway/redis_setup.py
import redis.asyncio as aioredis
from redis.asyncio.cluster import RedisCluster, ClusterNode
from redis import exceptions as redis_exceptions
from typing import Optional, Tuple, Union
import asyncio
from contextlib import asynccontextmanager

from get_logger import logger
from lua_scripts import LUA_SCRIPT_ATTEMPT_INCREMENT, LUA_SCRIPT_RELEASE_CONCURRENCY, LUA_SCRIPT_ATTEMPT_TARGET_SCENARIO
from config import is_degraded_mode_enabled

# --- 全局变量 ---
redis_client: Optional[Union[aioredis.Redis, RedisCluster]] = None
"""全局Redis客户端实例（单节点或集群）"""

init_lock = asyncio.Lock()
"""初始化连接的并发锁"""

SCRIPT_SHA_ATTEMPT: Optional[str] = None
"""尝试获取名额Lua脚本的SHA校验和"""

SCRIPT_SHA_RELEASE: Optional[str] = None
"""释放名额Lua脚本的SHA校验和"""

SCRIPT_SHA_TARGET: Optional[str] = None
"""目标场景脚本"""


class RedisDegradedMode:
    """Redis降级模式的内存实现 (代码保持不变)"""

    # ... 此处代码与原文件一致，为简洁省略 ...
    def __init__(self):
        self.store = {}
        self.lock = asyncio.Lock()

    async def get(self, key: str) -> Optional[str]:
        async with self.lock:
            return self.store.get(key, None)

    async def set(self, key: str, value: str, ex: Optional[int] = None):
        async with self.lock:
            self.store[key] = value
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
            borrower_usage_key = args[1] if len(args) > 1 and args[1] else ""

            scenario_min = int(args[numkeys])
            borrower_extra = int(args[numkeys + 1]) if len(args) > numkeys + 1 else 0
            overflow_target_min = int(args[numkeys + 2]) if len(args) > numkeys + 2 else 0
            ttl = int(args[numkeys + 3]) if len(args) > numkeys + 3 else 0
            main_total_capacity = int(args[numkeys + 4]) if len(args) > numkeys + 4 else scenario_min

            # 获取当前使用量
            main_val = int(self.store.get(scenario_key, 0))
            borrower_usage_val = int(self.store.get(borrower_usage_key, 0)) if borrower_usage_key else 0

            # 检查总容量限制
            total_usage = main_val + borrower_usage_val
            if total_usage >= main_total_capacity:
                return [0, "", ""]

            # 尝试使用主场景min容量
            if main_val < scenario_min:
                new_val = main_val + 1
                self.store[scenario_key] = str(new_val)
                return [1, scenario_key, ""]

            # 尝试使用extra容量（通过借用方式）
            if borrower_usage_key and borrower_usage_val < borrower_extra:
                new_borrower_val = borrower_usage_val + 1
                self.store[borrower_usage_key] = str(new_borrower_val)
                return [2, borrower_usage_key, ""]

            return [0, "", ""]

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

    async def ping(self):
        pass  # Degraded mode ping always succeeds


# 降级模式实例
degraded_redis = RedisDegradedMode()


async def init_redis_cluster():
    """初始化Redis连接"""
    global redis_client

    async with init_lock:
        if redis_client:
            return

        try:
            from config import (
                get_redis_url, get_redis_cluster_nodes, is_redis_cluster_enabled,
                get_redis_connection_timeout, get_redis_socket_timeout,
                get_redis_max_connections
            )

            if is_redis_cluster_enabled():
                cluster_nodes = get_redis_cluster_nodes()
                if not cluster_nodes:
                    raise ValueError("启用了集群模式但未配置集群节点")
                logger.info(f"正在初始化Redis集群，节点: {cluster_nodes}")
                nodes = [ClusterNode(host=node.split(':')[0], port=node.split(':')[1]) for node in
                         cluster_nodes]
                logger.info(f"节点：{nodes}")
                redis_client = RedisCluster(
                    startup_nodes=nodes,
                    decode_responses=True,
                    # password="",
                    # skip_full_coverage_check=True,
                    # max_connections_per_node=get_redis_max_connections() // len(cluster_nodes),
                    # socket_connect_timeout=get_redis_connection_timeout(),
                    # socket_timeout=get_redis_socket_timeout()
                )
            else:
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

            await redis_client.ping()
            logger.info("Redis连接初始化成功")

        except Exception as e:
            logger.error(f"Redis连接初始化失败: {e}")
            redis_client = None
            if not is_degraded_mode_enabled():
                raise Exception(f"Redis连接失败且降级模式已禁用: {e}")
            logger.warning("将使用降级模式（内存存储）")


async def shutdown_redis_connection():
    """关闭Redis连接"""
    global redis_client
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
    获取Redis连接的上下文管理器。
    如果连接不可用，则根据配置返回降级模式客户端或抛出异常。
    """
    global redis_client
    if not redis_client:
        await init_redis_cluster()

    if redis_client:
        yield redis_client
    else:
        if is_degraded_mode_enabled():
            logger.warning("Redis连接不可用，在降级模式下处理请求")
            yield degraded_redis
        else:
            raise redis_exceptions.ConnectionError("Redis连接不可用且降级模式已禁用")


async def load_lua_scripts_to_redis(redis_conn) -> Tuple[Optional[str], Optional[str], Optional[str]]:
    """将Lua脚本加载到Redis并存储SHA校验和"""
    global SCRIPT_SHA_ATTEMPT, SCRIPT_SHA_RELEASE, SCRIPT_SHA_TARGET

    if isinstance(redis_conn, RedisDegradedMode):
        SCRIPT_SHA_ATTEMPT = "attempt_sha_degraded"
        SCRIPT_SHA_RELEASE = "release_sha_degraded"
        SCRIPT_SHA_TARGET = "target_sha_degraded"  # 新增
        logger.info("降级模式：使用模拟的脚本SHA")
        return SCRIPT_SHA_ATTEMPT, SCRIPT_SHA_RELEASE, SCRIPT_SHA_TARGET

    loaded_attempt_sha = SCRIPT_SHA_ATTEMPT
    loaded_release_sha = SCRIPT_SHA_RELEASE
    loaded_target_sha = SCRIPT_SHA_TARGET  # 新增

    # 加载 ATTEMPT 脚本
    if loaded_attempt_sha is None:
        try:
            loaded_attempt_sha = await redis_conn.script_load(LUA_SCRIPT_ATTEMPT_INCREMENT)
            SCRIPT_SHA_ATTEMPT = loaded_attempt_sha
            logger.info(f"已加载 LUA_SCRIPT_ATTEMPT_INCREMENT SHA: {loaded_attempt_sha}")
        except Exception as e:
            logger.error(f"加载 LUA_SCRIPT_ATTEMPT_INCREMENT 失败: {e}")
            loaded_attempt_sha = None

    # 加载 RELEASE 脚本
    if loaded_release_sha is None:
        try:
            loaded_release_sha = await redis_conn.script_load(LUA_SCRIPT_RELEASE_CONCURRENCY)
            SCRIPT_SHA_RELEASE = loaded_release_sha
            logger.info(f"已加载 LUA_SCRIPT_RELEASE_CONCURRENCY SHA: {loaded_release_sha}")
        except Exception as e:
            logger.error(f"加载 LUA_SCRIPT_RELEASE_CONCURRENCY 失败: {e}")
            loaded_release_sha = None

    # 加载 TARGET 脚本（新增）
    if loaded_target_sha is None:
        try:
            loaded_target_sha = await redis_conn.script_load(LUA_SCRIPT_ATTEMPT_TARGET_SCENARIO)
            SCRIPT_SHA_TARGET = loaded_target_sha
            logger.info(f"已加载 LUA_SCRIPT_ATTEMPT_TARGET_SCENARIO SHA: {loaded_target_sha}")
        except Exception as e:
            logger.error(f"加载 LUA_SCRIPT_ATTEMPT_TARGET_SCENARIO 失败: {e}")
            loaded_target_sha = None

    return loaded_attempt_sha, loaded_release_sha, loaded_target_sha


async def get_loaded_script_shas() -> Tuple[Optional[str], Optional[str], Optional[str]]:
    """获取已加载的Lua脚本的SHA校验和"""
    return SCRIPT_SHA_ATTEMPT, SCRIPT_SHA_RELEASE, SCRIPT_SHA_TARGET


# 兼容性别名
init_redis_pool = init_redis_cluster
shutdown_redis_pool = shutdown_redis_connection
