# llm-gateway/config.py
import json
import os
import threading
import time
from typing import Dict, Any, List, Optional

from get_logger import logger

_config_data_store: Dict[str, Any] = {}
_last_config_mtime: float = 0.0
_last_check_time: float = 0.0
_default_config_file_path: str = "./config.json"
_check_interval: float = 5.0  # 5秒内不重复检查
_config_lock = threading.RLock()  # 使用可重入锁

# --- 默认配置 ---
DEFAULT_CONFIG = {
    "SCENARIO_CONFIGS": {},
    "REDIS_URL": "redis://localhost:6379",
    "REDIS_CLUSTER_NODES": [],
    "REDIS_CLUSTER_ENABLED": False,
    "REDIS_KEY_CUSTOM_PREFIX": "llm_gateway_limit_",
    "DEFAULT_REDIS_KEY_TTL_SECONDS": 360,
    "REDIS_CONNECTION_TIMEOUT": 5,
    "REDIS_SOCKET_TIMEOUT": 5,
    "REDIS_MAX_CONNECTIONS": 20,
    "ENABLE_DEGRADED_MODE": True,
    "REDIS_CLUSTER_HASH_TAG": "rl_tag"  # <--- 新增：默认哈希标签
}


def get_redis_cluster_hash_tag() -> Optional[str]:
    """获取Redis集群模式下使用的哈希标签"""
    load_config_if_changed(_CONFIG_FILE_PATH_TO_USE)
    return _config_data_store.get("REDIS_CLUSTER_HASH_TAG", DEFAULT_CONFIG["REDIS_CLUSTER_HASH_TAG"])


def _get_effective_config_path(file_path: str = None) -> str:
    """确定有效的配置路径，考虑pytest环境"""
    if file_path is None:
        if 'PYTEST_CURRENT_TEST' in os.environ:
            return os.path.join(os.path.dirname(__file__), "config.json")
        return _default_config_file_path
    return file_path


_CONFIG_FILE_PATH_TO_USE = _get_effective_config_path()


def _do_load_config(file_path: str) -> None:
    """内部函数，用于将配置文件加载到存储中"""
    global _config_data_store, _last_config_mtime
    try:
        with open(file_path, 'r', encoding='utf-8') as f:
            _config_data_store = json.load(f)
        _last_config_mtime = os.path.getmtime(file_path)
        logger.info(f"配置已成功从 {file_path} 加载/重新加载")
        logger.debug(f"加载的 SCENARIO_CONFIGS: {_config_data_store.get('SCENARIO_CONFIGS')}")

        # 验证Redis集群配置
        if _config_data_store.get("REDIS_CLUSTER_ENABLED", False):
            cluster_nodes = _config_data_store.get("REDIS_CLUSTER_NODES", [])
            if not cluster_nodes:
                logger.warning("启用了Redis集群模式但未配置集群节点，将回退到单节点模式")
                _config_data_store["REDIS_CLUSTER_ENABLED"] = False
            else:
                logger.info(f"Redis集群模式已启用，节点数: {len(cluster_nodes)}")

    except FileNotFoundError:
        logger.warning(f"配置文件 {file_path} 未找到")
        if not _config_data_store:
            _config_data_store = DEFAULT_CONFIG.copy()
            logger.info("由于初次加载时未找到文件，已加载默认配置")
        _last_config_mtime = 0
    except json.JSONDecodeError as e:
        logger.error(f"从 {file_path} 解码JSON时出错: {e}")
        if not _config_data_store:
            _config_data_store = DEFAULT_CONFIG.copy()
            logger.info("由于初次加载时JSON解码错误，已加载默认配置")
    except OSError as e:
        logger.error(f"读取配置文件 {file_path} 时发生OS错误: {e}")
        if not _config_data_store:
            _config_data_store = DEFAULT_CONFIG.copy()
            logger.info("由于初次加载时发生OS错误，已加载默认配置")


# def load_config_if_changed(file_path: str = None) -> None:
#     """检查配置文件是否已更改，并在必要时重新加载"""
#     global _last_config_mtime, _config_data_store
#
#     effective_path = _get_effective_config_path(file_path)
#
#     if not os.path.exists(effective_path):
#         if _last_config_mtime != 0 or not _config_data_store:
#             logger.warning(f"配置文件 {effective_path} 未找到或已消失")
#             _do_load_config(effective_path)
#         return
#
#     try:
#         current_mtime = os.path.getmtime(effective_path)
#     except OSError as e:
#         logger.error(f"无法获取 {effective_path} 的修改时间: {e}")
#         return
#
#     if current_mtime > _last_config_mtime or not _config_data_store:
#         action = "初始加载" if not _config_data_store else "重新加载"
#         logger.info(f"检测到配置更改，正在{action}")
#         _do_load_config(effective_path)

def load_config_if_changed(file_path: str = None, force_check: bool = False) -> None:
    """检查配置文件是否已更改，并在必要时重新加载
    Args:
        file_path: 配置文件路径
        force_check: 是否强制检查，忽略时间间隔限制
    """
    global _last_config_mtime, _config_data_store, _last_check_time

    current_time = time.time()

    # 如果不是强制检查，且距离上次检查时间小于间隔，直接返回
    if not force_check and (current_time - _last_check_time) < _check_interval:
        return

    with _config_lock:
        # 双重检查锁定模式
        if not force_check and (current_time - _last_check_time) < _check_interval:
            return

        _last_check_time = current_time
        effective_path = _get_effective_config_path(file_path)

        if not os.path.exists(effective_path):
            if _last_config_mtime != 0 or not _config_data_store:
                logger.warning(f"配置文件 {effective_path} 未找到或已消失")
                _do_load_config(effective_path)
            return

        try:
            current_mtime = os.path.getmtime(effective_path)
        except OSError as e:
            logger.error(f"无法获取 {effective_path} 的修改时间: {e}")
            return

        if current_mtime > _last_config_mtime or not _config_data_store:
            action = "初始加载" if not _config_data_store else "重新加载"
            logger.info(f"检测到配置更改，正在{action}")
            _do_load_config(effective_path)


def set_config_check_interval(interval: float) -> None:
    """设置配置检查间隔（秒）"""
    global _check_interval
    _check_interval = max(1.0, interval)  # 最小1秒
    logger.info(f"配置检查间隔设置为: {_check_interval}秒")


def force_reload_config(file_path: str = None) -> None:
    """强制重新加载配置，忽略时间间隔限制"""
    load_config_if_changed(file_path, force_check=True)


def get_config_last_update_time() -> float:
    """获取配置最后更新时间"""
    return _last_config_mtime


def get_config_check_interval() -> float:
    """获取当前配置检查间隔"""
    return _check_interval


# --- 访问器函数 ---
def get_scenario_configs() -> Dict[str, Dict[str, Any]]:
    load_config_if_changed(_CONFIG_FILE_PATH_TO_USE)
    return _config_data_store.get("SCENARIO_CONFIGS", DEFAULT_CONFIG["SCENARIO_CONFIGS"])


def get_redis_url() -> str:
    load_config_if_changed(_CONFIG_FILE_PATH_TO_USE)
    return _config_data_store.get("REDIS_URL", DEFAULT_CONFIG["REDIS_URL"])


def get_redis_cluster_nodes() -> List[str]:
    """获取Redis集群节点列表"""
    load_config_if_changed(_CONFIG_FILE_PATH_TO_USE)
    return _config_data_store.get("REDIS_CLUSTER_NODES", DEFAULT_CONFIG["REDIS_CLUSTER_NODES"])


def is_redis_cluster_enabled() -> bool:
    """检查是否启用Redis集群模式"""
    load_config_if_changed(_CONFIG_FILE_PATH_TO_USE)
    return _config_data_store.get("REDIS_CLUSTER_ENABLED", DEFAULT_CONFIG["REDIS_CLUSTER_ENABLED"])


def get_redis_key_custom_prefix() -> str:
    load_config_if_changed(_CONFIG_FILE_PATH_TO_USE)
    return _config_data_store.get("REDIS_KEY_CUSTOM_PREFIX", DEFAULT_CONFIG["REDIS_KEY_CUSTOM_PREFIX"])


def get_default_redis_key_ttl_seconds() -> int:
    load_config_if_changed(_CONFIG_FILE_PATH_TO_USE)
    return _config_data_store.get("DEFAULT_REDIS_KEY_TTL_SECONDS", DEFAULT_CONFIG["DEFAULT_REDIS_KEY_TTL_SECONDS"])


def get_redis_connection_timeout() -> int:
    """获取Redis连接超时时间"""
    load_config_if_changed(_CONFIG_FILE_PATH_TO_USE)
    return _config_data_store.get("REDIS_CONNECTION_TIMEOUT", DEFAULT_CONFIG["REDIS_CONNECTION_TIMEOUT"])


def get_redis_socket_timeout() -> int:
    """获取Redis套接字超时时间"""
    load_config_if_changed(_CONFIG_FILE_PATH_TO_USE)
    return _config_data_store.get("REDIS_SOCKET_TIMEOUT", DEFAULT_CONFIG["REDIS_SOCKET_TIMEOUT"])


def get_redis_max_connections() -> int:
    """获取Redis最大连接数"""
    load_config_if_changed(_CONFIG_FILE_PATH_TO_USE)
    return _config_data_store.get("REDIS_MAX_CONNECTIONS", DEFAULT_CONFIG["REDIS_MAX_CONNECTIONS"])


def is_degraded_mode_enabled() -> bool:
    """检查是否启用降级模式"""
    load_config_if_changed(_CONFIG_FILE_PATH_TO_USE)
    return _config_data_store.get("ENABLE_DEGRADED_MODE", DEFAULT_CONFIG["ENABLE_DEGRADED_MODE"])


# 初始加载
logger.info(f"配置模块正在初始化，尝试从以下位置进行初始加载: {_CONFIG_FILE_PATH_TO_USE}")
_do_load_config(_CONFIG_FILE_PATH_TO_USE)

# 记录加载的配置
logger.info(f"初始 SCENARIO_CONFIGS 加载: {get_scenario_configs()}")
logger.info(f"初始 REDIS_URL 加载: {get_redis_url()}")
logger.info(f"Redis集群模式: {'启用' if is_redis_cluster_enabled() else '禁用'}")
if is_redis_cluster_enabled():
    logger.info(f"Redis集群节点: {get_redis_cluster_nodes()}")
logger.info(f"降级模式: {'启用' if is_degraded_mode_enabled() else '禁用'}")
