# depends/config.py
import json
import os
from typing import Dict, Any

from get_logger import logger

_config_data_store: Dict[str, Any] = {}
_last_config_mtime: float = 0.0
# 此路径假定应用程序的当前工作目录 (CWD) 是 'depends' 的父目录。
# 如果直接从 'depends/' 运行测试或脚本，这可能需要调整或由测试设置 CWD 的方式处理。
_default_config_file_path: str = "./config.json"

# --- 默认配置 (如果在首次加载时文件丢失或解码错误，则使用) ---
DEFAULT_CONFIG = {
    "SCENARIO_CONFIGS": {
    },
    "REDIS_URL": "redis://localhost:6379",
    "REDIS_KEY_CUSTOM_PREFIX": "llm_gateway_limit_",
    "DEFAULT_REDIS_KEY_TTL_SECONDS": 360  # 与提供的 config.json 匹配
}


def _get_effective_config_path(file_path: str = None) -> str:
    """确定有效的配置路径，考虑 pytest 环境。"""
    # 如果测试从项目根目录运行，其中 'depends/' 是一个子目录，则此逻辑会有所帮助。
    # 并且 config.py 位于 'depends/' 内部。
    # __file__ 给出当前文件的路径 (depends/config.py)
    # os.path.dirname(__file__) 给出 'depends/' 目录的路径
    # os.path.join(os.path.dirname(__file__), "config.json") 给出 'depends/config.json'
    if file_path is None:
        if 'PYTEST_CURRENT_TEST' in os.environ:
            return os.path.join(os.path.dirname(__file__), "config.json")
        return _default_config_file_path
    return file_path


_CONFIG_FILE_PATH_TO_USE = _get_effective_config_path()


def _do_load_config(file_path: str) -> None:
    """内部函数，用于将配置文件加载到存储中。"""
    global _config_data_store, _last_config_mtime
    try:
        with open(file_path, 'r') as f:
            _config_data_store = json.load(f)
        _last_config_mtime = os.path.getmtime(file_path)
        logger.info(f"配置已成功从 {file_path} 加载/重新加载。")
        logger.debug(f"加载的 SCENARIO_CONFIGS: {_config_data_store.get('SCENARIO_CONFIGS')}")
    except FileNotFoundError:
        logger.warning(f"配置文件 {file_path} 未找到。")
        if not _config_data_store:  # 如果存储为空 (首次加载尝试失败)
            _config_data_store = DEFAULT_CONFIG.copy()
            logger.info("由于初次加载时未找到文件，已加载默认配置。")
        # 如果文件先前存在但现在消失了，则保留旧配置并将 mtime 设置为 0 以强制检查。
        _last_config_mtime = 0
    except json.JSONDecodeError as e:
        logger.error(
            f"从 {file_path} 解码 JSON 时出错: {e}。正在使用当前内存中的配置 (如果首次加载，则为默认配置)。")
        if not _config_data_store:  # 如果存储为空 (由于 JSON 错误导致首次加载尝试失败)
            _config_data_store = DEFAULT_CONFIG.copy()
            logger.info("由于初次加载时 JSON 解码错误，已加载默认配置。")
        # 保留旧的 mtime 以避免对持久损坏的文件进行持续的重新加载尝试。
        # 如果文件已修复，其 mtime 将会更改，这将触发重新加载。
    except OSError as e:
        logger.error(f"读取配置文件 {file_path} 时发生 OS 错误: {e}。正在使用当前内存中的配置。")
        if not _config_data_store:
            _config_data_store = DEFAULT_CONFIG.copy()
            logger.info("由于初次加载时发生 OS 错误，已加载默认配置。")


def load_config_if_changed(file_path: str = None) -> None:
    """检查配置文件是否已更改，并在必要时重新加载它。"""
    global _last_config_mtime, _config_data_store

    effective_path = _get_effective_config_path(file_path)

    if not os.path.exists(effective_path):
        # 如果文件不存在，并且我们之前有一个有效的 mtime (意味着它之前存在)
        # 或者如果配置存储为空 (初始加载)，则尝试加载 (这将使用默认值)。
        if _last_config_mtime != 0 or not _config_data_store:
            logger.warning(
                f"配置文件 {effective_path} 未找到或已消失。尝试加载默认配置或使用现有配置。")
            _do_load_config(
                effective_path)  # 这将处理 FileNotFoundError 并在 _config_data_store 为空时加载默认值
        # else: 已经记录，并且正在使用现有配置 (可能是默认配置)
        return

    try:
        current_mtime = os.path.getmtime(effective_path)
    except OSError as e:
        logger.error(f"无法获取 {effective_path} 的修改时间: {e}。正在使用现有配置。")
        return

    if current_mtime > _last_config_mtime or not _config_data_store:
        action = "初始加载" if not _config_data_store else "重新加载"
        logger.info(
            f"在 {effective_path} 中检测到更改 (mtime: {current_mtime}, last_mtime: {_last_config_mtime}) 或正在执行 {action}。")
        _do_load_config(effective_path)


# --- 访问器函数 ---
# 这些函数将由其他模块调用以获取配置值。
# 它们确保在返回值之前检查配置的更新。

def get_scenario_configs() -> Dict[str, Dict[str, Any]]:
    load_config_if_changed(_CONFIG_FILE_PATH_TO_USE)
    return _config_data_store.get("SCENARIO_CONFIGS", DEFAULT_CONFIG["SCENARIO_CONFIGS"])


def get_redis_url() -> str:
    load_config_if_changed(_CONFIG_FILE_PATH_TO_USE)
    return _config_data_store.get("REDIS_URL", DEFAULT_CONFIG["REDIS_URL"])


def get_redis_key_custom_prefix() -> str:
    load_config_if_changed(_CONFIG_FILE_PATH_TO_USE)
    return _config_data_store.get("REDIS_KEY_CUSTOM_PREFIX", DEFAULT_CONFIG["REDIS_KEY_CUSTOM_PREFIX"])


def get_default_redis_key_ttl_seconds() -> int:
    load_config_if_changed(_CONFIG_FILE_PATH_TO_USE)
    return _config_data_store.get("DEFAULT_REDIS_KEY_TTL_SECONDS", DEFAULT_CONFIG["DEFAULT_REDIS_KEY_TTL_SECONDS"])


# 首次导入模块时执行初始加载。
logger.info(f"配置模块正在初始化。尝试从以下位置进行初始加载: {_CONFIG_FILE_PATH_TO_USE}")
_do_load_config(_CONFIG_FILE_PATH_TO_USE)  # 初始加载

# --- 记录加载的配置以进行验证 (可选，使用也会检查更改的访问器) ---
logger.info(f"初始 SCENARIO_CONFIGS 加载: {get_scenario_configs()}")
logger.info(f"初始 REDIS_URL 加载: {get_redis_url()}")
logger.info(f"初始 REDIS_KEY_CUSTOM_PREFIX 加载: {get_redis_key_custom_prefix()}")
logger.info(f"初始 DEFAULT_REDIS_KEY_TTL_SECONDS 加载: {get_default_redis_key_ttl_seconds()}")