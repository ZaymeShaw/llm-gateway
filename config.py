# depends/config.py
import json
import os
import time
from typing import Dict, Any
from get_logger import logger

_config_data_store: Dict[str, Any] = {}
_last_config_mtime: float = 0.0
# This path assumes the application's Current Working Directory (CWD) is the parent of 'depends'.
# If running tests or scripts directly from 'depends/', this might need adjustment or be handled by how tests set CWD.
_default_config_file_path: str = "depends/config.json"

# --- Default configuration (used if file is missing on first load or decode error) ---
DEFAULT_CONFIG = {
    "SCENARIO_CONFIGS": {
        "S1": {
            "min": 20,
            "extra": 20,
            "overflow_to_scenario": "S2",
            "raise_on_limit": False
        },
        "S2": {
            "min": 20,
            "extra": 0,
            "raise_on_limit": True
        },
        "S3": {
            "min": 5,
            "extra": 10,
            "overflow_to_scenario": "S2",
            "raise_on_limit": True
        },
        "S4": {
            "min": 0,
            "extra": 0,
            "raise_on_limit": True
        },
        "S5": {
            "min": 10,
            "extra": 0,
            "raise_on_limit": False
        }
    },
    "REDIS_URL": "redis://localhost:6379",
    "REDIS_KEY_CUSTOM_PREFIX": "llm_gateway_limit_",
    "DEFAULT_REDIS_KEY_TTL_SECONDS": 360  # Matching the provided config.json
}


def _get_effective_config_path(file_path: str = None) -> str:
    """Determines the effective config path, considering pytest environment."""
    # This logic helps if tests are run from a project root where 'depends/' is a subdirectory.
    # And config.py is inside 'depends/'.
    # __file__ gives path to current file (depends/config.py)
    # os.path.dirname(__file__) gives path to 'depends/' directory
    # os.path.join(os.path.dirname(__file__), "config.json") gives 'depends/config.json'
    if file_path is None:
        if 'PYTEST_CURRENT_TEST' in os.environ:
            return os.path.join(os.path.dirname(__file__), "config.json")
        return _default_config_file_path
    return file_path


_CONFIG_FILE_PATH_TO_USE = _get_effective_config_path()


def _do_load_config(file_path: str) -> None:
    """Internal function to load config from file into the store."""
    global _config_data_store, _last_config_mtime
    try:
        with open(file_path, 'r') as f:
            _config_data_store = json.load(f)
        _last_config_mtime = os.path.getmtime(file_path)
        logger.info(f"Configuration successfully loaded/reloaded from {file_path}.")
        logger.debug(f"Loaded SCENARIO_CONFIGS: {_config_data_store.get('SCENARIO_CONFIGS')}")
    except FileNotFoundError:
        logger.warning(f"Configuration file {file_path} not found.")
        if not _config_data_store:  # If store is empty (first load attempt failed)
            _config_data_store = DEFAULT_CONFIG.copy()
            logger.info("Loaded default configurations as file was not found on initial load.")
        # If file previously existed and now disappeared, retain old config and set mtime to 0 to force check.
        _last_config_mtime = 0
    except json.JSONDecodeError as e:
        logger.error(
            f"Error decoding JSON from {file_path}: {e}. Using current in-memory config (or defaults if first load).")
        if not _config_data_store:  # If store is empty (first load attempt failed due to JSON error)
            _config_data_store = DEFAULT_CONFIG.copy()
            logger.info("Loaded default configurations due to JSON decode error on initial load.")
        # Keep old mtime to avoid constant reload attempts on a persistently corrupt file.
        # If the file is fixed, its mtime will change, which will trigger a reload then.
    except OSError as e:
        logger.error(f"OS error while reading config file {file_path}: {e}. Using current in-memory config.")
        if not _config_data_store:
            _config_data_store = DEFAULT_CONFIG.copy()
            logger.info("Loaded default configurations due to OS error on initial load.")


def load_config_if_changed(file_path: str = None) -> None:
    """Checks if the config file has changed and reloads it if necessary."""
    global _last_config_mtime, _config_data_store

    effective_path = _get_effective_config_path(file_path)

    if not os.path.exists(effective_path):
        # If file doesn't exist, and we previously had a valid mtime (meaning it existed before)
        # or if the config store is empty (initial load), then attempt to load (which will use defaults).
        if _last_config_mtime != 0 or not _config_data_store:
            logger.warning(
                f"Config file {effective_path} not found or has disappeared. Attempting to load defaults or use existing.")
            _do_load_config(
                effective_path)  # This will handle FileNotFoundError and load defaults if _config_data_store is empty
        # else: already logged, and using existing config (which might be defaults)
        return

    try:
        current_mtime = os.path.getmtime(effective_path)
    except OSError as e:
        logger.error(f"Could not get modification time for {effective_path}: {e}. Using existing config.")
        return

    if current_mtime > _last_config_mtime or not _config_data_store:
        action = "initial load" if not _config_data_store else "reload"
        logger.info(
            f"Change detected in {effective_path} (mtime: {current_mtime}, last_mtime: {_last_config_mtime}) or performing {action}.")
        _do_load_config(effective_path)


# --- Accessor functions ---
# These functions will be called by other modules to get configuration values.
# They ensure that the configuration is checked for updates before returning values.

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


# Perform an initial load when the module is first imported.
logger.info(f"Config module initializing. Attempting initial load from: {_CONFIG_FILE_PATH_TO_USE}")
_do_load_config(_CONFIG_FILE_PATH_TO_USE)  # Initial load

# --- Log loaded configuration for verification (optional, uses accessors which also check for changes) ---
logger.info(f"Initial SCENARIO_CONFIGS loaded: {get_scenario_configs()}")
logger.info(f"Initial REDIS_URL loaded: {get_redis_url()}")
logger.info(f"Initial REDIS_KEY_CUSTOM_PREFIX loaded: {get_redis_key_custom_prefix()}")
logger.info(f"Initial DEFAULT_REDIS_KEY_TTL_SECONDS loaded: {get_default_redis_key_ttl_seconds()}")