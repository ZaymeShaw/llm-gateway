<<<<<<< HEAD
import redis
import json
import os
import time
from typing import Dict, Any, Tuple, Optional
from dataclasses import dataclass
from contextlib import contextmanager
=======
# rate_limiter.py 的修复版本
import traceback
from typing import Dict, Any, List, Tuple
>>>>>>> b87746964db16e7245f902c87c05131f4ff823df

@dataclass
class AcquireResult:
    """并发获取结果"""
    success: bool
    key_used: str
    borrow_type: str  # "self", "borrowed", "rate_limit_disabled"
    reason: str = ""

<<<<<<< HEAD
class OptimizedRateLimiter:
    """优化后的限流器"""
    
    def __init__(self, redis_client: redis.Redis, config_file_path: str):
        self.redis_client = redis_client
        self.config_file_path = config_file_path
        self.config = {}
        self.config_last_modified = 0
        
        # 加载Lua脚本
        self._load_lua_scripts()
        
        # 初始加载配置
        self._reload_config_if_needed()
    
    def _load_lua_scripts(self):
        """加载Lua脚本"""
        # 获取并发增量脚本
        self.lua_attempt_increment = """
            local scenario_key = KEYS[1]
            local scenario_borrowed_key = KEYS[2]
            local overflow_key = KEYS[3]
            local overflow_lent_key = KEYS[4]
            
            local scenario_min = tonumber(ARGV[1])
            local scenario_extra_to_borrow = tonumber(ARGV[2])
            local overflow_target_min = tonumber(ARGV[3])
            local ttl = tonumber(ARGV[4])
            local enable_rate_limit = tonumber(ARGV[5])
            
            if enable_rate_limit == 0 then
                return {1, "rate_limit_disabled", ""}
            end
            
            local current_scenario_self = tonumber(redis.call('GET', scenario_key) or 0)
            local current_scenario_borrowed = tonumber(redis.call('GET', scenario_borrowed_key) or 0)
            local current_overflow_self = tonumber(redis.call('GET', overflow_key) or 0)
            local current_overflow_lent = tonumber(redis.call('GET', overflow_lent_key) or 0)
            
            if current_scenario_self < scenario_min then
                redis.call('INCR', scenario_key)
                if ttl > 0 then 
                    redis.call('EXPIRE', scenario_key, ttl) 
                end
                return {1, scenario_key, "self"}
            end
            
            if scenario_extra_to_borrow <= 0 then
                return {0, "", "no_extra_quota"}
            end
            
            if current_scenario_borrowed >= scenario_extra_to_borrow then
                return {0, "", "borrowed_quota_exhausted"}
            end
            
            local overflow_available = overflow_target_min - current_overflow_self - current_overflow_lent
            if overflow_available <= 0 then
                return {0, "", "overflow_quota_exhausted"}
            end
            
            redis.call('INCR', scenario_borrowed_key)
            redis.call('INCR', overflow_lent_key)
            
            if ttl > 0 then
                redis.call('EXPIRE', scenario_borrowed_key, ttl)
                redis.call('EXPIRE', overflow_lent_key, ttl)
            end
            
            return {1, scenario_borrowed_key, "borrowed"}
        """
        
        # 释放并发脚本
        self.lua_decrement = """
            local scenario_key = KEYS[1]
            local scenario_borrowed_key = KEYS[2]
            local overflow_key = KEYS[3]
            local overflow_lent_key = KEYS[4]
            
            local key_to_decrement = ARGV[1]
            local borrow_type = ARGV[2]
            local enable_rate_limit = tonumber(ARGV[3])
            
            if enable_rate_limit == 0 or borrow_type == "rate_limit_disabled" then
                return {1, "rate_limit_disabled"}
            end
            
            if borrow_type == "self" then
                local current_val = tonumber(redis.call('GET', scenario_key) or 0)
                if current_val > 0 then
                    redis.call('DECR', scenario_key)
                end
                return {1, "self_released"}
                
            elseif borrow_type == "borrowed" then
                local current_borrowed = tonumber(redis.call('GET', scenario_borrowed_key) or 0)
                local current_lent = tonumber(redis.call('GET', overflow_lent_key) or 0)
                
                if current_borrowed > 0 then
                    redis.call('DECR', scenario_borrowed_key)
                end
                if current_lent > 0 then
                    redis.call('DECR', overflow_lent_key)
                end
                return {1, "borrowed_released"}
            end
            
            return {0, "invalid_borrow_type"}
        """
        
        # 获取状态脚本
        self.lua_get_status = """
            local scenario_key = KEYS[1]
            local scenario_borrowed_key = KEYS[2]
            local overflow_key = KEYS[3]
            local overflow_lent_key = KEYS[4]
            
            local scenario_min = tonumber(ARGV[1])
            local scenario_extra = tonumber(ARGV[2])
            local overflow_target_min = tonumber(ARGV[3])
            
            local scenario_self = tonumber(redis.call('GET', scenario_key) or 0)
            local scenario_borrowed = tonumber(redis.call('GET', scenario_borrowed_key) or 0)
            local overflow_self = tonumber(redis.call('GET', overflow_key) or 0)
            local overflow_lent = tonumber(redis.call('GET', overflow_lent_key) or 0)
            
            local scenario_total = scenario_self + scenario_borrowed
            local scenario_available_self = math.max(0, scenario_min - scenario_self)
            local scenario_available_borrowed = math.max(0, scenario_extra - scenario_borrowed)
            
            local overflow_total = overflow_self + overflow_lent
            local overflow_available = math.max(0, overflow_target_min - overflow_total)
            
            return {
                scenario_self,
                scenario_borrowed, 
                scenario_total,
                scenario_available_self,
                scenario_available_borrowed,
                overflow_self,
                overflow_lent,
                overflow_total,
                overflow_available
            }
        """
    
    def _reload_config_if_needed(self):
        """检查并重新加载配置文件（热更新）"""
        try:
            current_mtime = os.path.getmtime(self.config_file_path)
            if current_mtime > self.config_last_modified:
                with open(self.config_file_path, 'r', encoding='utf-8') as f:
                    self.config = json.load(f)
                self.config_last_modified = current_mtime
                print(f"配置文件已重新加载: {self.config_file_path}")
        except Exception as e:
            print(f"重新加载配置文件失败: {e}")
    
    def _is_redis_available(self) -> bool:
        """检查Redis是否可用"""
        try:
            self.redis_client.ping()
            return True
        except Exception:
            return False
    
    def _get_redis_keys(self, scenario: str) -> Tuple[str, str, str, str]:
        """获取Redis键名"""
        scenario_key = f"rate_limit:{scenario}:self"
        scenario_borrowed_key = f"rate_limit:{scenario}:borrowed"
        
        config = self.config.get(scenario, {})
        overflow_to_scenario = config.get("overflow_to_scenario")
        
        if overflow_to_scenario:
            overflow_key = f"rate_limit:{overflow_to_scenario}:self"
            overflow_lent_key = f"rate_limit:{overflow_to_scenario}:lent"
        else:
            # 使用虚拟键名，确保Lua脚本正常执行
            overflow_key = f"rate_limit:__dummy__:self"
            overflow_lent_key = f"rate_limit:__dummy__:lent"
        
        return scenario_key, scenario_borrowed_key, overflow_key, overflow_lent_key
    
    def acquire_concurrency(self, scenario: str) -> AcquireResult:
        """获取并发配额"""
        # 热更新配置
        self._reload_config_if_needed()
        
        # 服务降级：Redis不可用时直接放行
        if not self._is_redis_available():
            print("Redis不可用，服务降级：不进行流量控制")
            return AcquireResult(
                success=True,
                key_used="redis_unavailable", 
                borrow_type="redis_unavailable"
            )
        
        # 获取配置
        config = self.config.get(scenario, {})
        enable_rate_limit = self.config.get("enable_rate_limit", True)
        
        if not enable_rate_limit:
            return AcquireResult(
                success=True,
                key_used="rate_limit_disabled",
                borrow_type="rate_limit_disabled"
            )
        
        scenario_min = config.get("min", 1)
        scenario_extra = config.get("extra", 0)
        overflow_to_scenario = config.get("overflow_to_scenario")
        overflow_target_min = 1  # 默认值
        ttl = config.get("ttl", 300)  # 默认5分钟过期
        
        # 只有配置了overflow_to_scenario，extra才生效
        scenario_extra_to_borrow = scenario_extra if overflow_to_scenario else 0
        
        # 获取目标场景的min配置
        if overflow_to_scenario:
            overflow_config = self.config.get(overflow_to_scenario, {})
            overflow_target_min = overflow_config.get("min", 1)
        
        # 获取Redis键
        keys = self._get_redis_keys(scenario)
        
        try:
            # 执行Lua脚本
            result = self.redis_client.eval(
                self.lua_attempt_increment,
                4,  # 4个keys
                *keys,
                scenario_min,
                scenario_extra_to_borrow,
                overflow_target_min,
                ttl,
                1 if enable_rate_limit else 0
            )
            
            success = bool(result[0])
            key_used = result[1] if len(result) > 1 else ""
            borrow_type = result[2] if len(result) > 2 else ""
            reason = result[3] if len(result) > 3 else ""
            
            return AcquireResult(
                success=success,
                key_used=key_used,
                borrow_type=borrow_type,
                reason=reason
            )
            
        except Exception as e:
            print(f"获取并发配额失败: {e}")
            # 异常时也降级处理
            return AcquireResult(
                success=True,
                key_used="error_fallback",
                borrow_type="error_fallback"
            )
    
    def release_concurrency(self, scenario: str, acquire_result: AcquireResult):
        """释放并发配额"""
        # 如果是降级情况，不需要释放
        if acquire_result.borrow_type in ["redis_unavailable", "error_fallback"]:
            return
        
        if not self._is_redis_available():
            print("Redis不可用，无法释放并发配额")
            return
        
        # 获取配置
        enable_rate_limit = self.config.get("enable_rate_limit", True)
        
        # 获取Redis键
        keys = self._get_redis_keys(scenario)
        
        try:
            result = self.redis_client.eval(
                self.lua_decrement,
                4,  # 4个keys
                *keys,
                acquire_result.key_used,
                acquire_result.borrow_type,
                1 if enable_rate_limit else 0
            )
            
            if result[0]:
                print(f"成功释放并发配额: {result[1]}")
            else:
                print(f"释放并发配额失败: {result[1] if len(result) > 1 else 'unknown'}")
                
        except Exception as e:
            print(f"释放并发配额异常: {e}")
    
    def get_scenario_status(self, scenario: str) -> Dict[str, Any]:
        """获取场景状态（用于监控）"""
        if not self._is_redis_available():
            return {"error": "Redis不可用"}
        
        config = self.config.get(scenario, {})
        scenario_min = config.get("min", 1)
        scenario_extra = config.get("extra", 0)
        overflow_to_scenario = config.get("overflow_to_scenario")
        
        overflow_target_min = 1
        if overflow_to_scenario:
            overflow_config = self.config.get(overflow_to_scenario, {})
            overflow_target_min = overflow_config.get("min", 1)
        
        keys = self._get_redis_keys(scenario)
        
        try:
            result = self.redis_client.eval(
                self.lua_get_status,
                4,  # 4个keys
                *keys,
                scenario_min,
                scenario_extra,
                overflow_target_min
            )
            
            return {
                "scenario": scenario,
                "scenario_self_used": result[0],
                "scenario_borrowed_used": result[1],
                "scenario_total_used": result[2],
                "scenario_self_available": result[3],
                "scenario_borrowed_available": result[4],
                "overflow_scenario": overflow_to_scenario,
                "overflow_self_used": result[5],
                "overflow_lent_used": result[6],
                "overflow_total_used": result[7],
                "overflow_available": result[8],
                "config": config
            }
            
        except Exception as e:
            return {"error": f"获取状态失败: {e}"}
    
    @contextmanager
    def concurrency_limit(self, scenario: str, raise_on_limit: bool = True):
        """并发限制上下文管理器"""
        acquire_result = self.acquire_concurrency(scenario)
        
        if not acquire_result.success and raise_on_limit:
            # 根据配置决定是否抛出429错误
            config = self.config.get(scenario, {})
            if config.get("raise_on_limit", True):
                from werkzeug.exceptions import TooManyRequests
                raise TooManyRequests("并发限制已达上限")
        
        try:
            yield acquire_result
        finally:
            if acquire_result.success:
                self.release_concurrency(scenario, acquire_result)


# 使用示例
def example_usage():
    """使用示例"""
    import redis
    
    # 初始化Redis客户端
    redis_client = redis.Redis(host='localhost', port=6379, db=0)
    
    # 初始化限流器
    rate_limiter = OptimizedRateLimiter(redis_client, 'rate_limit_config.json')
    
    # 示例配置文件内容 (rate_limit_config.json):
    """
    {
        "enable_rate_limit": true,
        "scenario_a": {
            "min": 5,
            "extra": 3,
            "overflow_to_scenario": "scenario_b",
            "raise_on_limit": true,
            "ttl": 300
        },
        "scenario_b": {
            "min": 10,
            "extra": 0,
            "raise_on_limit": false,
            "ttl": 300
        }
    }
    """
    
    # 方式1: 手动获取/释放
    result = rate_limiter.acquire_concurrency("scenario_a")
    if result.success:
        try:
            # 处理业务逻辑
            print(f"获取并发成功: {result.borrow_type}")
        finally:
            rate_limiter.release_concurrency("scenario_a", result)
    else:
        print(f"获取并发失败: {result.reason}")
    
    # 方式2: 使用上下文管理器（推荐）
    try:
        with rate_limiter.concurrency_limit("scenario_a", raise_on_limit=True) as result:
            if result.success:
                print(f"正在处理请求，使用配额类型: {result.borrow_type}")
                # 处理业务逻辑
            else:
                print("并发限制生效，但不抛出异常")
    except Exception as e:
        print(f"请求被限流: {e}")
    
    # 监控场景状态
    status = rate_limiter.get_scenario_status("scenario_a")
    print(f"场景状态: {status}")

if __name__ == "__main__":
    example_usage()
=======
from get_logger import logger
from config import (
    get_scenario_configs, get_redis_key_custom_prefix,
    get_default_redis_key_ttl_seconds, load_config_if_changed,
    is_degraded_mode_enabled, is_redis_cluster_enabled, get_redis_cluster_hash_tag  # 新增导入
)
from redis_setup import get_redis_conn, load_lua_scripts_to_redis, get_loaded_script_shas, RedisDegradedMode


class RateLimiter:
    """
    基于场景配置和Redis脚本的并发限流器
    支持Redis集群和降级模式
    """

    def __init__(self):
        self.degraded_mode_active = False

    async def _check_redis_health_and_decide_bypass(self, scenario_id: str) -> bool:
        """
        检查Redis健康状态，决定是否直接绕过限流
        返回True表示应该绕过限流，False表示继续限流检查
        """
        try:
            async with get_redis_conn() as redis_conn:  #
                if isinstance(redis_conn, RedisDegradedMode):  #
                    if is_degraded_mode_enabled():  #
                        logger.debug(f"Redis不可用，场景 '{scenario_id}' 使用降级模式")  #
                        return False  #
                    else:
                        logger.warning(f"Redis不可用且降级模式未启用，场景 '{scenario_id}' 绕过限流检查")  #
                        return True  #
                else:
                    await redis_conn.ping()  #
                    logger.debug(f"Redis连接正常，场景 '{scenario_id}' 执行正常限流检查")  #
                    return False  #
        except Exception as e:
            logger.error(f"Redis健康检查失败: {e}")  #
            if is_degraded_mode_enabled():  #
                logger.warning(f"Redis健康检查失败，场景 '{scenario_id}' 使用降级模式")  #
                return False  #
            else:
                logger.error(f"Redis健康检查失败且降级模式未启用，场景 '{scenario_id}' 绕过限流检查")  #
                return True  #

    async def _get_script_shas_and_redis_conn(self) -> Tuple[str, str, Any]:
        """获取脚本SHA和Redis连接，处理脚本加载"""
        current_script_sha_attempt, current_script_sha_release = await get_loaded_script_shas()  #

        async with get_redis_conn() as redis_conn:  #
            if isinstance(redis_conn, RedisDegradedMode):  #
                self.degraded_mode_active = True  #
                return "attempt_sha_degraded", "release_sha_degraded", redis_conn  #
            else:
                self.degraded_mode_active = False  #

            if not current_script_sha_attempt or not current_script_sha_release:  #
                logger.warning("Lua脚本未加载，尝试重新加载...")  #
                try:
                    new_attempt_sha, new_release_sha = await load_lua_scripts_to_redis(redis_conn)  #
                    if not new_attempt_sha or not new_release_sha:  #
                        raise Exception("Lua脚本SHA在重新加载后仍然缺失")  #
                    current_script_sha_attempt, current_script_sha_release = new_attempt_sha, new_release_sha  #
                    logger.info("成功重新加载Lua脚本")  #
                except Exception as e:
                    logger.error(f"重新加载Lua脚本失败: {e}")  #
                    if not self.degraded_mode_active:  #
                        raise HTTPException(  #
                            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,  #
                            detail="速率限制服务暂时不可用"  #
                        )
            if self.degraded_mode_active:  #
                return "attempt_sha_degraded", "release_sha_degraded", redis_conn  #

            return current_script_sha_attempt, current_script_sha_release, redis_conn  #

    async def acquire_concurrency(self, original_scenario_id: str) -> Dict[str, Any]:
        """
        尝试为给定的场景ID获取一个并发槽
        """
        should_bypass = await self._check_redis_health_and_decide_bypass(original_scenario_id)  #
        if should_bypass:  #
            return {  #
                "status": "redis_unavailable_bypassed",  #
                "original_scenario_id": original_scenario_id,  #
                "effective_scenario_id": original_scenario_id,  #
                "keys_to_release": [],  #
                "message": "Redis不可用，已绕过限流检查"  #
            }

        scenario_configs = get_scenario_configs()  #

        if original_scenario_id not in scenario_configs:  #
            logger.warning(f"无效的场景ID: '{original_scenario_id}'")  #
            raise HTTPException(  #
                status_code=status.HTTP_400_BAD_REQUEST,  #
                detail=f"场景ID '{original_scenario_id}' 无效或缺失"  #
            )

        if not scenario_configs[original_scenario_id].get("enable_rate_limit", True):  #
            return {  #
                "status": "rate_limit_disabled",  #
                "original_scenario_id": original_scenario_id,  #
                "effective_scenario_id": original_scenario_id,  #
                "keys_to_release": []  #
            }

        try:
            current_script_sha_attempt, _, _ = await self._get_script_shas_and_redis_conn()  #

            redis_prefix = get_redis_key_custom_prefix()  #
            default_ttl = get_default_redis_key_ttl_seconds()  #

            # --- 开始修改键名生成 ---
            hash_tag_segment = ""
            if is_redis_cluster_enabled():
                configured_tag = get_redis_cluster_hash_tag()
                if configured_tag and isinstance(configured_tag, str) and configured_tag.strip():
                    hash_tag_segment = f"{{{configured_tag.strip()}}}"
                else:
                    logger.warning(
                        "Redis集群已启用，但REDIS_CLUSTER_HASH_TAG无效或未配置。"
                        "Lua脚本可能因跨槽问题失败。"
                    )
            # --- 结束修改键名生成 ---

            config = scenario_configs[original_scenario_id]  #
            raise_on_limit_flag = config.get("raise_on_limit", True)  #

            # 应用哈希标签段到键名
            scenario_key = f"{redis_prefix}{hash_tag_segment}{original_scenario_id}"  #
            scenario_min_val = config["min"]  #
            scenario_extra_to_borrow = config.get("extra", 0) if config.get("overflow_to_scenario") else 0  #

            overflow_scenario_id_cfg = config.get("overflow_to_scenario")  #
            overflow_scenario_key_arg = ""  #
            overflow_target_min_val = 0  #

            if overflow_scenario_id_cfg and overflow_scenario_id_cfg in scenario_configs:  #
                # 应用哈希标签段到溢出键名
                overflow_scenario_key_arg = f"{redis_prefix}{hash_tag_segment}{overflow_scenario_id_cfg}"  #
                overflow_config = scenario_configs[overflow_scenario_id_cfg]  #
                overflow_target_min_val = overflow_config["min"]  #
            elif overflow_scenario_id_cfg:  #
                logger.warning(  #
                    f"场景 '{original_scenario_id}' 配置的溢出目标场景 '{overflow_scenario_id_cfg}' 未在 SCENARIO_CONFIGS 中找到或无效。将禁用借用。"
                    #
                )
                scenario_extra_to_borrow = 0  #

            keys_for_attempt = [scenario_key]  #
            if overflow_scenario_key_arg:  #
                keys_for_attempt.append(overflow_scenario_key_arg)  #

            args_for_attempt = [  #
                scenario_min_val,  #
                scenario_extra_to_borrow,  #
                overflow_target_min_val,  #
                default_ttl  #
            ]
            str_args_for_attempt = [str(arg) for arg in args_for_attempt]  #

            async with get_redis_conn() as redis_conn_for_eval:  #
                if isinstance(redis_conn_for_eval, RedisDegradedMode) and not self.degraded_mode_active:  #
                    self.degraded_mode_active = True  #
                    current_script_sha_attempt = "attempt_sha_degraded"  #

                if not current_script_sha_attempt and not self.degraded_mode_active:  #
                    logger.error("Lua脚本SHA缺失，无法执行速率限制脚本。")  #
                    raise HTTPException(  #
                        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,  #
                        detail="速率限制服务配置错误"  #
                    )

                result = await redis_conn_for_eval.evalsha(  #
                    current_script_sha_attempt,  #
                    len(keys_for_attempt),  #
                    *keys_for_attempt,  #
                    *str_args_for_attempt  #
                )

            if not isinstance(result, list) or not result:  #
                logger.error(f"Lua脚本返回了意外的结果格式: {result}")  #
                raise HTTPException(  #
                    status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,  #
                    detail="速率限制脚本返回结果无效"  #
                )

            success_code = int(result[0])  #
            primary_key_from_script_result = result[1] if len(result) > 1 else ""  #
            overflow_key_from_script_result = result[2] if len(result) > 2 else ""  #

            acquired_keys_to_release = []  #
            effective_scenario_id = original_scenario_id  #

            log_context = "[降级模式] " if self.degraded_mode_active else ""  #
            logger.info(f"{log_context}速率限制评估：场景 '{original_scenario_id}'")  #

            if success_code == 0:  #
                log_msg = f"  状态：场景 '{original_scenario_id}' 速率限制已超出"  #
                logger.info(log_msg)  #

                if raise_on_limit_flag:  #
                    raise HTTPException(  #
                        status_code=status.HTTP_429_TOO_MANY_REQUESTS,  #
                        detail=f"场景 {original_scenario_id} 的速率限制已超出"  #
                    )
                else:
                    return {  #
                        "status": "limit_reached_not_raised",  #
                        "original_scenario_id": original_scenario_id,  #
                        "effective_scenario_id": original_scenario_id,  #
                        "keys_to_release": [],  #
                        "detail": f"场景 {original_scenario_id} 的速率限制已超出，但按配置继续执行"  #
                    }

            if success_code == 1:  #
                logger.info(f"  状态：场景 '{original_scenario_id}' 使用自身容量成功获取配额")  #
                if primary_key_from_script_result:  #
                    acquired_keys_to_release.append(primary_key_from_script_result)  #

            elif success_code == 2:  #
                overflow_scenario_name = overflow_key_from_script_result.replace(f"{redis_prefix}{hash_tag_segment}",
                                                                                 "")  # 移除前缀和标签得到纯场景名
                logger.info(
                    f"  状态：场景 '{original_scenario_id}' 通过溢出到 '{overflow_scenario_name}' 成功获取配额")  #

                if primary_key_from_script_result:  #
                    acquired_keys_to_release.append(primary_key_from_script_result)  #
                if overflow_key_from_script_result:  #
                    acquired_keys_to_release.append(overflow_key_from_script_result)  #

                if overflow_scenario_name in scenario_configs:  #
                    effective_scenario_id = overflow_scenario_name  #
                else:  #
                    logger.warning(
                        f"溢出成功，但溢出场景名 '{overflow_scenario_name}' 在配置中未找到。有效场景ID将回退到原始ID。")  #

            return {  #
                "status": "acquired",  #
                "original_scenario_id": original_scenario_id,  #
                "effective_scenario_id": effective_scenario_id,  #
                "keys_to_release": acquired_keys_to_release  #
            }

        except redis_exceptions.NoScriptError:  #
            logger.error("NoScriptError: Lua脚本可能已从Redis中刷新。尝试重新加载...")  #
            if is_degraded_mode_enabled():  #
                logger.warning(
                    f"脚本加载失败 (NoScriptError)，场景 '{original_scenario_id}' 使用降级模式绕过限流检查")  #
                self.degraded_mode_active = True  #
                return {  #
                    "status": "script_error_bypassed",  #
                    "original_scenario_id": original_scenario_id,  #
                    "effective_scenario_id": original_scenario_id,  #
                    "keys_to_release": [],  #
                    "message": "Lua脚本不可用，已绕过限流检查"  #
                }

            raise HTTPException(  #
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,  #
                detail="速率限制服务暂时不可用，请重试 (脚本未加载)"  #
            )

        except HTTPException:  #
            raise  #

        except redis_exceptions.ConnectionError as e:  #
            logger.error(f"Redis连接错误: {e}")  #
            if is_degraded_mode_enabled():  #
                logger.warning(f"Redis连接失败，场景 '{original_scenario_id}' 使用降级模式绕过限流检查")  #
                self.degraded_mode_active = True  #
                return {  #
                    "status": "connection_error_bypassed",  #
                    "original_scenario_id": original_scenario_id,  #
                    "effective_scenario_id": original_scenario_id,  #
                    "keys_to_release": [],  #
                    "message": "Redis连接失败，已绕过限流检查"  #
                }
            raise HTTPException(  #
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,  #
                detail="速率限制服务暂时不可用 (Redis连接问题)"  #
            )

        except Exception as e:  #
            logger.error(f"速率限制获取期间发生未知错误: {type(e).__name__} - {e}", exc_info=True)  #
            if is_degraded_mode_enabled():  #
                logger.warning(f"限流检查期间发生未知错误，场景 '{original_scenario_id}' 使用降级模式绕过限流检查")  #
                self.degraded_mode_active = True  #
                return {  #
                    "status": "unknown_error_bypassed",  #
                    "original_scenario_id": original_scenario_id,  #
                    "effective_scenario_id": original_scenario_id,  #
                    "keys_to_release": [],  #
                    "message": "限流检查期间发生未知错误，已绕过限流检查"  #
                }
            raise HTTPException(  #
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,  #
                detail="速率限制期间发生内部服务器错误"  #
            )

    async def release_concurrency(self, keys_acquired: List[str]):
        """
        释放并发槽
        """
        if not keys_acquired:  #
            logger.info("没有需要释放的键")  #
            return  #

        try:
            async with get_redis_conn() as redis_conn_for_release:  #
                if isinstance(redis_conn_for_release, RedisDegradedMode):  #
                    logger.debug(f"[降级模式] 尝试释放键: {keys_acquired}")  #
                    self.degraded_mode_active = True  #
                else:
                    logger.debug(f"使用正常Redis连接尝试释放键: {keys_acquired}")  #
                    self.degraded_mode_active = False  #
        except Exception as e:  #
            logger.error(f"获取Redis连接以释放键失败，跳过释放: {e}")  #
            if is_degraded_mode_enabled():  #
                logger.warning(f"由于Redis连接获取失败，在降级模式下跳过释放键: {keys_acquired}")  #
                self.degraded_mode_active = True  #
            return  #

        try:
            _, current_script_sha_release, _ = await self._get_script_shas_and_redis_conn()  #

            scenario_configs = get_scenario_configs()  #
            redis_prefix = get_redis_key_custom_prefix()  #
            default_ttl = get_default_redis_key_ttl_seconds()  #

            if not current_script_sha_release and not self.degraded_mode_active:  #
                logger.error(f"Lua释放脚本SHA不可用，无法释放键: {keys_acquired}")  #
                return  #

            key1_to_release = keys_acquired[0] if keys_acquired else ""  #
            key2_to_release = keys_acquired[1] if len(keys_acquired) > 1 else ""  #

            if not key1_to_release:  #
                logger.warning("尝试释放但没有提供主键。")  #
                return  #

            keys_for_release_script = [key1_to_release]  #
            if key2_to_release:  #
                keys_for_release_script.append(key2_to_release)  #

            args_for_release_script = [str(default_ttl)]  #

            async with get_redis_conn() as conn_for_release_eval:  #
                if isinstance(conn_for_release_eval, RedisDegradedMode) and not self.degraded_mode_active:  #
                    self.degraded_mode_active = True  #
                    current_script_sha_release = "release_sha_degraded"  #

                if not current_script_sha_release and not self.degraded_mode_active:  #
                    logger.error(f"Lua释放脚本SHA仍然不可用，无法释放键: {keys_acquired}")  #
                    return  #

                results = await conn_for_release_eval.evalsha(  #
                    current_script_sha_release,  #
                    len(keys_for_release_script),  #
                    *keys_for_release_script,  #
                    *args_for_release_script  #
                )

            if isinstance(results, list):  #
                # --- 修改释放日志中的场景ID提取 ---
                hash_tag_segment_for_log_strip = ""
                if is_redis_cluster_enabled():
                    configured_tag_for_log = get_redis_cluster_hash_tag()
                    if configured_tag_for_log and isinstance(configured_tag_for_log,
                                                             str) and configured_tag_for_log.strip():
                        hash_tag_segment_for_log_strip = f"{{{configured_tag_for_log.strip()}}}"

                for i, key_name in enumerate(keys_for_release_script):  #
                    if key_name and i < len(results):  #
                        current_concurrency = results[i]  #
                        if isinstance(current_concurrency, (int, str)):  #
                            try:
                                current_concurrency_int = int(current_concurrency)  #
                                # 移除前缀和哈希标签段以获取纯场景ID
                                scenario_id_released = key_name.replace(redis_prefix, "").replace(
                                    hash_tag_segment_for_log_strip, "")

                                if scenario_id_released in scenario_configs:  #
                                    # config_min = scenario_configs[scenario_id_released]["min"] #
                                    logger.info(  #
                                        f"已释放并发: 场景 '{scenario_id_released}', "  #
                                        f"当前Redis计数: {current_concurrency_int}"  #
                                    )
                                else:
                                    logger.info(  #
                                        f"已释放并发: 键 '{key_name}', "  #
                                        f"当前Redis计数: {current_concurrency_int} (场景配置未找到)"  #
                                    )
                            except (ValueError, TypeError):  #
                                logger.warning(  #
                                    f"无法解析键 '{key_name}' 的释放后计数值: '{current_concurrency}'"  #
                                )
                        else:
                            logger.warning(  #
                                f"键 '{key_name}' 的释放后计数值类型意外: {type(current_concurrency)}"  #
                            )
            else:
                logger.warning(f"释放脚本返回结果类型意外: {type(results)}, 结果: {results}")  #


        except redis_exceptions.NoScriptError:  #
            logger.error(f"释放并发失败 (NoScriptError): Lua脚本可能已从Redis中刷新: {keys_acquired}")  #
            if self.degraded_mode_active:  #
                logger.warning(f"降级模式下释放并发失败 (NoScriptError): {keys_acquired}")  #

        except Exception as e:  #
            logger.error(f"释放并发失败: {type(e).__name__} - {e}", exc_info=True)  #
            if self.degraded_mode_active:  #
                logger.warning(f"降级模式下释放并发时发生错误: {keys_acquired}, 错误: {e}")  #
>>>>>>> b87746964db16e7245f902c87c05131f4ff823df
