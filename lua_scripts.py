# lua_scripts.py

# --- Lua脚本 ---

LUA_SCRIPT_ATTEMPT_INCREMENT: str = """
-- ================================================================
-- 限流和分流 Lua脚本 - 优化版本
-- ================================================================

<<<<<<< HEAD
-- 获取并发增量脚本
-- KEYS[1]: scenario_key - 主场景自用计数
-- KEYS[2]: scenario_borrowed_key - 主场景借用计数  
-- KEYS[3]: overflow_key - 目标场景自用计数
-- KEYS[4]: overflow_lent_key - 目标场景被借用计数
-- ARGV[1]: scenario_min - 主场景最小并发数
-- ARGV[2]: scenario_extra_to_borrow - 主场景可借用的额外并发数
-- ARGV[3]: overflow_target_min - 目标场景最小并发数
-- ARGV[4]: ttl - 过期时间（秒）
-- ARGV[5]: enable_rate_limit - 是否启用限流 (1=启用, 0=禁用)

local LUA_SCRIPT_ATTEMPT_INCREMENT = [[
    local scenario_key = KEYS[1]
    local scenario_borrowed_key = KEYS[2]
    local overflow_key = KEYS[3]
    local overflow_lent_key = KEYS[4]
    
    local scenario_min = tonumber(ARGV[1])
    local scenario_extra_to_borrow = tonumber(ARGV[2])
    local overflow_target_min = tonumber(ARGV[3])
    local ttl = tonumber(ARGV[4])
    local enable_rate_limit = tonumber(ARGV[5])
    
    -- 如果禁用限流，直接返回成功
    if enable_rate_limit == 0 then
        return {1, "rate_limit_disabled", ""}
=======
-- ARGV[1]: scenario_min (KEYS[1]的最小值)
-- ARGV[2]: scenario_extra_to_borrow (KEYS[1]的额外值，它可以从KEYS[2]借用多少)
-- ARGV[3]: overflow_target_min (KEYS[2]的最小值，即KEYS[2]的容量上限，用于判断是否能被借用)
-- ARGV[4]: ttl_seconds (键的生存时间)

local scenario_key = KEYS[1]
local overflow_key_arg = ""
if #KEYS > 1 then
    overflow_key_arg = KEYS[2]
end

local current_scenario_val = tonumber(redis.call('GET', scenario_key) or 0)
local scenario_min = tonumber(ARGV[1])
local scenario_extra_to_borrow = tonumber(ARGV[2])
local ttl = tonumber(ARGV[4]) -- 注意 ARGV 索引变化

-- 1. 尝试使用主场景自身的min配额
if current_scenario_val < scenario_min then
  redis.call('INCR', scenario_key)
  if ttl > 0 then redis.call('EXPIRE', scenario_key, ttl) end
  return {1, scenario_key, ""} -- 1表示成功，使用主场景配额
end

-- 2. 如果无法使用主场景min配额，则尝试借用（如果配置了溢出且extra > 0）
--    检查是否配置了溢出目标，以及主场景是否允许借用 (extra > 0)
if overflow_key_arg == "" or scenario_extra_to_borrow == 0 then
  return {0, "", ""} -- 0表示失败 (无法分配，未配置溢出或extra为0)
end

-- 检查主场景已借用的数量是否已达到其extra上限
-- current_scenario_val 此时必然 >= scenario_min
local borrowed_by_scenario = current_scenario_val - scenario_min
if borrowed_by_scenario >= scenario_extra_to_borrow then
  return {0, "", ""} -- 0表示失败 (主场景已借满其extra配额)
end

-- 3. 检查溢出目标场景是否有容量可供借用
local current_overflow_val = tonumber(redis.call('GET', overflow_key_arg) or 0)
local overflow_target_min = tonumber(ARGV[3]) -- 这是溢出目标场景的容量上限

if current_overflow_val < overflow_target_min then
  -- 溢出目标场景有容量，可以借用
  redis.call('INCR', scenario_key)       -- 增加主场景计数 (因为它成功获取了配额)
  if ttl > 0 then redis.call('EXPIRE', scenario_key, ttl) end
  redis.call('INCR', overflow_key_arg)   -- 增加溢出场景计数 (因为它被借用了)
  if ttl > 0 then redis.call('EXPIRE', overflow_key_arg, ttl) end
  return {2, scenario_key, overflow_key_arg} -- 2表示通过溢出成功
else
  -- 溢出目标场景也满了 (或者达到了它的min限制)，无法借用
  return {0, "", ""} -- 0表示失败
end
"""
"""尝试增加并发计数的Lua脚本"""

LUA_SCRIPT_RELEASE_CONCURRENCY: str = """
-- KEYS[1]: primary_scenario_key_to_decrement (需要减少计数的主场景键)
-- KEYS[2]: secondary_scenario_key_to_decrement (需要减少计数的次场景键，如果没有则为"")
-- ARGV[1]: ttl_seconds (用于在计数大于0时刷新TTL)

local key1 = KEYS[1]
local key2 = ""
if #KEYS > 1 then
    key2 = KEYS[2]
end
local ttl = tonumber(ARGV[1])

local new_val1 = -1 -- 如果key1未处理或不存在以进行DECR，则为默认值
local val1_exists = redis.call('EXISTS', key1)
if val1_exists == 1 then
    local current_val1 = tonumber(redis.call('GET', key1) or 0)
    if current_val1 > 0 then
        new_val1 = redis.call('DECR', key1)
        if new_val1 == 0 then
            redis.call('DEL', key1) -- 如果计数为0，则删除键
        elseif ttl > 0 then
            redis.call('EXPIRE', key1, ttl) -- 如果计数 > 0，刷新TTL
        end
    else
        new_val1 = current_val1 -- 已经是0或更小 (虽然不应该小于0)
>>>>>>> b87746964db16e7245f902c87c05131f4ff823df
    end
    
    -- 获取当前计数
    local current_scenario_self = tonumber(redis.call('GET', scenario_key) or 0)
    local current_scenario_borrowed = tonumber(redis.call('GET', scenario_borrowed_key) or 0)
    local current_overflow_self = tonumber(redis.call('GET', overflow_key) or 0)
    local current_overflow_lent = tonumber(redis.call('GET', overflow_lent_key) or 0)
    
    -- 1. 优先使用主场景自身的min配额
    if current_scenario_self < scenario_min then
        redis.call('INCR', scenario_key)
        if ttl > 0 then 
            redis.call('EXPIRE', scenario_key, ttl) 
        end
        return {1, scenario_key, "self"}
    end
    
    -- 2. 主场景min配额已满，检查是否可以借用extra配额
    if scenario_extra_to_borrow <= 0 then
        -- 没有配置extra或overflow_to_scenario，无法借用
        return {0, "", "no_extra_quota"}
    end
    
    -- 3. 检查主场景是否还有借用配额
    if current_scenario_borrowed >= scenario_extra_to_borrow then
        -- 主场景已借满其extra配额
        return {0, "", "borrowed_quota_exhausted"}
    end
    
    -- 4. 检查目标场景是否还有空余容量可供借用
    -- 目标场景的可借用容量 = min - (自用 + 已借出)
    local overflow_available = overflow_target_min - current_overflow_self - current_overflow_lent
    if overflow_available <= 0 then
        -- 目标场景没有可借用的容量
        return {0, "", "overflow_quota_exhausted"}
    end
    
    -- 5. 执行借用操作
    -- 增加主场景借用计数
    redis.call('INCR', scenario_borrowed_key)
    -- 增加目标场景被借出计数
    redis.call('INCR', overflow_lent_key)
    
    -- 设置TTL
    if ttl > 0 then
        redis.call('EXPIRE', scenario_borrowed_key, ttl)
        redis.call('EXPIRE', overflow_lent_key, ttl)
    end
    
    return {1, scenario_borrowed_key, "borrowed"}
]]

-- 释放并发脚本
-- KEYS[1]: scenario_key - 主场景自用计数
-- KEYS[2]: scenario_borrowed_key - 主场景借用计数
-- KEYS[3]: overflow_key - 目标场景自用计数  
-- KEYS[4]: overflow_lent_key - 目标场景被借用计数
-- ARGV[1]: key_to_decrement - 需要减少的键名
-- ARGV[2]: borrow_type - 借用类型 ("self", "borrowed", "rate_limit_disabled")
-- ARGV[3]: enable_rate_limit - 是否启用限流 (1=启用, 0=禁用)

local LUA_SCRIPT_DECREMENT = [[
    local scenario_key = KEYS[1]
    local scenario_borrowed_key = KEYS[2]
    local overflow_key = KEYS[3]
    local overflow_lent_key = KEYS[4]
    
    local key_to_decrement = ARGV[1]
    local borrow_type = ARGV[2]
    local enable_rate_limit = tonumber(ARGV[3])
    
    -- 如果禁用限流，不需要做任何操作
    if enable_rate_limit == 0 or borrow_type == "rate_limit_disabled" then
        return {1, "rate_limit_disabled"}
    end
    
    if borrow_type == "self" then
        -- 释放主场景自用配额
        local current_val = tonumber(redis.call('GET', scenario_key) or 0)
        if current_val > 0 then
            redis.call('DECR', scenario_key)
        end
        return {1, "self_released"}
        
    elseif borrow_type == "borrowed" then
        -- 释放借用配额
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
]]

-- 获取场景状态脚本（用于监控和调试）
-- KEYS[1]: scenario_key - 主场景自用计数
-- KEYS[2]: scenario_borrowed_key - 主场景借用计数
-- KEYS[3]: overflow_key - 目标场景自用计数
-- KEYS[4]: overflow_lent_key - 目标场景被借用计数
-- ARGV[1]: scenario_min - 主场景最小并发数
-- ARGV[2]: scenario_extra - 主场景额外并发数
-- ARGV[3]: overflow_target_min - 目标场景最小并发数

local LUA_SCRIPT_GET_STATUS = [[
    local scenario_key = KEYS[1]
    local scenario_borrowed_key = KEYS[2]
    local overflow_key = KEYS[3]
    local overflow_lent_key = KEYS[4]
    
    local scenario_min = tonumber(ARGV[1])
    local scenario_extra = tonumber(ARGV[2])
    local overflow_target_min = tonumber(ARGV[3])
    
    -- 获取所有计数
    local scenario_self = tonumber(redis.call('GET', scenario_key) or 0)
    local scenario_borrowed = tonumber(redis.call('GET', scenario_borrowed_key) or 0)
    local overflow_self = tonumber(redis.call('GET', overflow_key) or 0)
    local overflow_lent = tonumber(redis.call('GET', overflow_lent_key) or 0)
    
    -- 计算状态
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
]]

-- 批量清理过期键脚本（可选，用于清理）
-- KEYS[1]: pattern - 键名模式，如 "rate_limit:*"

local LUA_SCRIPT_CLEANUP = [[
    local pattern = KEYS[1]
    local keys = redis.call('KEYS', pattern)
    local deleted = 0
    
    for i = 1, #keys do
        local ttl = redis.call('TTL', keys[i])
        -- 删除已过期的键（TTL = -1 表示没有设置过期时间但值存在，TTL = -2 表示键不存在）
        if ttl == -2 or (ttl ~= -1 and ttl <= 0) then
            redis.call('DEL', keys[i])
            deleted = deleted + 1
        end
    end
    
    return deleted
]]

"""