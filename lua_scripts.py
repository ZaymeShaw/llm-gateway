# llm-gateway/lua_scripts.py

LUA_SCRIPT_ATTEMPT_INCREMENT: str = """
-- KEYS[1]: main_scenario_key (例如: llm_gateway_limit_S1)
-- KEYS[2]: borrower_usage_key (例如: llm_gateway_limit_S1_borrowed_from_S2)
-- KEYS[3]: overflow_target_self_key (例如: llm_gateway_limit_S2_self)
-- KEYS[4]: overflow_target_borrowed_key (例如: llm_gateway_limit_S2_borrowed)

-- ARGV[1]: main_scenario_min (主场景的min值)
-- ARGV[2]: borrower_extra_allowance (借用方允许借用的extra值)
-- ARGV[3]: overflow_target_min (被借用场景的min值)
-- ARGV[4]: ttl_seconds (键的生存时间)
-- ARGV[5]: main_scenario_total_capacity (主场景总容量 = min + extra)

local main_key = KEYS[1]
local borrower_usage_key = KEYS[2]
local overflow_target_self_key = KEYS[3]
local overflow_target_borrowed_key = KEYS[4]

if main_key == "" then return {0, "", ""} end

local main_min = tonumber(ARGV[1])
local borrower_extra = tonumber(ARGV[2])
local overflow_target_min = tonumber(ARGV[3])
local ttl = tonumber(ARGV[4])
local main_total_capacity = tonumber(ARGV[5])  -- 新增：主场景总容量

-- 步骤 1: 检查主场景的总使用量（包括自身使用和借用使用）
local main_val = tonumber(redis.call('GET', main_key) or 0)
local borrower_usage_val = tonumber(redis.call('GET', borrower_usage_key) or 0)
local main_total_usage = main_val + borrower_usage_val

-- 步骤 2: 首先检查主场景总容量是否已满
if main_total_usage >= main_total_capacity then
    -- 主场景总容量已满，无法获取更多并发
    return {0, "", ""}
end

-- 步骤 3: 原子性min分配 - 先增加再检查，确保真正的原子性
-- 计算理想的min使用量：基于当前总使用量按比例分配
local ideal_min_usage = 0
if main_total_capacity > 0 then
    -- 计算min应该承担的比例
    local min_ratio = main_min / main_total_capacity
    -- 基于当前总使用量计算理想的min使用量
    ideal_min_usage = math.min(main_min, math.ceil((main_total_usage + 1) * min_ratio))
end

-- 原子性操作：先尝试增加min使用量
local new_main_val = redis.call('INCR', main_key)

-- 检查增加后是否符合比例分配条件和min限制
if new_main_val <= ideal_min_usage and new_main_val <= main_min then
    -- 符合条件，成功分配到min
    if ttl > 0 then redis.call('EXPIRE', main_key, ttl) end
    return {1, main_key, ""}
else
    -- 不符合条件，立即回滚
    redis.call('DECR', main_key)
    -- 继续尝试extra分配
end

-- 步骤 4: min分配失败，检查是否可以借用extra
if borrower_usage_key == "" or overflow_target_self_key == "" or overflow_target_borrowed_key == "" then
    -- 没有配置溢出场景，无法继续
    return {0, "", ""}
end

-- 步骤 5: 原子性extra分配
-- 先尝试增加borrower_usage_key
local new_borrower_usage_val = redis.call('INCR', borrower_usage_key)

-- 检查是否超过extra限制
if new_borrower_usage_val <= borrower_extra then
    -- extra额度足够，尝试增加目标场景的borrowed计数
    local new_overflow_target_borrowed_val = redis.call('INCR', overflow_target_borrowed_key)
    local overflow_target_self_val = tonumber(redis.call('GET', overflow_target_self_key) or 0)
    local new_overflow_total = overflow_target_self_val + new_overflow_target_borrowed_val
    
    -- 检查目标场景是否还有容量
    if new_overflow_total <= overflow_target_min then
        -- 成功分配到extra
        if ttl > 0 then 
            redis.call('EXPIRE', borrower_usage_key, ttl)
            redis.call('EXPIRE', overflow_target_borrowed_key, ttl)
        end
        return {2, borrower_usage_key, overflow_target_borrowed_key}
    else
        -- 目标场景容量不足，回滚两个操作
        redis.call('DECR', overflow_target_borrowed_key)
        redis.call('DECR', borrower_usage_key)
        return {0, "", ""}
    end
else
    -- extra额度不足，回滚borrower_usage_key
    redis.call('DECR', borrower_usage_key)
    return {0, "", ""}
end

"""

LUA_SCRIPT_RELEASE_CONCURRENCY: str = """
-- KEYS[1]: primary_scenario_key_to_decrement (需要减少计数的主场景键)
-- KEYS[2]: secondary_scenario_key_to_decrement (可选的次场景键)
-- ARGV[1]: ttl_seconds (用于在计数大于0时刷新TTL)

local key1 = KEYS[1]
local key2 = nil
if #KEYS > 1 and KEYS[2] ~= "" then
    key2 = KEYS[2]
end
local ttl = tonumber(ARGV[1])

local function decrement_key(key)
    if not key or key == "" then
        return -1
    end

    local val_exists = redis.call('EXISTS', key)
    if val_exists == 1 then
        local current_val = tonumber(redis.call('GET', key) or 0)
        if current_val > 0 then
            local new_val = redis.call('DECR', key)
            if new_val == 0 then
                redis.call('DEL', key)
            elseif ttl > 0 then
                redis.call('EXPIRE', key, ttl)
            end
            return new_val
        else
            return current_val
        end
    else
        return 0
    end
end

local new_val1 = decrement_key(key1)
local new_val2 = decrement_key(key2)

return {new_val1, new_val2}
"""

# 新增：处理目标场景自身请求的脚本
LUA_SCRIPT_ATTEMPT_TARGET_SCENARIO: str = """
-- KEYS[1]: target_scenario_self_key 
-- KEYS[2]: target_scenario_borrowed_key 

-- ARGV[1]: target_scenario_min 
-- ARGV[2]: ttl_seconds 

local target_self_key = KEYS[1]
local target_borrowed_key = KEYS[2]

local target_min = tonumber(ARGV[1])
local ttl = tonumber(ARGV[2])

-- 原子操作：先增加自身使用计数
local new_target_self_val = redis.call('INCR', target_self_key)
local target_borrowed_val = tonumber(redis.call('GET', target_borrowed_key) or 0)
local new_total = new_target_self_val + target_borrowed_val

-- 检查是否超过限制
if new_total > target_min then
  -- 回滚操作
  redis.call('DECR', target_self_key)
  return {0, ""}
end

-- 成功获取
if ttl > 0 then redis.call('EXPIRE', target_self_key, ttl) end
return {1, target_self_key}

"""
