# lua_scripts.py

# --- Lua脚本 ---
# --- Lua Scripts ---

LUA_SCRIPT_ATTEMPT_INCREMENT: str = """
-- KEYS[1]: scenario_key (例如: llm_gateway_limit_S1)
-- KEYS[2]: overflow_scenario_key (例如: llm_gateway_limit_S2, 如果KEYS[1]没有溢出则为"")

-- ARGV[1]: scenario_min (KEYS[1]的最小值)
-- ARGV[2]: scenario_extra_to_borrow (KEYS[1]的额外值，它可以借用多少)
-- ARGV[3]: overflow_target_min (KEYS[2]的最小值，被借用的场景)
-- ARGV[4]: overflow_target_extra (KEYS[2]的额外值)
-- ARGV[5]: is_overflow_target_extra_effective (字符串 'true' 或 'false', 针对KEYS[2]的额外值是否生效)
-- ARGV[6]: ttl_seconds (键的生存时间)

local scenario_key = KEYS[1]
local overflow_key_arg = ""
if #KEYS > 1 then
    overflow_key_arg = KEYS[2]
end

local current_scenario_val = tonumber(redis.call('GET', scenario_key) or 0)
local scenario_min = tonumber(ARGV[1])
local scenario_extra_to_borrow = tonumber(ARGV[2])
local ttl = tonumber(ARGV[6])

-- 如果当前场景值小于其最小值，则直接增加并返回成功 (代码1)
if current_scenario_val < scenario_min then
  redis.call('INCR', scenario_key)
  if ttl > 0 then redis.call('EXPIRE', scenario_key, ttl) end
  return {1, scenario_key, ""} -- 1表示成功，scenario_key表示主场景键，空字符串表示没有使用溢出键
end

-- 如果没有溢出目标，或者当前场景不能借用额外资源，则无法分配，返回失败 (代码0)
if overflow_key_arg == "" or scenario_extra_to_borrow == 0 then
  return {0, "", ""} -- 0表示失败
end

-- 计算当前场景已经借用的数量
local borrowed_by_scenario = current_scenario_val - scenario_min
-- 如果已借用的数量大于等于其能借用的最大额外数量，则无法分配，返回失败 (代码0)
if borrowed_by_scenario >= scenario_extra_to_borrow then
  return {0, "", ""}
end

-- 获取溢出目标场景的当前值
local current_overflow_val = tonumber(redis.call('GET', overflow_key_arg) or 0)
local overflow_target_min = tonumber(ARGV[3])
local overflow_target_extra = tonumber(ARGV[4])
local is_overflow_target_extra_eff = (ARGV[5] == 'true') -- 溢出目标的额外值是否对本次借用有效

-- 计算溢出目标场景的实际可用上限 (用于判断是否能被借用)
local overflow_target_limit = overflow_target_min
if is_overflow_target_extra_eff then
  overflow_target_limit = overflow_target_min + overflow_target_extra
end

-- 如果溢出目标场景的当前值小于其（为本次借用规则计算出的）上限
if current_overflow_val < overflow_target_limit then
  redis.call('INCR', scenario_key) -- 增加主场景计数
  if ttl > 0 then redis.call('EXPIRE', scenario_key, ttl) end
  redis.call('INCR', overflow_key_arg) -- 增加溢出场景计数 (因为它被借用了)
  if ttl > 0 then redis.call('EXPIRE', overflow_key_arg, ttl) end
  return {2, scenario_key, overflow_key_arg} -- 2表示通过溢出成功，scenario_key是主场景键，overflow_key_arg是溢出场景键
else
  -- 溢出目标场景也满了，返回失败 (代码0)
  return {0, "", ""}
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

local new_val1 = -1 -- Default if key1 is not processed or does not exist for DECR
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
        new_val1 = current_val1 -- Already 0 or less (though should not be less)
    end
else
    new_val1 = 0 -- Key does not exist, effectively count is 0
end

local new_val2 = -1 -- Default if key2 is not processed or does not exist for DECR
if key2 ~= "" then
    local val2_exists = redis.call('EXISTS', key2)
    if val2_exists == 1 then
        local current_val2 = tonumber(redis.call('GET', key2) or 0)
        if current_val2 > 0 then
            new_val2 = redis.call('DECR', key2)
            if new_val2 == 0 then
                redis.call('DEL', key2) -- 如果计数为0，则删除键
            elseif ttl > 0 then
                redis.call('EXPIRE', key2, ttl) -- 如果计数 > 0，刷新TTL
            end
        else
            new_val2 = current_val2 -- Already 0 or less
        end
    else
        new_val2 = 0 -- Key does not exist, effectively count is 0
    end
end
return {new_val1, new_val2} -- 返回两个键的最新计数值
"""
"""释放并发计数的Lua脚本"""