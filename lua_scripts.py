# lua_scripts.py

# --- Lua脚本 ---

LUA_SCRIPT_ATTEMPT_INCREMENT: str = """
-- KEYS[1]: scenario_key (例如: llm_gateway_limit_S1)
-- KEYS[2]: overflow_scenario_key (例如: llm_gateway_limit_S2, 如果KEYS[1]没有溢出则为"")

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
    end
else
    new_val1 = 0 -- 键不存在，有效计数为0
end

local new_val2 = -1 -- 如果key2未处理或不存在以进行DECR，则为默认值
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
            new_val2 = current_val2 -- 已经是0或更小
        end
    else
        new_val2 = 0 -- 键不存在，有效计数为0
    end
end
return {new_val1, new_val2} -- 返回两个键的最新计数值
"""
"""释放并发计数的Lua脚本"""