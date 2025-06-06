# llm-gateway/lua_scripts.py

# --- Lua脚本 ---

LUA_SCRIPT_ATTEMPT_INCREMENT: str = """
-- KEYS[1]: main_scenario_key (例如: llm_gateway_limit_S1)
-- KEYS[2]: borrower_usage_key (例如: llm_gateway_limit_S1_borrowed_from_S2)
-- KEYS[3]: overflow_target_key (例如: llm_gateway_limit_S2)

-- ARGV[1]: main_scenario_min (主场景的min值)
-- ARGV[2]: borrower_extra_allowance (借用方允许借用的extra值)
-- ARGV[3]: overflow_target_min (被借用场景的min值)
-- ARGV[4]: ttl_seconds (键的生存时间)

local main_key = KEYS[1]
local borrower_usage_key = KEYS[2]
local overflow_target_key = KEYS[3]

-- 如果主键为空，则无法处理
if main_key == "" then return {0, "", ""} end

local main_min = tonumber(ARGV[1])
local ttl = tonumber(ARGV[4])

-- 步骤 1: 尝试使用主场景自身的容量 (min)
local main_val = tonumber(redis.call('GET', main_key) or 0)
if main_val < main_min then
  redis.call('INCR', main_key)
  if ttl > 0 then redis.call('EXPIRE', main_key, ttl) end
  -- 返回码 1: 使用主场景容量成功。需要释放的键是 main_key。
  return {1, main_key, ""}
end

-- 步骤 2: 主场景容量已满，检查是否配置了溢出。
-- 如果 borrower_usage_key 或 overflow_target_key 为空，表示未配置溢出。
if borrower_usage_key == "" or overflow_target_key == "" then
    return {0, "", ""}
end

local borrower_extra = tonumber(ARGV[2])
local overflow_target_min = tonumber(ARGV[3])

-- 步骤 3: 检查借用方是否已用尽其 'extra' 配额。
local borrower_usage_val = tonumber(redis.call('GET', borrower_usage_key) or 0)
if borrower_usage_val >= borrower_extra then
  -- 返回码 0: 失败, 借用方已无更多可用配额。
  return {0, "", ""}
end

-- 步骤 4: 检查溢出目标场景是否有可用容量。
local overflow_target_val = tonumber(redis.call('GET', overflow_target_key) or 0)
if overflow_target_val >= overflow_target_min then
  -- 返回码 0: 失败, 溢出目标场景已满。
  return {0, "", ""}
end

-- 步骤 5: 成功! 通过溢出获取并发。
-- 增加借用方的 "已借用" 计数。
redis.call('INCR', borrower_usage_key)
if ttl > 0 then redis.call('EXPIRE', borrower_usage_key, ttl) end

-- 增加溢出目标场景的 "被使用" 计数。
redis.call('INCR', overflow_target_key)
if ttl > 0 then redis.call('EXPIRE', overflow_target_key, ttl) end

-- 返回码 2: 通过溢出成功。需要释放的键是 borrower_usage_key 和 overflow_target_key。
return {2, borrower_usage_key, overflow_target_key}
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