SLIDING_RPM_LUA = """
local key = KEYS[1]
local now_ms = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local member = ARGV[4]

redis.call('ZREMRANGEBYSCORE', key, '-inf', now_ms - window_ms)
local count = redis.call('ZCARD', key)

if count >= limit then
    local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
    local retry_ms = window_ms
    if oldest[2] then
        retry_ms = math.max(1, (tonumber(oldest[2]) + window_ms) - now_ms)
    end
    return {0, count, retry_ms}
end

redis.call('ZADD', key, now_ms, member)
redis.call('PEXPIRE', key, window_ms + 5000)
return {1, count + 1, 0}
"""

RESERVE_BUDGET_LUA = """
local state_key = KEYS[1]
local leases_key = KEYS[2]
local exp_key = KEYS[3]

local request_id = ARGV[1]
local reserve_micros = tonumber(ARGV[2])
local cap_micros = tonumber(ARGV[3])
local initial_spent_micros = tonumber(ARGV[4])
local expires_at_ms = tonumber(ARGV[5])
local virtual_key_id = ARGV[6]

if redis.call('HEXISTS', state_key, 'spent_micros') == 0 then
    redis.call('HSET', state_key, 'spent_micros', initial_spent_micros, 'reserved_micros', 0)
end

local spent = tonumber(redis.call('HGET', state_key, 'spent_micros') or '0')
local reserved = tonumber(redis.call('HGET', state_key, 'reserved_micros') or '0')

local existing = redis.call('HGET', leases_key, request_id)
if existing then
    return {1, spent, reserved, tonumber(existing)}
end

if spent + reserved + reserve_micros > cap_micros then
    return {0, spent, reserved, 0}
end

local new_reserved = redis.call('HINCRBY', state_key, 'reserved_micros', reserve_micros)
redis.call('HSET', leases_key, request_id, reserve_micros)
redis.call('ZADD', exp_key, expires_at_ms, virtual_key_id .. '|' .. request_id)
return {1, spent, new_reserved, reserve_micros}
"""

RECONCILE_BUDGET_LUA = """
local state_key = KEYS[1]
local leases_key = KEYS[2]
local exp_key = KEYS[3]

local request_id = ARGV[1]
local actual_micros = tonumber(ARGV[2])
local virtual_key_id = ARGV[3]

local reserved_str = redis.call('HGET', leases_key, request_id)
if not reserved_str then
    local spent = tonumber(redis.call('HGET', state_key, 'spent_micros') or '0')
    local reserved = tonumber(redis.call('HGET', state_key, 'reserved_micros') or '0')
    return {0, spent, reserved, 0}
end

local leased = tonumber(reserved_str)
redis.call('HDEL', leases_key, request_id)
redis.call('ZREM', exp_key, virtual_key_id .. '|' .. request_id)

local cur_reserved = tonumber(redis.call('HGET', state_key, 'reserved_micros') or '0')
local next_reserved = cur_reserved - leased
if next_reserved < 0 then
    next_reserved = 0
end
redis.call('HSET', state_key, 'reserved_micros', next_reserved)

local next_spent = redis.call('HINCRBY', state_key, 'spent_micros', actual_micros)
return {1, next_spent, next_reserved, leased}
"""
