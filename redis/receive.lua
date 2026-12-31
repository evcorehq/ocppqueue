-- Takes the oldest message of the first ready key.
-- KEYS: messages, ready, work, holders, counter, done, tokens
-- ARGV: token of the receiver, lease in milliseconds, milliseconds to keep the
-- destination
-- Returns the message and the number of keys that are still ready, or nil.
local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)

-- A receiver that died no longer renews its lease. Its message comes first.
for _, key in ipairs(redis.call('ZRANGEBYSCORE', KEYS[3], '-inf', now)) do
  local holder = redis.call('HGET', KEYS[4], key)
  if holder then
    redis.call('HDEL', KEYS[7], holder)
  end
  redis.call('ZREM', KEYS[3], key)
  redis.call('HDEL', KEYS[4], key)
  redis.call('LPUSH', KEYS[2], key)
end

-- The client sends a script again when it lost the reply. The token then holds
-- a key already, and the receiver gets the same message.
local key = redis.call('HGET', KEYS[7], ARGV[1])
if key and redis.call('HGET', KEYS[4], key) ~= ARGV[1] then
  key = nil
end

key = key or redis.call('LPOP', KEYS[2])
local found = nil

if key then
  redis.call('ZADD', KEYS[3], now + ARGV[2], key)
  redis.call('HSET', KEYS[4], key, ARGV[1])
  redis.call('HSET', KEYS[7], ARGV[1], key)
  found = redis.call('ZRANGEBYLEX', KEYS[1], '[' .. key .. ':', '(' .. key .. ';', 'LIMIT', 0, 1)[1]
end

for _, name in ipairs(KEYS) do
  redis.call('PEXPIRE', name, ARGV[3])
end

if not found then
  return nil
end

return {found, redis.call('LLEN', KEYS[2])}
