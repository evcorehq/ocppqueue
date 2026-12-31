-- Ends the work on a message: removes it, or leaves it at its place.
-- KEYS: messages, ready, work, holders, counter, done, tokens
-- ARGV: key, token of the receiver, number of the message to remove or '',
-- channel, milliseconds to keep the destination, milliseconds to remember the
-- step
-- Returns 1, or 0 when the receiver has lost the message.
local key = ARGV[1]

if redis.call('HGET', KEYS[4], key) ~= ARGV[2] then
  -- The client sends a script again when it lost the reply.
  return redis.call('ZSCORE', KEYS[6], ARGV[2]) and 1 or 0
end

local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)

redis.call('HDEL', KEYS[4], key)
redis.call('HDEL', KEYS[7], ARGV[2])
redis.call('ZREM', KEYS[3], key)

if ARGV[3] ~= '' then
  local message = key .. ':' .. ARGV[3]
  redis.call('ZREMRANGEBYLEX', KEYS[1], '[' .. message .. ':', '(' .. message .. ';')
end

if redis.call('ZLEXCOUNT', KEYS[1], '[' .. key .. ':', '(' .. key .. ';') > 0 then
  redis.call('RPUSH', KEYS[2], key)
  redis.call('PUBLISH', ARGV[4], '')
end

redis.call('ZREMRANGEBYSCORE', KEYS[6], '-inf', now - ARGV[6])
redis.call('ZADD', KEYS[6], now, ARGV[2])

for _, name in ipairs(KEYS) do
  redis.call('PEXPIRE', name, ARGV[5])
end

return 1
