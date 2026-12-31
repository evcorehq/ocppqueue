-- Adds a message at the end of its key.
-- KEYS: messages, ready, work, holders, counter, done, tokens
-- ARGV: key, message ID, body, milliseconds to keep the destination, channel,
-- milliseconds to remember the step
local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)
local key, id, body = ARGV[1], ARGV[2], ARGV[3]

-- The client sends a script again when it lost the reply.
if redis.call('ZSCORE', KEYS[6], id) then
  return redis.status_reply('OK')
end

local first = redis.call('ZLEXCOUNT', KEYS[1], '[' .. key .. ':', '(' .. key .. ';') == 0
local number = string.format('%016d', redis.call('INCR', KEYS[5]))

redis.call('ZADD', KEYS[1], 0, key .. ':' .. number .. ':' .. id .. ':' .. body)

-- A key with earlier messages is already in ready or in work.
if first then
  redis.call('RPUSH', KEYS[2], key)
  redis.call('PUBLISH', ARGV[5], '')
end

redis.call('ZREMRANGEBYSCORE', KEYS[6], '-inf', now - ARGV[6])
redis.call('ZADD', KEYS[6], now, id)

for _, name in ipairs(KEYS) do
  redis.call('PEXPIRE', name, ARGV[4])
end

return redis.status_reply('OK')
