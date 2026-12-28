-- Adds a message at the end of its key.
-- KEYS: messages, ready, work, holders, counter
-- ARGV: key, message ID, body, milliseconds to keep the destination, channel
local key, id, body = ARGV[1], ARGV[2], ARGV[3]
local first = redis.call('ZLEXCOUNT', KEYS[1], '[' .. key .. ':', '(' .. key .. ';') == 0
local number = string.format('%016d', redis.call('INCR', KEYS[5]))

redis.call('ZADD', KEYS[1], 0, key .. ':' .. number .. ':' .. id .. ':' .. body)

-- A key with earlier messages is already in ready or in work.
if first then
  redis.call('RPUSH', KEYS[2], key)
  redis.call('PUBLISH', ARGV[5], '')
end

for _, name in ipairs(KEYS) do
  redis.call('PEXPIRE', name, ARGV[4])
end

return redis.status_reply('OK')
