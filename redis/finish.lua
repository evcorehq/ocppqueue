-- Ends the work on a message: removes it, or leaves it at its place.
-- KEYS: messages, ready, work, holders, counter
-- ARGV: key, token of the receiver, number of the message to remove or '',
-- channel
-- Returns 1, or 0 when the receiver has lost the message.
local key = ARGV[1]

if redis.call('HGET', KEYS[4], key) ~= ARGV[2] then
  return 0
end

redis.call('HDEL', KEYS[4], key)
redis.call('ZREM', KEYS[3], key)

if ARGV[3] ~= '' then
  local message = key .. ':' .. ARGV[3]
  redis.call('ZREMRANGEBYLEX', KEYS[1], '[' .. message .. ':', '(' .. message .. ';')
end

if redis.call('ZLEXCOUNT', KEYS[1], '[' .. key .. ':', '(' .. key .. ';') > 0 then
  redis.call('RPUSH', KEYS[2], key)
  redis.call('PUBLISH', ARGV[4], '')
end

return 1
