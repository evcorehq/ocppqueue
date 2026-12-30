-- Gives back the messages that a lost Receive has taken. No receiver works on
-- them, so they arrive again at once.
-- KEYS: messages, ready, work, holders, counter, done
-- ARGV: channel, milliseconds to keep the destination, then the token of each
-- lost Receive
local lost = {}
for i = 3, #ARGV do
  lost[ARGV[i]] = true
end

local holders = redis.call('HGETALL', KEYS[4])
for i = 1, #holders, 2 do
  if lost[holders[i + 1]] then
    redis.call('HDEL', KEYS[4], holders[i])
    redis.call('ZREM', KEYS[3], holders[i])
    redis.call('LPUSH', KEYS[2], holders[i])
    redis.call('PUBLISH', ARGV[1], '')
  end
end

for _, name in ipairs(KEYS) do
  redis.call('PEXPIRE', name, ARGV[2])
end

return redis.status_reply('OK')
