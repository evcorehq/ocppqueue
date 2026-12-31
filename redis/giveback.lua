-- Gives back the messages that a lost Receive has taken. No receiver works on
-- them, so they arrive again at once.
-- KEYS: messages, ready, work, holders, counter, done, tokens
-- ARGV: channel, milliseconds to keep the destination, then the token of each
-- lost Receive
for i = 3, #ARGV do
  local key = redis.call('HGET', KEYS[7], ARGV[i])
  if key and redis.call('HGET', KEYS[4], key) == ARGV[i] then
    redis.call('HDEL', KEYS[4], key)
    redis.call('ZREM', KEYS[3], key)
    redis.call('LPUSH', KEYS[2], key)
    redis.call('PUBLISH', ARGV[1], '')
  end
  redis.call('HDEL', KEYS[7], ARGV[i])
end

for _, name in ipairs(KEYS) do
  redis.call('PEXPIRE', name, ARGV[2])
end

return redis.status_reply('OK')
