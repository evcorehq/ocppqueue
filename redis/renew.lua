-- Renews the lease of every message that a receiver has in work.
-- KEYS: messages, ready, work, holders, counter, done, tokens
-- ARGV: lease in milliseconds, milliseconds to keep the destination, then a key
-- and the token of its receiver for each message
local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)

-- This comes first: a server whose memory is full refuses a script whose first
-- write is ZADD, and then the leases would end.
for _, name in ipairs(KEYS) do
  redis.call('PEXPIRE', name, ARGV[2])
end

for i = 3, #ARGV, 2 do
  if redis.call('HGET', KEYS[4], ARGV[i]) == ARGV[i + 1] then
    redis.call('ZADD', KEYS[3], now + ARGV[1], ARGV[i])
  end
end

return redis.status_reply('OK')
