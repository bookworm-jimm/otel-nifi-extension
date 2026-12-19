-- KEYS[1]=file inflight  KEYS[2]=file leases (zset, member id|bytes, score = expiry ms)
-- ARGV: 1=limit 2=id 3=bytes 4=ttl ms
-- Returns {granted, inflight, expired leases, freed bytes}
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local expired = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', now)
local freed = 0
for _, m in ipairs(expired) do
  freed = freed + tonumber(string.match(m, '|(%d+)$'))
  redis.call('ZREM', KEYS[2], m)
end
if freed > 0 then redis.call('DECRBY', KEYS[1], freed) end
local member = ARGV[2] .. '|' .. ARGV[3]
local inflight = tonumber(redis.call('GET', KEYS[1]) or '0')
if redis.call('ZSCORE', KEYS[2], member) then return {1, inflight, #expired, freed} end
if inflight >= tonumber(ARGV[1]) then return {0, inflight, #expired, freed} end
inflight = redis.call('INCRBY', KEYS[1], ARGV[3])
redis.call('ZADD', KEYS[2], now + tonumber(ARGV[4]), member)
return {1, inflight, #expired, freed}
