-- The atomic swap: check the record budget and, only if it has room, release the file charge and charge the records.
-- KEYS: 1=file inflight 2=file leases 3=record inflight 4=record leases 5=record batches
-- ARGV: 1=file member (id|bytes) 2=file bytes 3=file id 4=record total 5=record limit 6=ttl ms
-- Returns {granted, record inflight, freed bytes of expired batches}
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
-- credit expired record batches
local freed = 0
for _, fid in ipairs(redis.call('ZRANGEBYSCORE', KEYS[4], '-inf', now)) do
  freed = freed + tonumber(redis.call('HGET', KEYS[5], fid) or '0')
  redis.call('HDEL', KEYS[5], fid)
  redis.call('ZREM', KEYS[4], fid)
end
if freed > 0 then redis.call('DECRBY', KEYS[3], freed) end
-- gate and charge the records, once per file
local total = tonumber(ARGV[4])
if total > 0 and redis.call('HEXISTS', KEYS[5], ARGV[3]) == 0 then
  local rec = tonumber(redis.call('GET', KEYS[3]) or '0')
  if rec >= tonumber(ARGV[5]) then return {0, rec, freed} end     -- refused: the file charge stays
  redis.call('INCRBY', KEYS[3], total)
  redis.call('HSET', KEYS[5], ARGV[3], total)
  redis.call('ZADD', KEYS[4], now + tonumber(ARGV[6]), ARGV[3])
end
-- release the file charge (no credit if it already expired or was already released)
if redis.call('ZREM', KEYS[2], ARGV[1]) == 1 then redis.call('DECRBY', KEYS[1], ARGV[2]) end
return {1, tonumber(redis.call('GET', KEYS[3]) or '0'), freed}
