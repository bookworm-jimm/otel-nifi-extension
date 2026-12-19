-- One record's share of a file's batch.
-- KEYS: 1=record inflight 2=record leases 3=record batches ; ARGV: 1=file id 2=share bytes
-- Returns {credited bytes, record inflight}
local rem = tonumber(redis.call('HGET', KEYS[3], ARGV[1]) or '0')
if rem <= 0 then return {0, tonumber(redis.call('GET', KEYS[1]) or '0')} end   -- batch gone (released or expired)
local credit = math.min(tonumber(ARGV[2]), rem)
rem = rem - credit
if rem <= 0 then
  redis.call('HDEL', KEYS[3], ARGV[1])
  redis.call('ZREM', KEYS[2], ARGV[1])
else
  redis.call('HSET', KEYS[3], ARGV[1], rem)
end
return {credit, redis.call('DECRBY', KEYS[1], credit)}
