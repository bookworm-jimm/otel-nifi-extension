-- KEYS[1]=file inflight KEYS[2]=file leases ; ARGV: 1=id 2=bytes
-- Returns {released, file inflight}
if redis.call('ZREM', KEYS[2], ARGV[1] .. '|' .. ARGV[2]) == 1 then
  return {1, redis.call('DECRBY', KEYS[1], ARGV[2])}
end
return {0, tonumber(redis.call('GET', KEYS[1]) or '0')}
