-- The whole batch of a file (split failure, zero records).
-- KEYS as release_record ; ARGV: 1=file id
-- Returns {credited bytes, record inflight}
local rem = tonumber(redis.call('HGET', KEYS[3], ARGV[1]) or '0')
redis.call('HDEL', KEYS[3], ARGV[1])
redis.call('ZREM', KEYS[2], ARGV[1])
if rem > 0 then redis.call('DECRBY', KEYS[1], rem) else rem = 0 end
return {rem, tonumber(redis.call('GET', KEYS[1]) or '0')}
