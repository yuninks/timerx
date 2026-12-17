-- 每次最多取一百个疑似失活的实例。
local instances = KEYS[1]
local ttl = ARGV[1]

redis.replicate_commands()
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
return redis.call('ZRANGEBYSCORE', instances, 0, now - ttl, 'LIMIT', 0, 100)
