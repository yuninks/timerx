-- 按服务器时间更新实例心跳。
local instances = KEYS[1]
local instanceID = ARGV[1]

redis.replicate_commands()
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
return redis.call('ZADD', instances, now, instanceID)
