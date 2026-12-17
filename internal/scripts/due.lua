-- 首项返回服务器毫秒时间，其后按任务 ID 和分数成对返回。
local leader = KEYS[1]
local schedule = KEYS[2]
local token = ARGV[1]
local limit = ARGV[2]

if redis.call('GET', leader) ~= token then
    return redis.error_reply('stale leader')
end
redis.replicate_commands()
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local items = redis.call('ZRANGEBYSCORE', schedule, '-inf', now, 'WITHSCORES', 'LIMIT', 0, limit)
table.insert(items, 1, tostring(now))
return items
