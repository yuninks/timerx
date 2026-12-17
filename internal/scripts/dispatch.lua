-- 只有当前任期可以将到期的一次性任务移到就绪列表。
local leader = KEYS[1]
local schedule = KEYS[2]
local ready = KEYS[3]
local token = ARGV[1]
local limit = ARGV[2]

if redis.call('GET', leader) ~= token then
    return redis.error_reply('stale leader')
end
redis.replicate_commands()
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local tasks = redis.call('ZRANGEBYSCORE', schedule, '-inf', now, 'LIMIT', 0, limit)
for _, task in ipairs(tasks) do
    redis.call('LPUSH', ready, task)
    redis.call('ZREM', schedule, task)
end
return #tasks
