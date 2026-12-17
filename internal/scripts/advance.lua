-- 每组三项依次为任务 ID、原分数和下次时间。分数匹配才能投递，防止重放。
local leader = KEYS[1]
local schedule = KEYS[2]
local ready = KEYS[3]
local token = ARGV[1]

if redis.call('GET', leader) ~= token then
    return redis.error_reply('stale leader')
end
for i = 2, #ARGV, 3 do
    local id, expected, nextTime = ARGV[i], ARGV[i + 1], ARGV[i + 2]
    if redis.call('ZSCORE', schedule, id) == expected then
        redis.call('LPUSH', ready, id)
        if nextTime == '0' then
            redis.call('ZREM', schedule, id)
        else
            redis.call('ZADD', schedule, nextTime, id)
        end
    end
end
return 1
