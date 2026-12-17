-- 从第二个参数起依次为任务 ID 和计划时间。保留更早的已有计划。
local leader = KEYS[1]
local schedule = KEYS[2]
local token = ARGV[1]

if redis.call('GET', leader) ~= token then
    return redis.error_reply('stale leader')
end
for i = 2, #ARGV, 2 do
    local id, nextTime = ARGV[i], ARGV[i + 1]
    local score = redis.call('ZSCORE', schedule, id)
    if not score or tonumber(score) > tonumber(nextTime) then
        redis.call('ZADD', schedule, nextTime, id)
    end
end
return 1
