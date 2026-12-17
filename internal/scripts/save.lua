-- 仅创建模式下拒绝覆盖已有任务。数据和计划同时写入。
local dataKey = KEYS[1]
local schedule = KEYS[2]
local mode = ARGV[1]
local payload = ARGV[2]
local ttl = ARGV[3]
local due = ARGV[4]
local taskID = ARGV[5]

if mode == 'create' then
    if redis.call('EXISTS', dataKey) == 1 or redis.call('ZSCORE', schedule, taskID) then
        return 0
    end
end
redis.call('SET', dataKey, payload, 'PX', ttl)
redis.call('ZADD', schedule, due, taskID)
return 1
