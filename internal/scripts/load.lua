-- 已重新排期时忽略旧投递。仅对仍有效的凭据延长数据寿命。
local dataKey = KEYS[1]
local schedule = KEYS[2]
local lock = KEYS[3]
local receipts = KEYS[4]
local taskID = ARGV[1]
local keepAlive = ARGV[2]
local token = ARGV[3]
local receipt = ARGV[4]

if redis.call('GET', lock) ~= token or not redis.call('HGET', receipts, receipt) then
    return redis.error_reply('stale delivery')
end
if redis.call('ZSCORE', schedule, taskID) then
    return false
end
local data = redis.call('GET', dataKey)
if data then
    local ttl = redis.call('PTTL', dataKey)
    if ttl >= 0 and ttl < tonumber(keepAlive) then
        redis.call('PEXPIRE', dataKey, keepAlive)
    end
end
return data
