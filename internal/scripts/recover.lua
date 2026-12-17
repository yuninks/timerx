-- 重新校验任期和心跳。兼容旧处理列表中直接保存的任务 ID。
local processing = KEYS[1]
local receipts = KEYS[2]
local leases = KEYS[3]
local ready = KEYS[4]
local instances = KEYS[5]
local leader = KEYS[6]
local incoming = KEYS[7]
local instanceID = ARGV[1]
local ttl = ARGV[2]
local limit = ARGV[3]
local token = ARGV[4]

redis.replicate_commands()
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
if redis.call('GET', leader) ~= token then return 0 end
local last = redis.call('ZSCORE', instances, instanceID)
if not last or tonumber(last) > now - ttl then return 0 end
for i = 1, tonumber(limit) do
    local id = redis.call('RPOP', processing)
    if not id then break end
    local task = redis.call('HGET', receipts, id) or id
    redis.call('HDEL', receipts, id)
    redis.call('ZREM', leases, id)
    redis.call('RPUSH', ready, task)
end
for i = 1, tonumber(limit) do
    if not redis.call('RPOPLPUSH', incoming, ready) then break end
end
if redis.call('LLEN', processing) == 0 and redis.call('LLEN', incoming) == 0 then
    redis.call('ZREM', instances, instanceID)
    redis.call('DEL', receipts, leases)
end
return 1
