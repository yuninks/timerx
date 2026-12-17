-- 校验锁与版本后保存重试或删除旧数据，同时确认凭据。锁失效返回 -1，已确认返回 0。
local processing = KEYS[1]
local receipts = KEYS[2]
local leases = KEYS[3]
local dataKey = KEYS[5]
local schedule = KEYS[6]
local lock = KEYS[7]
local dead = KEYS[8]
local receipt = ARGV[1]
local token = ARGV[2]
local expected = ARGV[3]
local reason = ARGV[4]
local mode = ARGV[5]
local payload = ARGV[6]
local ttl = ARGV[7]
local due = ARGV[8]

local id = redis.call('HGET', receipts, receipt)
if not id then return 0 end
if redis.call('GET', lock) ~= token then return -1 end
if redis.call('GET', dataKey) == expected then
    if mode == 'unchanged' then
        redis.call('SET', dataKey, payload, 'PX', ttl)
        redis.call('ZADD', schedule, due, id)
    else
        if reason ~= '' then
            redis.call('LPUSH', dead, cjson.encode({task = id, reason = reason, data = expected, receipt = receipt}))
        end
        redis.call('ZREM', schedule, id)
        redis.call('DEL', dataKey)
    end
end
redis.call('LREM', processing, 1, receipt)
redis.call('HDEL', receipts, receipt)
redis.call('ZREM', leases, receipt)
return 1
