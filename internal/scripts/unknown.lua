-- 未注册任务在一分钟内多次重投仍未处理时转入死信。
local processing = KEYS[1]
local receipts = KEYS[2]
local leases = KEYS[3]
local ready = KEYS[4]
local attempts = KEYS[5]
local dead = KEYS[6]
local receipt = ARGV[1]

local item = redis.call('HGET', receipts, receipt)
if not item then return 0 end
local n = redis.call('INCR', attempts)
redis.call('EXPIRE', attempts, 60)
if n >= 10 then
    redis.call('LPUSH', dead, item)
else
    redis.call('LPUSH', ready, item)
end
redis.call('LREM', processing, 1, receipt)
redis.call('HDEL', receipts, receipt)
redis.call('ZREM', leases, receipt)
return n
