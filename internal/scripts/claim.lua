-- 仅当实例还活跃且暂存队首未被回收时登记凭据。返回 1 表示领取成功。
local processing = KEYS[1]
local receipts = KEYS[2]
local leases = KEYS[3]
local instances = KEYS[5]
local incoming = KEYS[6]
local taskID = ARGV[1]
local receipt = ARGV[2]
local ttl = ARGV[3]
local instanceID = ARGV[4]

redis.replicate_commands()
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local last = redis.call('ZSCORE', instances, instanceID)
if not last or now - tonumber(last) >= tonumber(ttl) or redis.call('LINDEX', incoming, 0) ~= taskID then return 0 end
redis.call('LPUSH', processing, receipt)
redis.call('LPOP', incoming)
redis.call('HSET', receipts, receipt, taskID)
redis.call('ZADD', leases, now + ttl, receipt)
return 1
