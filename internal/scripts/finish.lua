-- 只有仍持有凭据的消费者才能确认或退回任务。
local processing = KEYS[1]
local receipts = KEYS[2]
local leases = KEYS[3]
local ready = KEYS[4]
local receipt = ARGV[1]
local requeue = ARGV[2]

local task = redis.call('HGET', receipts, receipt)
if not task then return 0 end
redis.call('LREM', processing, 1, receipt)
redis.call('HDEL', receipts, receipt)
redis.call('ZREM', leases, receipt)
if requeue == '1' then redis.call('LPUSH', ready, task) end
return 1
