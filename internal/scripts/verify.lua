-- 锁失效返回 -1，已回收返回 0，校验成功才写执行记录。
local lock = KEYS[1]
local receipts = KEYS[2]
local history = KEYS[3]
local token = ARGV[1]
local receipt = ARGV[2]
local started = ARGV[3]
local record = ARGV[4]

if redis.call('GET', lock) ~= token then return -1 end
if redis.call('HEXISTS', receipts, receipt) == 0 then return 0 end
redis.call('ZADD', history, started, record)
return 1
