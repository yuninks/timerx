-- 先续期活跃凭据，再回收过期和未登记的投递。第三个参数起是活跃凭据列表。
local processing = KEYS[1]
local receipts = KEYS[2]
local leases = KEYS[3]
local ready = KEYS[4]
local incoming = KEYS[5]
local ttl = ARGV[1]
local limit = ARGV[2]

redis.replicate_commands()
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
for i = 3, #ARGV do
    redis.call('ZADD', leases, 'XX', now + ttl, ARGV[i])
end
local expired = redis.call('ZRANGEBYSCORE', leases, '-inf', now, 'LIMIT', 0, limit)
for _, id in ipairs(expired) do
    local task = redis.call('HGET', receipts, id)
    if task then
        redis.call('LREM', processing, 1, id)
        redis.call('HDEL', receipts, id)
        redis.call('RPUSH', ready, task)
    end
    redis.call('ZREM', leases, id)
end
for i = 1, tonumber(limit) do
    if not redis.call('RPOPLPUSH', incoming, ready) then break end
end
return 1
