-- KEYS[1] 是全局优先级的key
local priorityKey = KEYS[1]
-- ARGV[1] 是新的优先级
local priority = ARGV[1]
-- ARGV[2] 是过期时间
local expireTime = ARGV[2]

-- 校验参数完整性
if not priorityKey or not priority or not expireTime then
	return redis.error_reply("Missing required arguments")
end

-- 尝试将字符串转换为数字
local currentPriority = redis.call('get', priorityKey)
local currentPriorityNum = tonumber(currentPriority)
local newPriorityNum = tonumber(priority)

if not currentPriority then
	-- 如果当前优先级不存在，则设置新优先级并设置TTL
	redis.call('set', priorityKey, priority, 'ex', expireTime)
	return { "SET" }
elseif currentPriorityNum < newPriorityNum then
	-- 如果当前优先级小于新优先级，则更新优先级并更新TTL
	redis.call('set', priorityKey, priority, 'ex', expireTime)
	return { "RESET" }
elseif currentPriorityNum == newPriorityNum then
	-- 优先级相同则更新TTL
	redis.call('expire', priorityKey, expireTime)
	return { "UPDATE" }
else
	-- 如果当前优先级大于新优先级，则不更新
	return { "NOAUCH" }
end
