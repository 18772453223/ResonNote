-- 校验并添加关注关系
local key = KEYS[1]
local followUserId = ARGV[1]
local timestamp = ARGV[2]

-- 判断key是否存在于redis
local isExist = redis.call('EXISTS', key)
if isExist == 0 then
	return -1
end

-- 判断关注用户是否达到最大限制
local count = redis.call('ZCARD', key)
if count >= 1000 then
	return -2
end

-- 判断是否已经关注
if redis.call('ZSCORE', key, followUserId) then
	return -3
end

redis.call('ZADD', key, timestamp, followUserId)
return 0