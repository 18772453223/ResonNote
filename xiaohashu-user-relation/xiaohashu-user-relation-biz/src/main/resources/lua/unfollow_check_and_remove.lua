local key = KEYS[1]
local unfollowUserId = ARGV[1]


local exists = redis.call('EXISTS', key)
if exists == 0 then
	return -1
end

if redis.call('ZSCORE', key, unfollowUserId) == nil then
	return -4
end

redis.call('ZREM', key, unfollowUserId)
return 0
