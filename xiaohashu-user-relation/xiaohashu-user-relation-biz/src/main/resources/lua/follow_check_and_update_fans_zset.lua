local key = KEYS[1]
local fansUserId = ARGV[1]
local timestamp = ARGV[2]

local exist = redis.call('EXISTS', key)
if exist == 0 then
	return -1
end

local size = redis.call('ZCARD', key)
-- 这里待优化，因为前端采取10个粉丝为一页，最多显示500页
if size >= 5000 then
	redis.call('ZPOPMIN', key)
end

redis.call('ZADD', key, timestamp, fansUserId)
return 0