local key = KEYS[1]
local zaddArgs = {}

-- # 获取数组长度，2表示每次取两个元素
for i = 1, #ARGV - 1, 2 do
	table.insert(zaddArgs, ARGV[i])
	table.insert(zaddArgs, ARGV[i + 1])
end

redis.call('ZADD', key, unpack(zaddArgs))

local expire = ARGV[#ARGV]
redis.call('EXPIRE', key, expire)

return 0