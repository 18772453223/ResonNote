local key = KEYS[1]

for i = 1, #ARGV - 1  do
	redis.call('BF.ADD', key, ARGV[i])
end

local expire = ARGV[#ARGV]
redis.call('EXPIRE', key, expire)

return 0