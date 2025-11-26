local key = KEYS[1]

for i = 1, #ARGV do
  redis.call('BF.ADD', key, ARGV[i])
end

local expire = ARGV[#ARGV]

redis.call('EXPIRE', key, expire)

return 0
