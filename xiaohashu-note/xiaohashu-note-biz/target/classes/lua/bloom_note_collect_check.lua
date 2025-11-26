local key = KEYS[1]
local noteId = ARGV[1]

-- BloomFilter KEY not EXIST
if redis.call("EXISTS", key) == 0 then
	return -1
end

if redis.call("BF.EXISTS", key, noteId) == 1 then
	return 1
end

redis.call("BF.ADD", key, noteId)
return 0