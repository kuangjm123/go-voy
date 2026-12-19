package policy

// Atomic Redis Lua scripts for QPM, concurrency leases, TPM, and Quota.
const (
	// KEYS[1] = counter key, ARGV[1] = limit, ARGV[2] = ttlSeconds
	luaCheckQPM = `
local cur = tonumber(redis.call('GET', KEYS[1]) or '0')
local limit = tonumber(ARGV[1])
if cur + 1 > limit then
  return 0
end
local next = redis.call('INCR', KEYS[1])
if next == 1 then
  redis.call('EXPIRE', KEYS[1], tonumber(ARGV[2]))
end
return 1
`

	// KEYS[1] = zset key, ARGV[1] = nowMs, ARGV[2] = expireMs, ARGV[3] = limit, ARGV[4] = token, ARGV[5] = keyTTLms
	luaAcquireConcurrency = `
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', tonumber(ARGV[1]))
local cur = redis.call('ZCARD', KEYS[1])
if cur >= tonumber(ARGV[3]) then
  return 0
end
redis.call('ZADD', KEYS[1], tonumber(ARGV[2]), ARGV[4])
redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[5]))
return 1
`

	// KEYS[1] = zset key, ARGV[1] = token
	luaReleaseConcurrency = `
return redis.call('ZREM', KEYS[1], ARGV[1])
`

	// KEYS[1] = tpm counter key, KEYS[2] = reservation hash key
	// ARGV[1] = limit, ARGV[2] = estimated, ARGV[3] = counterTTLsec, ARGV[4] = resTTLsec
	luaReserveTPM = `
if redis.call('HEXISTS', KEYS[2], 'state') == 1 then
  return 1
end
local cur = tonumber(redis.call('GET', KEYS[1]) or '0')
local est = tonumber(ARGV[2])
local limit = tonumber(ARGV[1])
if not est or est < 0 then
  return 0
end
if cur + est > limit then
  return 0
end
redis.call('INCRBY', KEYS[1], est)
if redis.call('TTL', KEYS[1]) < 0 then
  redis.call('EXPIRE', KEYS[1], tonumber(ARGV[3]))
end
redis.call('HSET', KEYS[2], 'state', 'RESERVED', 'estimated', est)
redis.call('EXPIRE', KEYS[2], tonumber(ARGV[4]))
return 1
`

	// KEYS[1] = tpm counter key, KEYS[2] = reservation hash key
	// ARGV[1] = actual
	luaSettleTPM = `
local state = redis.call('HGET', KEYS[2], 'state')
if state ~= 'RESERVED' then
  return 0
end
local est = tonumber(redis.call('HGET', KEYS[2], 'estimated') or '0')
local actual = tonumber(ARGV[1])
local delta = actual - est
if delta ~= 0 then
  local next = redis.call('INCRBY', KEYS[1], delta)
  if next < 0 then
    redis.call('SET', KEYS[1], '0')
  end
end
redis.call('HSET', KEYS[2], 'state', 'SETTLED', 'actual', actual)
return 1
`

	// KEYS[1] = tpm counter key, KEYS[2] = reservation hash key
	luaReleaseTPM = `
local state = redis.call('HGET', KEYS[2], 'state')
if state ~= 'RESERVED' then
  return 0
end
local est = tonumber(redis.call('HGET', KEYS[2], 'estimated') or '0')
if est > 0 then
  local next = redis.call('DECRBY', KEYS[1], est)
  if next < 0 then
    redis.call('SET', KEYS[1], '0')
  end
end
redis.call('HSET', KEYS[2], 'state', 'RELEASED')
return 1
`

	// KEYS[1] = quota counter key, KEYS[2] = reservation hash key
	// ARGV[1] = hardLimit, ARGV[2] = softLimit (0 if unset), ARGV[3] = maxReservation, ARGV[4] = estimated, ARGV[5] = periodTTLsec, ARGV[6] = resTTLsec
	// Returns {allowed (0/1), softBreached (0/1)}
	luaReserveQuota = `
if redis.call('HEXISTS', KEYS[2], 'state') == 1 then
  local cur = tonumber(redis.call('GET', KEYS[1]) or '0')
  local soft = tonumber(ARGV[2])
  local sb = 0
  if soft > 0 and cur >= soft then sb = 1 end
  return {1, sb}
end
local est = tonumber(ARGV[4])
local maxRes = tonumber(ARGV[3])
local hard = tonumber(ARGV[1])
if not est or est < 0 or est > maxRes then
  return {0, 0}
end
local cur = tonumber(redis.call('GET', KEYS[1]) or '0')
if cur + est > hard then
  return {0, 0}
end
local next = redis.call('INCRBY', KEYS[1], est)
if redis.call('TTL', KEYS[1]) < 0 then
  redis.call('EXPIRE', KEYS[1], tonumber(ARGV[5]))
end
redis.call('HSET', KEYS[2], 'state', 'RESERVED', 'estimated', est)
redis.call('EXPIRE', KEYS[2], tonumber(ARGV[6]))
local soft = tonumber(ARGV[2])
local sb = 0
if soft > 0 and next >= soft then
  sb = 1
end
return {1, sb}
`

	// KEYS[1] = quota counter key, KEYS[2] = reservation hash key, ARGV[1] = actual
	luaSettleQuota = `
local state = redis.call('HGET', KEYS[2], 'state')
if state ~= 'RESERVED' then
  return 0
end
local est = tonumber(redis.call('HGET', KEYS[2], 'estimated') or '0')
local actual = tonumber(ARGV[1])
local delta = actual - est
if delta ~= 0 then
  local next = redis.call('INCRBY', KEYS[1], delta)
  if next < 0 then
    redis.call('SET', KEYS[1], '0')
  end
end
redis.call('HSET', KEYS[2], 'state', 'SETTLED', 'actual', actual)
return 1
`

	// KEYS[1] = quota counter key, KEYS[2] = reservation hash key
	luaReleaseQuota = `
local state = redis.call('HGET', KEYS[2], 'state')
if state ~= 'RESERVED' then
  return 0
end
local est = tonumber(redis.call('HGET', KEYS[2], 'estimated') or '0')
if est > 0 then
  local next = redis.call('DECRBY', KEYS[1], est)
  if next < 0 then
    redis.call('SET', KEYS[1], '0')
  end
end
redis.call('HSET', KEYS[2], 'state', 'RELEASED')
return 1
`

	// KEYS[2] = reservation hash key (KEYS[1] unused; never refunds estimated)
	luaMarkQuotaUnknown = `
local state = redis.call('HGET', KEYS[2], 'state')
if state ~= 'RESERVED' then
  return 0
end
redis.call('HSET', KEYS[2], 'state', 'UNKNOWN')
return 1
`
)
