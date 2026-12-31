package policy

// Atomic Redis Lua scripts for GCRA QPM, multi-threshold Concurrency, TPM,
// Quota ledgers, and RouteGroup concurrency lanes.
const (
	// luaAcquireLane acquires a single concurrency lane slot for RouteGroup L2 caps.
	// KEYS[1] = zset key, ARGV[1] = nowMs, ARGV[2] = expireMs, ARGV[3] = limit, ARGV[4] = token, ARGV[5] = keyTTLms
	luaAcquireLane = `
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
	// ARGV[1] = actual, ARGV[2] = terminalTTLsec
	// Returns 1 = settled, 0 = already terminal (idempotent), -1 = receipt missing/expired
	luaSettleTPM = `
-- AIGW_TPM_SETTLE
local state = redis.call('HGET', KEYS[2], 'state')
if not state then
  return -1
end
if state ~= 'RESERVED' then
  return 0
end
local est = tonumber(redis.call('HGET', KEYS[2], 'estimated') or '0')
local actual = tonumber(ARGV[1])
local delta = actual - est
if delta ~= 0 and redis.call('EXISTS', KEYS[1]) == 1 then
  local next = redis.call('INCRBY', KEYS[1], delta)
  if next < 0 then
    redis.call('INCRBY', KEYS[1], -next)
  end
end
redis.call('HSET', KEYS[2], 'state', 'SETTLED', 'actual', actual)
local termTTL = tonumber(ARGV[2])
if termTTL and termTTL > 0 then
  redis.call('EXPIRE', KEYS[2], termTTL)
end
return 1
`

	// KEYS[1] = tpm counter key, KEYS[2] = reservation hash key
	// ARGV[1] = terminalTTLsec
	// Returns 1 = released, 0 = already terminal (idempotent), -1 = receipt missing/expired
	luaReleaseTPM = `
-- AIGW_TPM_RELEASE
local state = redis.call('HGET', KEYS[2], 'state')
if not state then
  return -1
end
if state ~= 'RESERVED' then
  return 0
end
local est = tonumber(redis.call('HGET', KEYS[2], 'estimated') or '0')
if est > 0 and redis.call('EXISTS', KEYS[1]) == 1 then
  local next = redis.call('DECRBY', KEYS[1], est)
  if next < 0 then
    redis.call('INCRBY', KEYS[1], -next)
  end
end
redis.call('HSET', KEYS[2], 'state', 'RELEASED')
local termTTL = tonumber(ARGV[1])
if termTTL and termTTL > 0 then
  redis.call('EXPIRE', KEYS[2], termTTL)
end
return 1
`

	// KEYS[1] = quota counter key, KEYS[2] = reservation hash key
	// ARGV[1] = actual, ARGV[2] = terminalTTLsec
	// Returns 1 = settled, 0 = already terminal (idempotent), -1 = receipt missing/expired
	luaSettleQuota = `
-- AIGW_QUOTA_SETTLE
local state = redis.call('HGET', KEYS[2], 'state')
if not state then
  return -1
end
if state ~= 'RESERVED' then
  return 0
end
local est = tonumber(redis.call('HGET', KEYS[2], 'estimated') or '0')
local actual = tonumber(ARGV[1])
local delta = actual - est
if delta ~= 0 and redis.call('EXISTS', KEYS[1]) == 1 then
  local next = redis.call('INCRBY', KEYS[1], delta)
  if next < 0 then
    redis.call('INCRBY', KEYS[1], -next)
  end
end
redis.call('HSET', KEYS[2], 'state', 'SETTLED', 'actual', actual)
local termTTL = tonumber(ARGV[2])
if termTTL and termTTL > 0 then
  redis.call('EXPIRE', KEYS[2], termTTL)
end
return 1
`

	// KEYS[1] = quota counter key, KEYS[2] = reservation hash key
	// ARGV[1] = terminalTTLsec
	// Returns 1 = released, 0 = already terminal (idempotent), -1 = receipt missing/expired
	luaReleaseQuota = `
-- AIGW_QUOTA_RELEASE
local state = redis.call('HGET', KEYS[2], 'state')
if not state then
  return -1
end
if state ~= 'RESERVED' then
  return 0
end
local est = tonumber(redis.call('HGET', KEYS[2], 'estimated') or '0')
if est > 0 and redis.call('EXISTS', KEYS[1]) == 1 then
  local next = redis.call('DECRBY', KEYS[1], est)
  if next < 0 then
    redis.call('INCRBY', KEYS[1], -next)
  end
end
redis.call('HSET', KEYS[2], 'state', 'RELEASED')
local termTTL = tonumber(ARGV[1])
if termTTL and termTTL > 0 then
  redis.call('EXPIRE', KEYS[2], termTTL)
end
return 1
`

	// KEYS[2] = reservation hash key (KEYS[1] unused; never refunds estimated)
	// ARGV[1] = terminalTTLsec
	// Returns 1 = marked unknown, 0 = already terminal (idempotent), -1 = receipt missing/expired
	luaMarkQuotaUnknown = `
-- AIGW_QUOTA_UNKNOWN
local state = redis.call('HGET', KEYS[2], 'state')
if not state then
  return -1
end
if state ~= 'RESERVED' then
  return 0
end
redis.call('HSET', KEYS[2], 'state', 'UNKNOWN')
local termTTL = tonumber(ARGV[1])
if termTTL and termTTL > 0 then
  redis.call('EXPIRE', KEYS[2], termTTL)
end
return 1
`

	// luaCheckGCRA implements GCRA token bucket with burst and shadow-safe TAT.
	// KEYS[1] = tb key
	// ARGV[1] = nowMs, ARGV[2] = qpm, ARGV[3] = burst, ARGV[4] = isShadow (0/1)
	// Returns {allowed(0/1), shadowBreached(0/1), remaining, resetAfterMs, retryAfterMs}
	luaCheckGCRA = `
-- AIGW_GCRA_CHECK
local now = tonumber(ARGV[1])
local qpm = tonumber(ARGV[2])
local burst = tonumber(ARGV[3])
local isShadow = tonumber(ARGV[4])
if qpm <= 0 or burst <= 0 then
  return {0, 0, 0, 0, 1000}
end
local emission = 60000.0 / qpm
local limitSpan = burst * emission
local curTat = tonumber(redis.call('GET', KEYS[1]) or '0')
local baseTat = curTat
if baseTat < now then
  baseTat = now
end
local newTat = baseTat + emission
local limitAt = now + limitSpan
if newTat > limitAt then
  local retryAfter = math.ceil(newTat - limitAt)
  if retryAfter < 1 then retryAfter = 1 end
  local resetAfter = math.ceil(curTat - now)
  if resetAfter < 0 then resetAfter = 0 end
  if isShadow == 1 then
    return {1, 1, 0, resetAfter, retryAfter}
  end
  return {0, 0, 0, resetAfter, retryAfter}
end
local ttlMs = math.ceil(newTat - now) + 60000
if ttlMs < 60000 then ttlMs = 60000 end
redis.call('SET', KEYS[1], tostring(math.ceil(newTat)), 'PX', ttlMs)
local rem = math.floor((limitAt - newTat) / emission)
if rem < 0 then rem = 0 end
local resetAfter = math.ceil(newTat - now)
if resetAfter < 0 then resetAfter = 0 end
return {1, 0, rem, resetAfter, 0}
`

	// luaRollbackGCRA refunds 1 token on shared Route buckets with lower-bound clamp at nowMs.
	// KEYS[1] = tb key
	// ARGV[1] = nowMs, ARGV[2] = qpm
	luaRollbackGCRA = `
-- AIGW_GCRA_ROLLBACK
local now = tonumber(ARGV[1])
local qpm = tonumber(ARGV[2])
if qpm <= 0 then return 0 end
local curTat = tonumber(redis.call('GET', KEYS[1]) or '0')
if curTat <= now then
  return 0
end
local emission = 60000.0 / qpm
local newTat = curTat - emission
if newTat < now then
  newTat = now
end
local ttlMs = math.ceil(newTat - now) + 60000
if ttlMs < 60000 then ttlMs = 60000 end
redis.call('SET', KEYS[1], tostring(math.ceil(newTat)), 'PX', ttlMs)
return 1
`

	// luaAcquireConcurrencyMulti acquires ONE concurrency lease in a shared ZSET
	// (no policyName in key) and checks N policy thresholds in one atomic op.
	// KEYS[1] = zset key
	// ARGV[1] = nowMs, ARGV[2] = expMs, ARGV[3] = token, ARGV[4] = keyTTLms, ARGV[5] = numPolicies
	// ARGV[6 + 2*i] = limit_i, ARGV[7 + 2*i] = isShadow_i (0/1)
	// Returns {allowed(0/1), curCount, breachedEnforceIdx(1-based or 0), shadowMask}
	luaAcquireConcurrencyMulti = `
-- AIGW_CONC_MULTI
local nowMs = tonumber(ARGV[1])
local expMs = tonumber(ARGV[2])
local token = ARGV[3]
local keyTTLms = tonumber(ARGV[4])
local n = tonumber(ARGV[5])
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', nowMs)
local cur = redis.call('ZCARD', KEYS[1])
local breachedIdx = 0
local shadowMask = 0
for i = 0, n - 1 do
  local lim = tonumber(ARGV[6 + i * 2])
  local isSh = tonumber(ARGV[7 + i * 2])
  if cur >= lim then
    if isSh == 1 then
      shadowMask = shadowMask + (2 ^ i)
    elseif breachedIdx == 0 then
      breachedIdx = i + 1
    end
  end
end
if breachedIdx > 0 then
  return {0, cur, breachedIdx, shadowMask}
end
redis.call('ZADD', KEYS[1], expMs, token)
redis.call('PEXPIRE', KEYS[1], keyTTLms)
return {1, cur + 1, 0, shadowMask}
`

	// luaRenewConcurrency refreshes the expiration score of an active lease for long streams.
	// KEYS[1] = zset key, ARGV[1] = token, ARGV[2] = newExpMs, ARGV[3] = keyTTLms
	luaRenewConcurrency = `
-- AIGW_CONC_RENEW
local existing = redis.call('ZSCORE', KEYS[1], ARGV[1])
if not existing then
  return 0
end
redis.call('ZADD', KEYS[1], tonumber(ARGV[2]), ARGV[1])
redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[3]))
return 1
`

	// luaReserveTPMMulti reserves ONE estimated token amount against a shared TPM
	// bucket (no policyName in key) and evaluates N policy thresholds atomically.
	// KEYS[1] = tpm counter key, KEYS[2] = reservation receipt key
	// ARGV[1] = estimated, ARGV[2] = counterTTLsec, ARGV[3] = resTTLsec, ARGV[4] = numPolicies
	// ARGV[5 + 2*i] = limit_i, ARGV[6 + 2*i] = isShadow_i
	// Returns {allowed(0/1), newVal, breachedEnforceIdx(1-based or 0), shadowMask}
	luaReserveTPMMulti = `
-- AIGW_TPM_MULTI
if redis.call('HEXISTS', KEYS[2], 'state') == 1 then
  local cur = tonumber(redis.call('GET', KEYS[1]) or '0')
  return {1, cur, 0, 0}
end
local est = tonumber(ARGV[1])
if not est or est < 0 then
  return {0, 0, 1, 0}
end
local cur = tonumber(redis.call('GET', KEYS[1]) or '0')
local n = tonumber(ARGV[4])
local breachedIdx = 0
local shadowMask = 0
for i = 0, n - 1 do
  local lim = tonumber(ARGV[5 + i * 2])
  local isSh = tonumber(ARGV[6 + i * 2])
  if cur + est > lim then
    if isSh == 1 then
      shadowMask = shadowMask + (2 ^ i)
    elseif breachedIdx == 0 then
      breachedIdx = i + 1
    end
  end
end
if breachedIdx > 0 then
  return {0, cur, breachedIdx, shadowMask}
end
local next = redis.call('INCRBY', KEYS[1], est)
if redis.call('TTL', KEYS[1]) < 0 then
  redis.call('EXPIRE', KEYS[1], tonumber(ARGV[2]))
end
redis.call('HSET', KEYS[2], 'state', 'RESERVED', 'estimated', est)
redis.call('EXPIRE', KEYS[2], tonumber(ARGV[3]))
return {1, next, 0, shadowMask}
`

	// luaReserveQuotaMulti reserves ONCE on a unique subject ledger (no policyName)
	// and checks N policies atomically. Truncated reservation uses ONLY the minimum
	// ENFORCE hard_limit (SHADOW policies never trigger truncation).
	// KEYS[1] = main ledger key, KEYS[2] = reservation receipt key
	// ARGV[1] = estimated, ARGV[2] = periodTTLsec, ARGV[3] = resTTLsec, ARGV[4] = numPolicies
	// ARGV[5 + 4*i] = hardLimit_i, ARGV[6 + 4*i] = softLimit_i, ARGV[7 + 4*i] = maxRes_i, ARGV[8 + 4*i] = isShadow_i
	// Returns {allowed(0/1), reservedAmt, softBreached(0/1), breachedEnforceIdx(1-based or 0), shadowMask, newUsage}
	luaReserveQuotaMulti = `
-- AIGW_QUOTA_MULTI
local cur = tonumber(redis.call('GET', KEYS[1]) or '0')
local n = tonumber(ARGV[4])
if redis.call('HEXISTS', KEYS[2], 'state') == 1 then
  local prevEst = tonumber(redis.call('HGET', KEYS[2], 'estimated') or '0')
  local sb = 0
  for i = 0, n - 1 do
    local soft = tonumber(ARGV[6 + i * 4])
    if soft > 0 and cur >= soft then sb = 1 end
  end
  return {1, prevEst, sb, 0, 0, cur}
end
local est = tonumber(ARGV[1])
if not est or est < 0 then
  return {0, 0, 0, 1, 0, cur}
end
local minEnforceHard = -1
local minEnforceHardIdx = 0
local maxResBreachIdx = 0
for i = 0, n - 1 do
  local hard = tonumber(ARGV[5 + i * 4])
  local maxRes = tonumber(ARGV[7 + i * 4])
  local isSh = tonumber(ARGV[8 + i * 4])
  if isSh == 0 then
    if maxRes > 0 and est > maxRes and maxResBreachIdx == 0 then
      maxResBreachIdx = i + 1
    end
    if minEnforceHard < 0 or hard < minEnforceHard then
      minEnforceHard = hard
      minEnforceHardIdx = i + 1
    end
  end
end
if maxResBreachIdx > 0 then
  return {0, 0, 0, maxResBreachIdx, 0, cur}
end
local reserveAmt = est
if minEnforceHard >= 0 then
  if cur >= minEnforceHard then
    return {0, 0, 0, minEnforceHardIdx, 0, cur}
  end
  local remaining = minEnforceHard - cur
  if remaining < reserveAmt then
    reserveAmt = remaining
  end
end
local shadowMask = 0
local softBreached = 0
local nextTotal = cur + reserveAmt
for i = 0, n - 1 do
  local hard = tonumber(ARGV[5 + i * 4])
  local soft = tonumber(ARGV[6 + i * 4])
  local isSh = tonumber(ARGV[8 + i * 4])
  if soft > 0 and nextTotal >= soft then
    softBreached = 1
  end
  if isSh == 1 and nextTotal > hard then
    shadowMask = shadowMask + (2 ^ i)
  end
end
redis.call('INCRBY', KEYS[1], reserveAmt)
local pttl = tonumber(ARGV[2])
if pttl and pttl > 0 and redis.call('TTL', KEYS[1]) < 0 then
  redis.call('EXPIRE', KEYS[1], pttl)
end
redis.call('HSET', KEYS[2], 'state', 'RESERVED', 'estimated', reserveAmt)
redis.call('EXPIRE', KEYS[2], tonumber(ARGV[3]))
return {1, reserveAmt, softBreached, 0, shadowMask, nextTotal}
`
)
