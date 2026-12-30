-- Circuit breaker: acquire permission to call a provider (plans/01 §4.4, ADR-3).
-- Runs atomically on Redis; every replica sees the same CLOSED / OPEN / HALF_OPEN state.
--
-- KEYS[1]=state hash  (cb:{p:<provider>}:state: fields state, opened_at_ms, probe_until_ms)
-- ARGV[1]=cooldown_ms ARGV[2]=probe_lease_ms
-- Returns {decision, state, retry_in_ms} with decision in ALLOW | PROBE | DENY.

-- Redis TIME (not the client clock) so replicas with skewed clocks agree on cooldown/lease expiry.
local t = redis.call('TIME'); local now = t[1]*1000 + math.floor(t[2]/1000)
-- A missing hash means a never-tripped breaker (HGET returns false, so `or` supplies the default).
local st = redis.call('HGET', KEYS[1], 'state') or 'CLOSED'
-- Fast path: healthy provider, no writes at all.
if st == 'CLOSED' then return {'ALLOW','CLOSED',0} end
local cooldown, lease = tonumber(ARGV[1]), tonumber(ARGV[2])
if st == 'OPEN' then
  local opened = tonumber(redis.call('HGET', KEYS[1], 'opened_at_ms') or '0')
  -- Still cooling down: reject instantly and tell the caller how long until a probe is possible.
  if now - opened < cooldown then return {'DENY','OPEN', cooldown-(now-opened)} end
  -- Cooldown elapsed: the first caller to get here flips to HALF_OPEN and takes the probe lease.
  -- Script atomicity guarantees that only one caller can ever observe state == 'OPEN' here.
  redis.call('HSET', KEYS[1], 'state','HALF_OPEN','probe_until_ms', now+lease)
  return {'PROBE','HALF_OPEN',0}                 -- caller owns the single probe
end
-- HALF_OPEN: exactly one in-flight probe; stale lease may be re-taken
-- (a probe whose owner crashed or never reported would otherwise wedge the breaker forever).
local pu = tonumber(redis.call('HGET', KEYS[1], 'probe_until_ms') or '0')
if now >= pu then redis.call('HSET', KEYS[1],'probe_until_ms', now+lease); return {'PROBE','HALF_OPEN',0} end
-- A live probe is in flight: everyone else is denied until it reports or its lease expires.
return {'DENY','HALF_OPEN', pu-now}
