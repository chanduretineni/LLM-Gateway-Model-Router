-- Circuit breaker: record the outcome of one provider call (plans/01 §4.5, ADR-3).
-- Runs atomically on Redis. Returns the resulting state: 'CLOSED' | 'OPEN' | 'HALF_OPEN'.
--
-- KEYS[1]=state KEYS[2]=win (all calls, ZSET) KEYS[3]=winf (failed calls, ZSET)
-- ARGV[1]=ok(1|0) ARGV[2]=was_probe(1|0) ARGV[3]=window_ms ARGV[4]=min_calls
--      ARGV[5]=rate_threshold(0..1) ARGV[6]=count_threshold ARGV[7]=nonce
-- The caller classifies results (plans/01 §4.5): 429/5xx/timeouts/network/mid-stream drops are
-- ok=0; 400/401/403/404/422 are neutral and are only ever sent as ok=1 by a probe ("reachable").

-- Redis TIME so the rolling window is consistent across replicas.
local t = redis.call('TIME'); local now = t[1]*1000 + math.floor(t[2]/1000)
local ok, probe = ARGV[1]=='1', ARGV[2]=='1'
if probe then
  -- Result of the single HALF_OPEN probe decides the next state.
  if ok then
    -- Provider reachable again: close and forget the old window so stale failures cannot re-trip.
    redis.call('HSET', KEYS[1], 'state','CLOSED'); redis.call('HDEL', KEYS[1],'opened_at_ms','probe_until_ms')
    redis.call('DEL', KEYS[2], KEYS[3]); return 'CLOSED'
  end
  -- Probe failed: re-open and restart the cooldown from now.
  redis.call('HSET', KEYS[1], 'state','OPEN','opened_at_ms', now); redis.call('HDEL', KEYS[1],'probe_until_ms')
  return 'OPEN'
end
local st = redis.call('HGET', KEYS[1],'state') or 'CLOSED'
if st ~= 'CLOSED' then return st end             -- stray late result while open: ignore
-- CLOSED: add this call to the rolling window (member is unique per call via the nonce).
local window = tonumber(ARGV[3]); local member = now .. ':' .. ARGV[7]
redis.call('ZADD', KEYS[2], now, member)
if not ok then redis.call('ZADD', KEYS[3], now, member) end
-- Evict calls that fell out of the window; keys expire on their own if traffic stops.
redis.call('ZREMRANGEBYSCORE', KEYS[2], '-inf', now-window)
redis.call('ZREMRANGEBYSCORE', KEYS[3], '-inf', now-window)
redis.call('PEXPIRE', KEYS[2], window*2); redis.call('PEXPIRE', KEYS[3], window*2)
local total, fails = redis.call('ZCARD', KEYS[2]), redis.call('ZCARD', KEYS[3])
-- Trip on an absolute failure count, or on the failure rate once there are enough calls.
if fails >= tonumber(ARGV[6]) or (total >= tonumber(ARGV[4]) and fails/total >= tonumber(ARGV[5])) then
  redis.call('HSET', KEYS[1], 'state','OPEN','opened_at_ms', now); return 'OPEN'
end
return 'CLOSED'
