"""Distributed API-key load balancer backed by Redis.

Why Redis instead of in-process state (see the original App.py):
every API process and every worker shares ONE view of which keys are
cooling down, so a 429 seen by worker A is respected by worker B.

Design:
- Redis only ever stores key *IDs* (e.g. "key-0"), never the secret values.
  Secrets stay in each process's memory, loaded from the environment.
- Selection and failure reporting run as Lua scripts, so they are atomic:
  two workers can never race on the rotation cursor or a cooldown.
- Time comes from Redis's own clock (TIME), so clock skew between
  machines can't make one worker think a key has recovered early.
"""

from __future__ import annotations

from dataclasses import dataclass

from redis.asyncio import Redis

# Round-robin over a Redis LIST: LMOVE rotates the head to the tail, and we
# return the first key whose cooldown has expired. At most one full pass.
# KEYS: [ring, cooldowns_hash, uses_hash]   ARGV: none
# Returns the key ID, or false if every key is cooling down.
_SELECT_LUA = """
local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local n = redis.call('LLEN', KEYS[1])
for i = 1, n do
  local k = redis.call('LMOVE', KEYS[1], KEYS[1], 'LEFT', 'RIGHT')
  local until_ms = tonumber(redis.call('HGET', KEYS[2], k) or '0')
  if until_ms <= now_ms then
    redis.call('HINCRBY', KEYS[3], k, 1)
    return k
  end
end
return false
"""

# KEYS: [ring, cooldowns_hash, failures_hash]   ARGV: [key_id, cooldown_ms]
# Returns 1 if the key exists in the pool, 0 otherwise.
# Never shortens an existing cooldown (two workers reporting the same key
# with different Retry-After values keep the longer one).
_FAIL_LUA = """
if not redis.call('LPOS', KEYS[1], ARGV[1]) then
  return 0
end
local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local new_until = now_ms + tonumber(ARGV[2])
local cur = tonumber(redis.call('HGET', KEYS[2], ARGV[1]) or '0')
if new_until > cur then
  redis.call('HSET', KEYS[2], ARGV[1], new_until)
end
redis.call('HINCRBY', KEYS[3], ARGV[1], 1)
return 1
"""

# KEYS: [ring]   ARGV: key IDs. Adds only IDs not already present, so many
# processes can register the same pool at startup without duplicates.
_REGISTER_LUA = """
local added = 0
for _, k in ipairs(ARGV) do
  if not redis.call('LPOS', KEYS[1], k) then
    redis.call('RPUSH', KEYS[1], k)
    added = added + 1
  end
end
return added
"""


class AllKeysExhaustedError(RuntimeError):
    """Every key in the pool is currently cooling down."""


@dataclass(frozen=True)
class LeasedKey:
    key_id: str
    secret: str


@dataclass(frozen=True)
class KeyStatus:
    key_id: str
    healthy: bool
    cooldown_remaining_s: float
    uses: int
    failures: int


class RedisKeyManager:
    def __init__(self, redis: Redis, secrets: dict[str, str], namespace: str = "llm:keys"):
        if not secrets:
            raise ValueError("At least one API key is required.")
        self._redis = redis
        self._secrets = dict(secrets)
        self._ring = f"{namespace}:ring"
        self._cooldowns = f"{namespace}:cooldown_until_ms"
        self._uses = f"{namespace}:uses"
        self._failures = f"{namespace}:failures"
        self._select = redis.register_script(_SELECT_LUA)
        self._fail = redis.register_script(_FAIL_LUA)
        self._register = redis.register_script(_REGISTER_LUA)

    @classmethod
    def from_key_list(cls, redis: Redis, raw_keys: list[str], **kw) -> "RedisKeyManager":
        """Build from a plain list of secrets, assigning stable IDs key-0, key-1, ..."""
        unique = list(dict.fromkeys(k.strip() for k in raw_keys if k.strip()))
        return cls(redis, {f"key-{i}": k for i, k in enumerate(unique)}, **kw)

    async def register(self) -> int:
        """Ensure this process's key IDs are in the shared ring. Idempotent."""
        return int(await self._register(keys=[self._ring], args=list(self._secrets)))

    async def acquire(self) -> LeasedKey:
        """Return the next healthy key (round-robin across all processes)."""
        # The ring may contain IDs registered by another process with a
        # different config; skip any we don't hold a secret for.
        for _ in range(len(self._secrets) + 1):
            raw = await self._select(keys=[self._ring, self._cooldowns, self._uses])
            if raw is None:
                # An empty ring means Redis lost it (restart without persistence,
                # FLUSHALL), not that every key is cooling down. Put it back.
                if await self._redis.llen(self._ring) == 0 and await self.register():
                    continue
                raise AllKeysExhaustedError("All API keys are cooling down.")
            key_id = raw.decode() if isinstance(raw, bytes) else raw
            if key_id in self._secrets:
                return LeasedKey(key_id, self._secrets[key_id])
        raise AllKeysExhaustedError("No usable API keys for this process.")

    async def report_failure(self, key_id: str, cooldown_s: float = 60.0) -> bool:
        """Put a key on cooldown, e.g. after a 429. Pass Retry-After if the provider sent one."""
        if cooldown_s < 0:
            raise ValueError("cooldown_s must be >= 0")
        ok = await self._fail(
            keys=[self._ring, self._cooldowns, self._failures],
            args=[key_id, int(cooldown_s * 1000)],
        )
        return bool(ok)

    async def status(self) -> list[KeyStatus]:
        """Health of every key, for dashboards and the /keys/status endpoint."""
        pipe = self._redis.pipeline(transaction=False)
        pipe.time()
        pipe.lrange(self._ring, 0, -1)
        pipe.hgetall(self._cooldowns)
        pipe.hgetall(self._uses)
        pipe.hgetall(self._failures)
        (sec, usec), ring, cooldowns, uses, failures = await pipe.execute()
        now_ms = sec * 1000 + usec // 1000

        def _s(v):
            return v.decode() if isinstance(v, bytes) else v

        cooldowns = {_s(k): int(v) for k, v in cooldowns.items()}
        uses = {_s(k): int(v) for k, v in uses.items()}
        failures = {_s(k): int(v) for k, v in failures.items()}

        out = []
        for raw in sorted(ring, key=_s):
            k = _s(raw)
            remaining_ms = max(0, cooldowns.get(k, 0) - now_ms)
            out.append(
                KeyStatus(
                    key_id=k,
                    healthy=remaining_ms == 0,
                    cooldown_remaining_s=round(remaining_ms / 1000, 3),
                    uses=uses.get(k, 0),
                    failures=failures.get(k, 0),
                )
            )
        return out
