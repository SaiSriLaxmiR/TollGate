"""Per-agent rate limiting with token buckets stored in Redis."""
from __future__ import annotations
import math
from redis.asyncio import Redis
from .config import RateLimitConfig
from .jsonrpc import RATE_LIMITED,RpcError
TOKEN_BUCKET="""
local rate = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local saved = redis.call('HMGET', KEYS[1], 'tokens', 'updated')
local tokens = tonumber(saved[1]) or burst
local updated = tonumber(saved[2]) or now
tokens = math.min(burst, tokens + (now - updated) * rate)
local wait = 0
if tokens >= 1 then tokens = tokens - 1 else wait = (1 - tokens) / rate end
redis.call('HSET', KEYS[1], 'tokens', tokens, 'updated', now)
redis.call('EXPIRE', KEYS[1], math.ceil(burst / rate) + 1)
return tostring(wait)
"""
class RateLimited(RpcError):
    def __init__(self,retry_after_s:float):
        self.retry_after_s=math.ceil(retry_after_s);super().__init__(RATE_LIMITED,"Rate limit exceeded",{"retryAfterSeconds":self.retry_after_s})
class RateLimiter:
    def __init__(self,redis:Redis,limits:dict[str,RateLimitConfig]):self._limits=limits;self._script=redis.register_script(TOKEN_BUCKET)
    async def check(self,agent:str)->None:
        limit=self._limits.get(agent)
        if limit is None:return
        wait=float(await self._script(keys=[f"tollgate:ratelimit:{agent}"],args=[limit.per_minute/60,limit.burst]))
        if wait>0:raise RateLimited(wait)
