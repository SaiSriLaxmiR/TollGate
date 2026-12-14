"""Idempotency keys: a retried tools/call with the same key runs at most once."""
from __future__ import annotations
import hashlib,json
from typing import Any
from redis.asyncio import Redis
from .jsonrpc import IDEMPOTENCY_IN_PROGRESS,IDEMPOTENCY_KEY_REUSED,RpcError
IN_PROGRESS="in-progress";DONE="done"
def fingerprint(tool:str,arguments:Any)->str:
    canonical=json.dumps({"tool":tool,"arguments":arguments},sort_keys=True,separators=(",",":"));return hashlib.sha256(canonical.encode()).hexdigest()
class IdempotencyStore:
    def __init__(self,redis:Redis,ttl_s:int):self._redis=redis;self._ttl_s=ttl_s
    @staticmethod
    def _key(agent:str,key:str)->str:return f"tollgate:idem:{agent}:{key}"
    async def claim(self,agent:str,key:str,fp:str,lock_ttl_s:int)->dict[str,Any]|None:
        claimed=await self._redis.set(self._key(agent,key),json.dumps({"state":IN_PROGRESS,"fp":fp}),nx=True,ex=lock_ttl_s)
        if claimed:return None
        raw=await self._redis.get(self._key(agent,key))
        if raw is None:raise RpcError(IDEMPOTENCY_IN_PROGRESS,"A request with this Idempotency-Key is in progress")
        entry=json.loads(raw)
        if entry["fp"]!=fp:raise RpcError(IDEMPOTENCY_KEY_REUSED,"Idempotency-Key was already used for a different call")
        if entry["state"]==IN_PROGRESS:raise RpcError(IDEMPOTENCY_IN_PROGRESS,"A request with this Idempotency-Key is in progress")
        return entry["response"]
    async def save(self,agent:str,key:str,fp:str,response:dict[str,Any])->None:
        await self._redis.set(self._key(agent,key),json.dumps({"state":DONE,"fp":fp,"response":response}),ex=self._ttl_s)
    async def release(self,agent:str,key:str)->None:await self._redis.delete(self._key(agent,key))
def replay(response:dict[str,Any])->Any:
    if "error" in response:
        err=response["error"];raise RpcError(err["code"],err["message"],err.get("data"))
    return response["result"]
