"""JSON-RPC 2.0 helpers and error codes used by the gateway."""
from __future__ import annotations
from typing import Any
PARSE_ERROR=-32700; INVALID_REQUEST=-32600; METHOD_NOT_FOUND=-32601; INVALID_PARAMS=-32602; INTERNAL_ERROR=-32603
UPSTREAM_UNAVAILABLE=-32001; UNAUTHENTICATED=-32002; RATE_LIMITED=-32003; UPSTREAM_OUTCOME_UNKNOWN=-32004; STATE_STORE_UNAVAILABLE=-32005; IDEMPOTENCY_IN_PROGRESS=-32006; IDEMPOTENCY_KEY_REUSED=-32007; TOOL_BLOCKED=-32008
class RpcError(Exception):
    def __init__(self,code:int,message:str,data:Any=None): super().__init__(message); self.code=code; self.message=message; self.data=data
    def to_dict(self):
        err={"code":self.code,"message":self.message}
        if self.data is not None:err["data"]=self.data
        return err
def result_response(req_id,result): return {"jsonrpc":"2.0","id":req_id,"result":result}
def error_response(req_id,error): return {"jsonrpc":"2.0","id":req_id,"error":error.to_dict() if isinstance(error,RpcError) else error}
