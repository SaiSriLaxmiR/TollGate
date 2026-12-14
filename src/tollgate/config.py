"""Gateway configuration, loaded from YAML."""

from __future__ import annotations
from pathlib import Path
import yaml
from pydantic import BaseModel, Field, model_validator
class BreakerConfig(BaseModel):
    failure_threshold:int=Field(default=5,ge=1); reset_timeout_s:float=Field(default=10.0,gt=0)
class UpstreamConfig(BaseModel):
    name:str; urls:list[str]=Field(min_length=1); timeout_s:float=Field(default=10.0,gt=0); connect_timeout_s:float=Field(default=1.0,gt=0); breaker:BreakerConfig=Field(default_factory=BreakerConfig); retry_safe:dict[str,bool]=Field(default_factory=dict)
class AuthConfig(BaseModel): issuer:str="tollgate-dev"; audience:str="tollgate"
class RateLimitConfig(BaseModel): per_minute:float=Field(gt=0); burst:int=Field(default=1,ge=1)
class AgentConfig(BaseModel): allow:list[str]=Field(default_factory=list); rate_limit:RateLimitConfig|None=None
class OtelConfig(BaseModel): endpoint:str|None=None; service_name:str="tollgate"
class GatewayConfig(BaseModel):
    upstreams:list[UpstreamConfig]=Field(min_length=1); separator:str=Field(default="__",min_length=1); protocol_version:str="2026-07-28"; auth:AuthConfig=Field(default_factory=AuthConfig); agents:dict[str,AgentConfig]=Field(default_factory=dict); redis_url:str="redis://127.0.0.1:6379/0"; postgres_dsn:str="postgresql://tollgate:tollgate@127.0.0.1:5433/tollgate"; idempotency_ttl_s:int=Field(default=86400,gt=0); otel:OtelConfig=Field(default_factory=OtelConfig); http_clients:int=Field(default=16,ge=1); upstream_connections:int=Field(default=128,ge=1)
    @model_validator(mode="after")
    def _check_names(self):
        seen=set()
        for up in self.upstreams:
            if self.separator in up.name: raise ValueError(f"upstream name {up.name!r} must not contain separator {self.separator!r}")
            if up.name in seen: raise ValueError(f"duplicate upstream name {up.name!r}")
            seen.add(up.name)
        return self

def load_config(path:str|Path)->GatewayConfig:
    with open(path,encoding="utf-8") as f:return GatewayConfig.model_validate(yaml.safe_load(f))
