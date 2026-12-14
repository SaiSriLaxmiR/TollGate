"""Make a test token for an agent: python -m tollgate.tokens support-bot"""
from __future__ import annotations
import argparse,time,jwt
from .auth import load_secret
from .config import load_config
def mint(secret,agent,issuer,audience,ttl_s=3600,now=None):
    issued=int(time.time() if now is None else now); return jwt.encode({"sub":agent,"iss":issuer,"aud":audience,"iat":issued,"exp":issued+ttl_s},secret,algorithm="HS256")
def main():
    p=argparse.ArgumentParser(prog="python -m tollgate.tokens");p.add_argument("agent");p.add_argument("--config",default="config/gateway.yaml");p.add_argument("--ttl",type=int,default=3600);a=p.parse_args();auth=load_config(a.config).auth;print(mint(load_secret(),a.agent,auth.issuer,auth.audience,a.ttl))
if __name__=="__main__":main()
