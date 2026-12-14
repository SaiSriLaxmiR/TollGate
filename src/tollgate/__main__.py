from __future__ import annotations
import argparse, logging
import uvicorn
from .app import create_app
from .auth import load_secret
from .config import load_config

def main():
    parser=argparse.ArgumentParser(prog="tollgate"); parser.add_argument("--config",default="config/gateway.yaml"); parser.add_argument("--host",default="127.0.0.1"); parser.add_argument("--port",type=int,default=8080); parser.add_argument("--log-level",default="info",choices=["debug","info","warning","error"]); args=parser.parse_args()
    level=getattr(logging,args.log_level.upper()); logging.basicConfig(level=level,format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    uvicorn.run(create_app(load_config(args.config),load_secret()),host=args.host,port=args.port,log_level=args.log_level,access_log=level<=logging.INFO)

if __name__=="__main__": main()
