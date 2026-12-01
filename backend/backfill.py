import os,time
from datetime import datetime,timezone,timedelta
from contextlib import closing
import httpx
from . import providers

async def import_history(db,symbols,days=7):
    key,secret=os.getenv("ALPACA_API_KEY"),os.getenv("ALPACA_SECRET_KEY")
    if not key or not secret:raise ValueError("Configura Alpaca")
    end=datetime.now(timezone.utc)-timedelta(minutes=20)
    params={"symbols":",".join(s for s in symbols if s not in providers.EU),"timeframe":"5Min","start":(end-timedelta(days=days)).isoformat(),"end":end.isoformat(),"feed":"iex","limit":10000,"adjustment":"raw"}
    count=0
    async with httpx.AsyncClient(timeout=30) as client:
        for _ in range(20):
            response=await client.get("https://data.alpaca.markets/v2/stocks/bars",params=params,headers={"APCA-API-KEY-ID":key,"APCA-API-SECRET-KEY":secret})
            response.raise_for_status()
            data=response.json()
            with closing(db()) as c,c:
                providers.setup(c)
                for symbol,bars in data.get("bars",{}).items():
                    for bar in bars:
                        ts=int(datetime.fromisoformat(bar["t"].replace("Z","+00:00")).timestamp())
                        cur=c.execute("INSERT OR IGNORE INTO quote_history VALUES(?,?,?,?,?,?)",(symbol,ts,float(bar["c"]),"USD","Alpaca IEX 5Min",None))
                        count+=cur.rowcount
            token=data.get("next_page_token")
            if not token:return {"inserted":count,"complete":True}
            params["page_token"]=token
    return {"inserted":count,"complete":False}
