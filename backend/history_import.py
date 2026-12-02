"""Manual historical imports. Daily closes are separate from live observations."""
import asyncio,os,time,math,logging
from datetime import datetime,timedelta
from zoneinfo import ZoneInfo
from contextlib import closing
import httpx
from . import providers
lock=asyncio.Lock()
state={"running":False}
def setup(c):
    c.execute("CREATE TABLE IF NOT EXISTS daily_history(symbol TEXT,ts INTEGER,price REAL,currency TEXT,source TEXT,PRIMARY KEY(symbol,ts,source))")
def bounds(s,days):
    tz=ZoneInfo("Europe/Zurich" if s.endswith(".SW") else "Europe/Madrid" if s in providers.EU else "America/New_York")
    today=datetime.now(tz).date()
    return tz,today-timedelta(days=days),today
def valid(s,day,p,currency,source,days):
    tz,start,end=bounds(s,days)
    p=float(p)
    if not start<=day<end or day.weekday()>4 or not math.isfinite(p) or p<=0:return None
    return (s,int(datetime.combine(day,datetime.min.time(),tz).timestamp()),p,currency,source)
async def yahoo(s,days):
    if os.getenv("ENABLE_YFINANCE","false").lower()!="true":return []
    def fetch():
        import yfinance as yf
        tz,start,end=bounds(s,days)
        ticker=yf.Ticker(s)
        frame=ticker.history(start=start.isoformat(),end=end.isoformat(),interval="1d",auto_adjust=False,raise_errors=True,timeout=12)
        currency=providers.EU.get(s,(s,None,"USD"))[2]
        if ticker.history_metadata.get("currency")!=currency:return []
        return [r for t,p in frame["Close"].items() if (r:=valid(s,t.date(),p,currency,"Yahoo Daily",days))]
    return await asyncio.to_thread(fetch)
async def alpaca(client,s,days):
    key,secret=os.getenv("ALPACA_API_KEY"),os.getenv("ALPACA_SECRET_KEY")
    if s in providers.EU or not key or not secret:return []
    tz,start,end=bounds(s,days)
    response=await client.get("https://data.alpaca.markets/v2/stocks/bars",params={"symbols":s,"timeframe":"1Day","start":start.isoformat(),"end":end.isoformat(),"feed":"iex","adjustment":"raw","limit":1000},headers={"APCA-API-KEY-ID":key,"APCA-API-SECRET-KEY":secret})
    response.raise_for_status()
    return [r for b in response.json().get("bars",{}).get(s,[]) if (r:=valid(s,datetime.fromisoformat(b["t"].replace("Z","+00:00")).astimezone(tz).date(),b["c"],"USD","Alpaca IEX Daily",days))]
async def eodhd(client,s,days):
    key=os.getenv("EODHD_API_KEY")
    if not key:return []
    # Only US symbols: European exchange/currency mapping needs independent validation.
    if s in providers.EU:return []
    _,start,end=bounds(s,days)
    response=await client.get("https://eodhd.com/api/eod/"+s+".US",params={"api_token":key,"from":start.isoformat(),"to":(end-timedelta(days=1)).isoformat(),"period":"d","fmt":"json"})
    response.raise_for_status()
    return [r for b in response.json() if (r:=valid(s,datetime.fromisoformat(b["date"]).date(),b["close"],"USD","EODHD Daily",days))]
async def run(db,symbols,days):
    async with lock:
        state.update(running=True,days=days,total=len(symbols),processed=0,results=[],error=None)
        try:
            async with httpx.AsyncClient(timeout=20) as client:
                for s in symbols:
                    attempts=[];best=[];count=0
                    for label,fetch in (("Yahoo",lambda:yahoo(s,days)),("Alpaca",lambda:alpaca(client,s,days)),("EODHD",lambda:eodhd(client,s,days))):
                        try:
                            rows=await fetch()
                            attempts.append({"source":label,"rows":len(rows)})
                            if rows:
                                with closing(db()) as c,c:
                                    setup(c)
                                    c.executemany("INSERT OR REPLACE INTO daily_history VALUES(?,?,?,?,?,?)",rows)
                                count+=len(rows)
                                if len(rows)>len(best):best=rows
                            if len(rows)>=int(days*0.60) and max(r[1] for r in rows)-min(r[1] for r in rows)>=(days-7)*86400:break
                        except Exception as e:
                            attempts.append({"source":label,"error":type(e).__name__})
                            logging.warning("Daily import failed: %s %s",s,label)
                    state["results"].append({"symbol":s,"stored":count,"sessions":len(best),"source":best[0][4] if best else None,"attempts":attempts,"coverage":"ample" if best and len(best)>=int(days*.60) and max(r[1] for r in best)-min(r[1] for r in best)>=(days-7)*86400 else "partial" if best else "missing"})
                    state["processed"]+=1
        except Exception as e:state["error"]=type(e).__name__;logging.exception("Historical import")
        finally:state["running"]=False
