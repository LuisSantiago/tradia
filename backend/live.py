import asyncio,json,os,time,math,logging
from datetime import datetime
from contextlib import closing
from . import providers
import websockets

state={"connected":False,"last_trade":None}
async def stream(db,symbols):
    key,secret=os.getenv("ALPACA_API_KEY"),os.getenv("ALPACA_SECRET_KEY")
    if not key or not secret:return
    allowed=set(symbols)-set(providers.EU)
    delay=2
    while True:
        try:
            async with websockets.connect("wss://stream.data.alpaca.markets/v2/iex",open_timeout=15,ping_interval=20) as ws:
                await ws.recv()
                await ws.send(json.dumps({"action":"auth","key":key,"secret":secret}))
                auth=json.loads(await ws.recv())
                if not any(x.get("T")=="success" and x.get("msg")=="authenticated" for x in auth):raise RuntimeError("Stream authentication rejected")
                await ws.send(json.dumps({"action":"subscribe","trades":sorted(allowed)}))
                state["connected"]=True
                delay=2
                while True:
                    events=json.loads(await ws.recv())
                    if any(x.get("T")=="error" for x in events):raise RuntimeError("Stream subscription rejected")
                    rows=[]
                    for x in events:
                        if x.get("T")!="t" or x.get("S") not in allowed:continue
                        try:
                            t=int(datetime.fromisoformat(x["t"].replace("Z","+00:00")).timestamp());p=float(x["p"])
                            if math.isfinite(p) and p>0 and 0<t<=time.time()+5:rows.append((x["S"],t,p,x))
                        except (ValueError,TypeError,KeyError):continue
                    if rows:
                        with closing(db()) as c,c:
                            providers.setup(c)
                            c.execute("CREATE TABLE IF NOT EXISTS stream_trades(symbol TEXT, trade_id TEXT, payload TEXT, PRIMARY KEY(symbol,trade_id))")
                            for s,t,p,x in rows:
                                c.execute("INSERT OR IGNORE INTO stream_trades VALUES(?,?,?)",(s,str(x.get("i",x["t"])),json.dumps(x)))
                                old=c.execute("SELECT payload FROM quotes_cache WHERE symbol=?",(s,)).fetchone()
                                prev=(json.loads(old[0]).get("prevDailyBar") or {}).get("c") if old else None
                                q=providers.normalize(p,t,prev,"Alpaca IEX","USD")
                                c.execute("INSERT OR REPLACE INTO quote_history VALUES(?,?,?,?,?,?)",(s,t,p,"USD","Alpaca IEX",prev))
                                c.execute("INSERT INTO quotes_cache VALUES(?,?,?) ON CONFLICT(symbol) DO UPDATE SET payload=excluded.payload,ts=excluded.ts WHERE excluded.ts>=quotes_cache.ts",(s,json.dumps(q),t))
                        state["last_trade"]=int(time.time())
        except asyncio.CancelledError:raise
        except Exception:logging.warning("Alpaca stream disconnected; retrying")
        finally:state["connected"]=False
        await asyncio.sleep(delay);delay=min(delay*2,120)
