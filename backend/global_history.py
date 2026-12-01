import asyncio,os,time,math,logging
from contextlib import closing
from . import providers
lock=asyncio.Lock()
async def recover(db,symbols,days=7):
    if os.getenv("ENABLE_YFINANCE","false").lower()!="true":return {"inserted":0,"enabled":False}
    async with lock:
        import yfinance as yf
        def fetch():
            rows=[]
            for s in symbols:
                try:
                    frame=yf.Ticker(s).history(period="7d" if days<=7 else "1mo",interval="5m",auto_adjust=False,raise_errors=True,timeout=10)
                    currency=providers.EU.get(s,(s,None,"USD"))[2]
                    for t,v in frame["Close"].items():
                        p=float(v);ts=int(t.timestamp())
                        if math.isfinite(p) and p>0 and 0<ts<=time.time():rows.append((s,ts,p,currency,"Yahoo 5Min",None))
                except Exception:logging.warning("Historical source unavailable for %s",s)
            return rows
        rows=await asyncio.to_thread(fetch)
        with closing(db()) as c,c:
            providers.setup(c);before=c.total_changes
            c.executemany("INSERT OR IGNORE INTO quote_history VALUES(?,?,?,?,?,?)",rows)
            return {"inserted":c.total_changes-before,"enabled":True}
async def recover_daily(db,symbols):
    if os.getenv("ENABLE_YFINANCE","false").lower()!="true":return
    async with lock:
        import yfinance as yf
        def fetch():
            rows=[]
            for s in symbols:
                try:
                    ticker=yf.Ticker(s)
                    frame=ticker.history(period="3mo",interval="1d",auto_adjust=False,raise_errors=True,timeout=10)
                    currency=providers.EU.get(s,(s,None,"USD"))[2]
                    if ticker.history_metadata.get("currency")!=currency:continue
                    for t,v in frame["Close"].items():
                        p=float(v);ts=int(t.timestamp())
                        if math.isfinite(p) and p>0 and 0<ts<time.time()-86400:rows.append((s,ts,p,currency,"Yahoo Daily",None))
                except Exception:logging.warning("Daily history unavailable for %s",s)
            return rows
        rows=await asyncio.to_thread(fetch)
        with closing(db()) as c,c:
            c.execute("CREATE TABLE IF NOT EXISTS daily_history(symbol TEXT,ts INTEGER,price REAL,currency TEXT,source TEXT,PRIMARY KEY(symbol,ts,source))")
            c.executemany("INSERT OR REPLACE INTO daily_history VALUES(?,?,?,?,?)",rows)

async def eod_quote(client,s):
    key=os.getenv("EODHD_API_KEY")
    if not key:return None
    ticker={"IBE.MC":"IBE.MC","ELE.MC":"ELE.MC","REP.MC":"REP.MC","NESN.SW":"NESN.SW"}.get(s,s+".US")
    q=await providers.request(client,"eodhd","https://eodhd.com/api/real-time/"+ticker,params={"api_token":key,"fmt":"json"})
    try:
        p=float(q["close"]);t=int(q["timestamp"])
        if not math.isfinite(p) or p<=0 or not 0<t<=time.time():return None
        return providers.normalize(p,t,q.get("previousClose"),"EODHD",providers.EU.get(s,(s,None,"USD"))[2])
    except (ValueError,TypeError,KeyError):return None
async def loop(db,symbols):
    while True:
        try:
            if os.getenv("ENABLE_YFINANCE","false").lower()=="true":
                await recover(db,symbols)
        except Exception:logging.exception("Global history recovery failed")
        await asyncio.sleep(900)
