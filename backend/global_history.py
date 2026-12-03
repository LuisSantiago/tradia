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
                    from datetime import datetime,timezone,timedelta
                    with closing(db()) as c:
                        providers.setup(c)
                        last=c.execute("SELECT MAX(ts) FROM quote_history WHERE symbol=? AND source='Yahoo 5Min'",(s,)).fetchone()[0]
                    end=datetime.now(timezone.utc)-timedelta(minutes=5)
                    start=max(end-timedelta(days=days),datetime.fromtimestamp(last+300,timezone.utc)) if last else end-timedelta(days=days)
                    if start>=end:continue
                    ticker=yf.Ticker(s)
                    frame=ticker.history(start=start,end=end,interval="5m",auto_adjust=False,raise_errors=True,timeout=10)
                    if ticker.history_metadata.get("currency")!=providers.EU.get(s,(s,None,"USD"))[2]:continue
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
    from . import history_import
    await history_import.run(db,symbols,90)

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
            # Avoid repeated downloads outside trading sessions.
            from .alerts import session
            active=[s for s in symbols if session(s)]
            if active and os.getenv("ENABLE_YFINANCE","false").lower()=="true":
                await recover(db,active,days=1)
        except Exception:logging.exception("Global history recovery failed")
        await asyncio.sleep(900)
