"""Manual historical imports. Daily closes are separate from live observations."""
import asyncio,os,time,math,logging,sqlite3
from datetime import datetime,timedelta
from zoneinfo import ZoneInfo
from contextlib import closing
import httpx
from . import providers
lock=asyncio.Lock()
from contextvars import ContextVar
window=ContextVar("history_window",default=None)
state={"running":False}
def setup(c):
    c.execute("CREATE TABLE IF NOT EXISTS daily_history(symbol TEXT,ts INTEGER,price REAL,currency TEXT,source TEXT,PRIMARY KEY(symbol,ts,source))")
def bounds(s,days):
    tz=ZoneInfo("Europe/Zurich" if s.endswith(".SW") else "Europe/Madrid" if s in providers.EU else "America/New_York")
    today=datetime.now(tz).date()
    start,end=window.get() or (today-timedelta(days=days),today)
    return tz,start,end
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
async def chart(client,s,days):
    tz,start,end=bounds(s,days)
    currency=providers.EU.get(s,(s,None,"USD"))[2]
    response=await client.get("https://query1.finance.yahoo.com/v8/finance/chart/"+s,params={"period1":int(datetime.combine(start,datetime.min.time(),tz).timestamp()),"period2":int(datetime.combine(end,datetime.min.time(),tz).timestamp()),"interval":"1d"},headers={"User-Agent":"Mozilla/5.0","Accept":"application/json"})
    response.raise_for_status()
    a=response.json()["chart"]["result"][0]
    if a["meta"]["symbol"]!=s or a["meta"]["currency"]!=currency:return []
    return [r for t,p in zip(a["timestamp"],a["indicators"]["quote"][0]["close"]) if p is not None and (r:=valid(s,datetime.fromtimestamp(t,tz).date(),p,currency,"Yahoo Chart Daily",days))]
async def twelve(client,s,days):
    key=os.getenv("TWELVE_DATA_API_KEY")
    if not key:return []
    _,start,end=bounds(s,days)
    symbol,exchange,currency=providers.EU.get(s,(s,None,"USD"))
    params={"symbol":symbol,"interval":"1day","start_date":start.isoformat(),"end_date":(end-timedelta(days=1)).isoformat(),"outputsize":100,"apikey":key}
    if exchange:params["exchange"]={"BME":"BME","SIX":"SIX"}[exchange]
    response=await client.get("https://api.twelvedata.com/time_series",params=params)
    response.raise_for_status();a=response.json()
    if a.get("status")=="error":raise ValueError("Twelve Data code "+str(a.get("code")))
    if a.get("meta",{}).get("currency")!=currency or a.get("meta",{}).get("symbol")!=symbol:return []
    return [r for b in a.get("values",[]) if (r:=valid(s,datetime.fromisoformat(b["datetime"]).date(),b["close"],currency,"Twelve Data Daily",days))]
async def alpha(client,s,days):
    key=os.getenv("ALPHA_VANTAGE_API_KEY")
    if not key or s in providers.EU:return []
    response=await client.get("https://www.alphavantage.co/query",params={"function":"TIME_SERIES_DAILY","symbol":s,"outputsize":"compact","apikey":key})
    response.raise_for_status();a=response.json()
    if "Time Series (Daily)" not in a:raise ValueError("Alpha Vantage history unavailable or quota")
    if a.get("Meta Data",{}).get("2. Symbol")!=s:return []
    return [r for d,b in a["Time Series (Daily)"].items() if (r:=valid(s,datetime.fromisoformat(d).date(),b["4. close"],"USD","Alpha Vantage Daily",days))]
async def fmp(client,s,days):
    key=os.getenv("FMP_API_KEY")
    if not key or s in providers.EU:return []
    _,start,end=bounds(s,days)
    response=await client.get("https://financialmodelingprep.com/stable/historical-price-eod/full",params={"symbol":s,"from":start.isoformat(),"to":(end-timedelta(days=1)).isoformat(),"apikey":key})
    response.raise_for_status();a=response.json()
    if not isinstance(a,list):raise ValueError("FMP history unavailable")
    return [r for b in a if b.get("symbol")==s and (r:=valid(s,datetime.fromisoformat(b["date"]).date(),b["close"],"USD","FMP Daily",days))]
async def marketstack(client,s,days,db=None):
    key=os.getenv("MARKETSTACK_API_KEY")
    if not key or s in providers.EU:return []
    _,start,end=bounds(s,days)
    from . import marketstack_budget
    if db is None or not marketstack_budget.reserve(db,1):return []
    response=await client.get("https://api.marketstack.com/v2/eod",params={"access_key":key,"symbols":s,"date_from":start.isoformat(),"date_to":(end-timedelta(days=1)).isoformat(),"limit":1000})
    response.raise_for_status()
    return [r for b in response.json()["data"] if b.get("symbol")==s and b.get("exchange") in ("XNAS","XNYS","ARCX","XASE") and (r:=valid(s,datetime.fromisoformat(b["date"]).date(),b["close"],"USD","Marketstack Daily",days))]
def saved(c,s,days):
    setup(c)
    tz,start,end=bounds(s,days)
    result={}
    for row in c.execute("SELECT symbol,ts,price,currency,source FROM daily_history WHERE symbol=? AND ts>=? ORDER BY ts,rowid",(s,int(datetime.combine(start,datetime.min.time(),tz).timestamp()))):
        day=datetime.fromtimestamp(row[1],tz).date()
        if start<=day<end and math.isfinite(row[2]) and row[2]>0 and row[3]==providers.EU.get(s,(s,None,"USD"))[2]:result.setdefault(day,tuple(row))
    return list(result.values())
def gaps(s,days,rows):
    tz,start,end=bounds(s,days)
    existing={datetime.fromtimestamp(r[1],tz).date() for r in rows}
    missing=[start+timedelta(days=i) for i in range((end-start).days) if (start+timedelta(days=i)).weekday()<5 and start+timedelta(days=i) not in existing]
    return missing
def ample(rows,days):
    return len(rows)>=int(days*.60) and max(r[1] for r in rows)-min(r[1] for r in rows)>=(days-7)*86400 if rows else False
def persist(db,rows):
    # Retry only transient SQLite lock errors, outside the event loop.
    for attempt in range(6):
        try:
            with closing(db()) as c:
                c.execute("PRAGMA busy_timeout=30000")
                with c:
                    setup(c)
                    before=c.total_changes
                    c.executemany("INSERT INTO daily_history(symbol,ts,price,currency,source) SELECT ?,?,?,?,? WHERE NOT EXISTS (SELECT 1 FROM daily_history WHERE symbol=? AND ts=? AND currency=?)",[(*r,r[0],r[1],r[3]) for r in rows])
                return c.total_changes-before
        except sqlite3.OperationalError as e:
            if not any(x in str(e).lower() for x in ("locked","busy")) or attempt==5:raise
            time.sleep(min(2**attempt,10))
def read_saved(db,s,days):
    with closing(db()) as c:return saved(c,s,days)
from .event_logs import record
async def run(db,symbols,days):
    async with lock:
        state.update(running=True,days=days,total=len(symbols),processed=0,results=[],error=None)
        try:
            async with httpx.AsyncClient(timeout=20) as client:
                for s in symbols:
                    attempts=[];count=0
                    best=await asyncio.to_thread(read_saved,db,s,days)
                    for label,fetch in (("Marketstack",lambda:marketstack(client,s,days,db)),("Alpaca",lambda:alpaca(client,s,days)),("Twelve Data",lambda:twelve(client,s,days)),("EODHD",lambda:eodhd(client,s,days)),("FMP",lambda:fmp(client,s,days)),("Alpha Vantage",lambda:alpha(client,s,days)),("Yahoo Chart",lambda:chart(client,s,days)),("Yahoo",lambda:yahoo(s,days))):
                        missing=gaps(s,days,best)
                        if not missing:break
                        token=window.set((min(missing),max(missing)+timedelta(days=1)))
                        try:
                            rows=await fetch()
                            rows=[r for r in rows if datetime.fromtimestamp(r[1],bounds(s,days)[0]).date() in missing]
                            window.reset(token);token=None
                            if rows:
                                try:
                                    stored=await asyncio.to_thread(persist,db,rows)
                                    count+=stored
                                except sqlite3.Error as e:
                                    attempts.append({"source":label,"rows":len(rows),"stored":0,"error":"SQLite: "+str(e)})
                                    continue
                                best=await asyncio.to_thread(read_saved,db,s,days)
                            attempts.append({"source":label,"rows":len(rows),"stored":stored if rows else 0})
                        except Exception as e:
                            attempts.append({"source":label,"error":"HTTP "+str(e.response.status_code) if isinstance(e,httpx.HTTPStatusError) else str(e) if isinstance(e,sqlite3.Error) else type(e).__name__})
                            logging.warning("Daily import failed: %s %s",s,label)
                        finally:
                            if token is not None:window.reset(token)
                    for attempt in attempts:
                        record(db,"Carga histórica",attempt["source"],"error" if attempt.get("error") else "ok" if attempt.get("rows") else "sin datos",attempt.get("error") and ("Error de persistencia" if attempt["error"].startswith("SQLite:") else attempt["error"][:120]),f"{s} · {days} días · {attempt.get('stored',0)} guardados")
                    state["results"].append({"symbol":s,"stored":count,"sessions":len(best),"source":best[0][4] if best else None,"attempts":attempts,"coverage":"ample" if ample(best,days) else "partial" if best else "missing"})
                    state["processed"]+=1
        except Exception as e:state["error"]=str(e) if isinstance(e,sqlite3.Error) else type(e).__name__;logging.exception("Historical import")
        finally:
            state["running"]=False
            record(db,"Carga histórica","Importador","error" if state["error"] else "ok","Error de importación" if state["error"] else None,f"{days} días · {state['processed']} activos procesados")
