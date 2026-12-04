import os,time,math,csv,io,asyncio
from datetime import datetime,timezone
from contextlib import closing
import httpx
from . import public_sources

lock=asyncio.Lock()
cooldowns={}
def setup(c):
    c.execute("CREATE TABLE IF NOT EXISTS source_attempts(id INTEGER PRIMARY KEY,symbol TEXT,source TEXT,ts INTEGER,status TEXT,elapsed_ms INTEGER,quote_ts INTEGER)")
SOURCES=("nasdaq","google","yfinance","yahoo","bing","stooq","alpha_vantage","fmp","marketstack")
failures={}
def enabled(db):
    with closing(db()) as c,c:
        c.execute("CREATE TABLE IF NOT EXISTS source_settings(source TEXT PRIMARY KEY,enabled INTEGER NOT NULL)")
        saved=dict(c.execute("SELECT source,enabled FROM source_settings"))
    defaults=set(os.getenv("WEB_QUOTE_SOURCES","yahoo").lower().split(","))
    return {s for s in SOURCES if saved.get(s,s in defaults)}
def configure(db,source,value):
    with closing(db()) as c,c:
        c.execute("CREATE TABLE IF NOT EXISTS source_settings(source TEXT PRIMARY KEY,enabled INTEGER NOT NULL)")
        c.execute("INSERT OR REPLACE INTO source_settings VALUES(?,?)",(source,int(value)))
async def yahoo_library(s,currency):
    def fetch():
        import yfinance as yf
        ticker=yf.Ticker(s)
        frame=ticker.history(period="5d",interval="5m",auto_adjust=False,raise_errors=True,timeout=8)
        if ticker.history_metadata.get("currency")!=currency:raise ValueError("currency mismatch")
        row=frame["Close"].dropna()
        return float(row.iloc[-1]),int(row.index[-1].timestamp()),None
    return await asyncio.to_thread(fetch)
async def bing(client,s,currency):
    # Search snippets are not reliable quotes: require explicit structured price, currency and timestamp.
    from html.parser import HTMLParser
    import json
    class Parser(HTMLParser):
        def __init__(self):super().__init__();self.active=False;self.parts=[]
        def handle_starttag(self,tag,attrs):self.active=tag=="script" and dict(attrs).get("type")=="application/ld+json"
        def handle_data(self,data):
            if self.active:self.parts.append(data)
        def handle_endtag(self,tag):
            if tag=="script":self.active=False
    r=await client.get("https://www.bing.com/search",params={"q":s+" stock price "+currency})
    r.raise_for_status();p=Parser();p.feed(r.text)
    for part in p.parts:
        try:
            a=json.loads(part)
            if a.get("tickerSymbol")!=s or a.get("priceCurrency")!=currency:continue
            return float(a["price"]),int(datetime.fromisoformat(a["dateModified"].replace("Z","+00:00")).timestamp()),None
        except (ValueError,TypeError,KeyError,AttributeError):continue
    raise ValueError("no verified structured quote")
async def stooq(client,s,currency):
    if "." in s:raise ValueError("unsupported")
    r=await client.get("https://stooq.com/q/l/",params={"s":s.lower()+".us","f":"sd2t2ohlcv","h":"","e":"csv"})
    r.raise_for_status()
    row=next(csv.DictReader(io.StringIO(r.text)))
    if row["Symbol"].upper()!=s+".US":raise ValueError("symbol mismatch")
    from zoneinfo import ZoneInfo
    t=datetime.fromisoformat(row["Date"]+"T"+row["Time"]).replace(tzinfo=ZoneInfo("America/New_York"))
    # Stooq timestamp timezone is not verified; do not ingest as intraday quote.
    raise ValueError("timestamp timezone unverified")

async def nasdaq(client,s):
    if "." in s:raise ValueError("unsupported")
    r=await client.get("https://api.nasdaq.com/api/quote/"+s+"/info",params={"assetclass":"stocks"})
    r.raise_for_status()
    d=r.json()["data"]["primaryData"]
    from zoneinfo import ZoneInfo
    t=datetime.strptime(d["lastTradeTimestamp"],"%b %d, %Y %I:%M %p ET").replace(tzinfo=ZoneInfo("America/New_York"))
    return float(d["lastSalePrice"].replace("$","").replace(",","")),int(t.timestamp()),None
async def google(client,s):
    from html.parser import HTMLParser
    class Parser(HTMLParser):
        def __init__(self):super().__init__();self.values=[]
        def handle_starttag(self,tag,attrs):
            a=dict(attrs)
            if all(k in a for k in ("data-last-price","data-last-normal-market-timestamp","data-currency-code")):self.values.append(a)
    ticker,exchange={"IBE.MC":("IBE","BME"),"ELE.MC":("ELE","BME"),"REP.MC":("REP","BME"),"NESN.SW":("NESN","SWX")}.get(s,(s,"NASDAQ" if s in "MSFT META INTC AAPL AMD GOOGL WDC TSM TSLA TTWO STX SNDK PLTR NVDA AMZN AVGO ASML MU COST NFLX QCOM CSCO AMAT".split() else "NYSE"))
    if s=="TSM":exchange="NYSE"
    r=await client.get("https://www.google.com/finance/quote/"+ticker+":"+exchange,follow_redirects=True)
    if r.url.host!="www.google.com" or not r.url.path.startswith("/finance/quote/"):raise ValueError("redirect outside quote page")
    r.raise_for_status();p=Parser();p.feed(r.text)
    if len(p.values)!=1:raise ValueError("ambiguous quote")
    a=p.values[0]
    expected="CHF" if s.endswith(".SW") else "EUR" if s.endswith(".MC") else "USD"
    if a["data-currency-code"]!=expected:raise ValueError("currency mismatch")
    return float(a["data-last-price"]),int(a["data-last-normal-market-timestamp"]),None
async def extra_api(client,s,currency,source,db=None,manual=False):
    from . import providers
    key=os.getenv({"alpha_vantage":"ALPHA_VANTAGE_API_KEY","fmp":"FMP_API_KEY","marketstack":"MARKETSTACK_API_KEY"}[source])
    if not key or s in providers.EU:raise ValueError("not configured or unsupported market")
    if source=="alpha_vantage":
        # Daily quote lacks an intraday timestamp; never relabel it as live.
        raise ValueError("daily only")
    if source=="fmp":
        r=await client.get("https://financialmodelingprep.com/stable/quote",params={"symbol":s,"apikey":key})
        r.raise_for_status();a=r.json()[0]
        if a["symbol"]!=s:raise ValueError("symbol mismatch")
        return float(a["price"]),int(a["timestamp"]),a.get("previousClose")
    from . import marketstack_budget
    if db is None:raise ValueError("Marketstack: base de datos no disponible")
    if not (marketstack_budget.reserve(db,1) if manual else marketstack_budget.claim_quote(db,s)):
        raise ValueError("Marketstack: límite mensual alcanzado" if manual else "Marketstack: consulta aplazada por intervalo o límite mensual")
    r=await client.get("https://api.marketstack.com/v2/intraday/latest",params={"symbols":s,"access_key":key,"interval":"15min"})
    r.raise_for_status()
    payload=r.json()
    if not isinstance(payload,dict):raise ValueError("Marketstack: invalid response")
    if payload.get("error"):
        error=payload["error"]
        code=str(error.get("code","unknown")) if isinstance(error,dict) else "unknown"
        code="".join(ch for ch in code if ch.isalnum() or ch in "_-")[:80]
        raise ValueError("Marketstack: API error "+code)
    rows=payload.get("data")
    if not isinstance(rows,list) or not rows:raise ValueError("Marketstack: no intraday data")
    for a in rows:
        if not isinstance(a,dict) or a.get("symbol")!=s:continue
        date=a.get("date")
        if not isinstance(date,str):continue
        t=datetime.fromisoformat(date.replace("Z","+00:00"))
        if t.tzinfo is None:continue
        for field in ("last","close"):
            try:p=float(a.get(field))
            except (TypeError,ValueError):continue
            if math.isfinite(p) and p>0:return p,int(t.timestamp()),None
    raise ValueError("Marketstack: no valid last/close price or timestamp")

async def recover(db,s,currency,test_all=False,api_only=False,scrape_only=False,manual=False):
    from . import providers
    async with lock:
        results=[]
        async with httpx.AsyncClient(timeout=8,follow_redirects=False,headers={"User-Agent":"Tradia personal dashboard"}) as client:
            for source,fn in [(k,lambda k=k:extra_api(client,s,currency,k,db,manual=test_all)) for k in ("fmp","marketstack")]+[("nasdaq",lambda:nasdaq(client,s)),("google",lambda:google(client,s)),("yfinance",lambda:yahoo_library(s,currency)),("yahoo",lambda:public_sources.scrape(client,s,currency)),("bing",lambda:bing(client,s,currency)),("stooq",lambda:stooq(client,s,currency))]:
                is_api=source in ("fmp","marketstack","alpha_vantage")
                if (api_only and not is_api) or (scrape_only and is_api):continue
                if source not in enabled(db) or (source in ("alpha_vantage","fmp","marketstack") and not os.getenv({"alpha_vantage":"ALPHA_VANTAGE_API_KEY","fmp":"FMP_API_KEY","marketstack":"MARKETSTACK_API_KEY"}[source])) or (source=="nasdaq" and "." in s):continue
                now=int(time.time());start=time.monotonic();q=None
                if cooldowns.get(source,0)>now or (cooldowns.get((source,s),0)>now and not (manual or (source=="marketstack" and test_all))):continue
                cooldowns[source,s]=now+300
                try:
                    p,t,prev=await fn()
                    if not math.isfinite(p) or p<=0 or not 0<t<=now:raise ValueError("invalid quote")
                    q=providers.normalize(p,t,prev,source+(" (API)" if is_api else " (web)"),currency);status="ok"
                except httpx.HTTPStatusError as e:
                    status="HTTP "+str(e.response.status_code)
                    if e.response.status_code in (401,403,429):cooldowns[source]=now+1800
                except Exception as e:status="unavailable: "+(str(e) if isinstance(e,ValueError) and str(e).startswith("Marketstack:") else type(e).__name__)
                if "consulta aplazada" in status or "límite mensual alcanzado" in status:
                    results.append({"source":source,"status":"aplazada: "+status,"timestamp":None})
                    continue
                failures[source]=0 if q else failures.get(source,0)+1
                if failures[source]>=3:cooldowns[source]=now+900;failures[source]=0
                with closing(db()) as c,c:
                    setup(c);providers.setup(c)
                    c.execute("INSERT INTO source_attempts(symbol,source,ts,status,elapsed_ms,quote_ts) VALUES(?,?,?,?,?,?)",(s,source,now,status,int((time.monotonic()-start)*1000),providers.stamp(q) if q else None))
                    if q:
                        providers.store_quote(c,s,q)
                results.append({"source":source,"status":status,"timestamp":providers.stamp(q) if q else None})
                if q and not test_all and time.time()-t<=180:break
        return results
