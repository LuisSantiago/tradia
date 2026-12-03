import os,time,json,logging,math
from datetime import datetime,timezone
from contextlib import closing
import httpx
from . import public_sources

EU={"IBE.MC":("IBE","BME","EUR"),"ELE.MC":("ELE","BME","EUR"),"REP.MC":("REP","BME","EUR"),"NESN.SW":("NESN","SIX","CHF")}
cooldown={}
request_status={}

def setup(c):
    c.execute("CREATE TABLE IF NOT EXISTS quotes_cache(symbol TEXT PRIMARY KEY, payload TEXT NOT NULL, ts INTEGER NOT NULL)")
    c.execute("CREATE TABLE IF NOT EXISTS quote_history(symbol TEXT, ts INTEGER, price REAL, currency TEXT, source TEXT, previous_close REAL, PRIMARY KEY(symbol,ts,source))")
    c.execute("CREATE INDEX IF NOT EXISTS quote_history_symbol_ts ON quote_history(symbol,ts)")
def read(db):
    with closing(db()) as c,c:
        setup(c)
        return {r[0]:json.loads(r[1]) for r in c.execute("SELECT symbol,payload FROM quotes_cache")}
def stamp(q):
    try:return int(datetime.fromisoformat(q["latestTrade"]["t"].replace("Z","+00:00")).timestamp())
    except (ValueError,TypeError,KeyError):return 0
def normalize(p,t,prev,source,currency):
    return {"latestTrade":{"p":float(p),"t":datetime.fromtimestamp(int(t),timezone.utc).isoformat()},"prevDailyBar":{"c":float(prev) if prev else None},"source":source,"currency":currency}
def store_quote(c,s,q):
    try:
        t=stamp(q);p=float(q["latestTrade"]["p"])
        currency=q["currency"];source=q["source"]
        if currency!=EU.get(s,(s,None,"USD"))[2] or not math.isfinite(p) or p<=0 or not 0<t<=time.time()+5:return False
        prev=(q.get("prevDailyBar") or {}).get("c")
        if prev is not None:
            try:prev=float(prev)
            except (TypeError,ValueError):prev=None
            if prev is not None and (not math.isfinite(prev) or prev<=0):prev=None
        clean=normalize(p,t,prev,source,currency)
        if q.get("kind"):clean["kind"]=q["kind"]
        c.execute("INSERT OR REPLACE INTO quote_history VALUES(?,?,?,?,?,?)",(s,t,p,currency,source,prev))
        cur=c.execute("INSERT INTO quotes_cache VALUES(?,?,?) ON CONFLICT(symbol) DO UPDATE SET payload=excluded.payload,ts=excluded.ts WHERE excluded.ts>=quotes_cache.ts",(s,json.dumps(clean),t))
        return cur.rowcount>0
    except (ValueError,TypeError,KeyError,OverflowError):return False

async def request(client,provider,url,**kw):
    if cooldown.get(provider,0)>time.time():
        request_status[provider]="cooldown";return None
    try:
        r=await client.get(url,**kw)
        request_status[provider]="HTTP "+str(r.status_code)
        if r.status_code==429:
            cooldown[provider]=time.time()+900
            return None
        r.raise_for_status()
        return r.json()
    except (httpx.HTTPError,ValueError) as e:
        request_status[provider]="HTTP "+str(e.response.status_code) if isinstance(e,httpx.HTTPStatusError) else type(e).__name__
        cooldown[provider]=time.time()+120
        return None
async def refresh(db,symbols,force=False):
    from . import web_quotes
    from .global_history import eod_quote
    from .alerts import session
    now=int(time.time());cached=read(db);fresh={}
    def log(s,source,status,start,q=None):
        with closing(db()) as c,c:
            web_quotes.setup(c);setup(c)
            if q:
                updated=store_quote(c,s,q)
                status="ok" if updated else "historical only or invalid"
            c.execute("INSERT INTO source_attempts(symbol,source,ts,status,elapsed_ms,quote_ts) VALUES(?,?,?,?,?,?)",(s,source,now,status,int((time.monotonic()-start)*1000),stamp(q) if q else None))
    def accept(s,q):
        try:return q and stamp(q)>0 and stamp(q)<=time.time()+5 and math.isfinite(float(q["latestTrade"]["p"])) and float(q["latestTrade"]["p"])>0 and q["currency"]==EU.get(s,(s,None,"USD"))[2]
        except (KeyError,TypeError,ValueError):return False
    def sufficient(s):
        q=fresh.get(s,{})
        return accept(s,q) and (now-stamp(q)<=180 or (not session(s) and stamp(q)>=stamp(cached.get(s,{})) and now-stamp(q)<=4*86400))
    async with httpx.AsyncClient(timeout=10) as client:
        key=os.getenv("ALPACA_API_KEY");secret=os.getenv("ALPACA_SECRET_KEY")
        symbols=[s for s in symbols if force or not cached.get(s) or (session(s) and now-stamp(cached.get(s,{}))>180) or (not session(s) and now-stamp(cached.get(s,{}))>4*86400)]
        us=[s for s in symbols if s not in EU]
        if key and secret and us:
            start=time.monotonic()
            data=await request(client,"alpaca","https://data.alpaca.markets/v2/stocks/snapshots",params={"symbols":",".join(us),"feed":"iex"},headers={"APCA-API-KEY-ID":key,"APCA-API-SECRET-KEY":secret})
            for s in us:
                q=(data or {}).get(s) if isinstance(data,dict) else None
                q={**q,"source":"Alpaca IEX","currency":"USD"} if isinstance(q,dict) else None
                if accept(s,q):fresh[s]=q;log(s,"Alpaca IEX","ok",start,q)
                else:log(s,"Alpaca IEX",request_status.get("alpaca","unavailable")+" / no valid quote",start)
        missing=[s for s in symbols if not sufficient(s) and (force or now-stamp(cached.get(s,{}))>180)]
        missing.sort(key=lambda s:stamp(cached.get(s,{})))
        for s in [s for s in missing if force or cooldown.get("symbol:"+s,0)<=now][:len(missing) if force else 4]:
            cooldown["symbol:"+s]=now+300
            ticker,exchange,currency=EU.get(s,(s,None,"USD"))
            for provider,keyname in (("marketstack","MARKETSTACK_API_KEY"),("twelve","TWELVE_DATA_API_KEY"),("finnhub","FINNHUB_API_KEY"),("eodhd","EODHD_API_KEY"),("fmp","FMP_API_KEY")):
                if sufficient(s):break
                key=os.getenv(keyname)
                if not key or (s in EU and provider in ("finnhub","fmp","marketstack")):continue
                if provider=="marketstack" and not session(s):continue
                start=time.monotonic();candidate=None;status="no valid quote"
                try:
                    if provider=="twelve":
                        params={"symbol":ticker,"apikey":key}
                        if exchange:params["exchange"]=exchange
                        q=await request(client,provider,"https://api.twelvedata.com/quote",params=params)
                        if q and str(q.get("code"))=="429":cooldown[provider]=now+900
                        if q.get("currency")!=currency or q.get("symbol")!=ticker:raise ValueError("identity mismatch")
                        candidate=normalize(q["close"],q["timestamp"],q.get("previous_close"),"Twelve Data",currency)
                    elif provider=="finnhub":
                        q=await request(client,provider,"https://finnhub.io/api/v1/quote",params={"symbol":s,"token":key})
                        candidate=normalize(q["c"],q["t"],q["pc"],"Finnhub",currency)
                    elif provider=="eodhd":candidate=await eod_quote(client,s)
                    else:
                        if web_quotes.cooldowns.get(provider,0)>now:raise ValueError("cooldown")
                        p,t,prev=await web_quotes.extra_api(client,s,currency,provider,db)
                        candidate=normalize(p,t,prev,provider,currency)
                except httpx.HTTPStatusError as e:
                    status="HTTP "+str(e.response.status_code)
                    if e.response.status_code in (401,403,429):web_quotes.cooldowns[provider]=now+900
                except Exception as e:status=str(e) if isinstance(e,ValueError) and str(e).startswith("Marketstack:") else request_status.get(provider,"")+" / "+type(e).__name__
                if accept(s,candidate):
                    log(s,provider,"ok",start,candidate)
                    if stamp(candidate)>=stamp(fresh.get(s,{})):fresh[s]=candidate
                else:log(s,provider,status,start)
            if not sufficient(s) and os.getenv("ENABLE_PUBLIC_SCRAPING","true").lower()=="true":
                await web_quotes.recover(db,s,currency,api_only=False,scrape_only=True)
    return read(db)

async def refresh_marketstack_manual(db,symbols):
    from . import event_logs,marketstack_budget,history_import
    from datetime import time as clock
    from zoneinfo import ZoneInfo
    start=time.monotonic()
    result={"status":"updated","total":len(symbols),"received":0,"updated":0,"failed":0,"skipped":0}
    seen=set()
    async with httpx.AsyncClient(timeout=45) as client:
        for group in ([(s,s,"USD") for s in symbols if s not in EU],[(s,EU[s][0],EU[s][2]) for s in symbols if s in EU]):
            if not group:continue
            for offset in range(0,len(group),100):
                batch=group[offset:offset+100]
                began=time.monotonic()
                error=None;data=[]
                if not marketstack_budget.reserve(db,len(batch)):
                    error="Límite mensual alcanzado"
                else:
                    try:
                        response=await client.get("https://api.marketstack.com/v2/eod/latest",params={"access_key":os.getenv("MARKETSTACK_API_KEY"),"symbols":",".join(x[1] for x in batch),"limit":1000})
                        response.raise_for_status()
                        data=response.json()["data"]
                        if not isinstance(data,list):raise ValueError("Invalid data")
                    except httpx.HTTPStatusError as e:error="HTTP "+str(e.response.status_code)
                    except Exception as e:error=type(e).__name__
                for s,ticker,currency in batch:
                    status="error";reason=error
                    try:
                        allowed={"XNAS","XNYS","ARCX","XASE"} if s not in EU else {"XMAD"} if currency=="EUR" else {"XSWX"}
                        rows=[a for a in data if a.get("symbol")==ticker and a.get("exchange") in allowed and a.get("price_currency")==currency]
                        if rows:
                            a=max(rows,key=lambda a:a["date"])
                            day=datetime.fromisoformat(a["date"]).date()
                            zone=ZoneInfo("America/New_York" if s not in EU else "Europe/Madrid" if currency=="EUR" else "Europe/Zurich")
                            t=int(datetime.combine(day,clock(16 if s not in EU else 17,0 if s not in EU else 30),zone).timestamp())
                            p=float(a["close"])
                            if not math.isfinite(p) or p<=0 or t>time.time():raise ValueError("Invalid close")
                            q=normalize(p,t,None,"Marketstack EOD",currency);q["kind"]="eod"
                            with closing(db()) as c,c:
                                setup(c);history_import.setup(c)
                                updated=store_quote(c,s,q)
                                c.execute("INSERT INTO daily_history(symbol,ts,price,currency,source) SELECT ?,?,?,?,? WHERE NOT EXISTS (SELECT 1 FROM daily_history WHERE symbol=? AND ts=? AND currency=?)",(s,t,p,currency,"Marketstack EOD",s,t,currency))
                            seen.add(s);result["received"]+=1;result["updated"]+=int(updated)
                            status="ok" if updated else "historical only";reason=None
                        else:reason=reason or "Sin cierre válido para mercado y moneda"
                    except Exception as e:reason=type(e).__name__
                    if status=="error":
                        if reason=="Límite mensual alcanzado":status="aplazada";result["skipped"]+=1
                        else:result["failed"]+=1
                    event_logs.record(db,"Carga de datos","Marketstack EOD",status,reason,s,int((time.monotonic()-began)*1000))
    missing=[s for s in symbols if s not in seen]
    if missing:
        try:await refresh(db,missing,force=True)
        except Exception as e:event_logs.record(db,"Carga de datos","Alternativos","error",type(e).__name__)
    cached=read(db)
    result["available"]=sum(bool(cached.get(s)) for s in symbols)
    event_logs.record(db,"Carga de datos","Marketstack EOD","error" if result["failed"] else "ok",None,f"{result['received']} cierres recibidos · {result['available']}/{len(symbols)} con datos",int((time.monotonic()-start)*1000))
    return result
