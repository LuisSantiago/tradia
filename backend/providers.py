import os,time,json,logging
from datetime import datetime,timezone
from contextlib import closing
import httpx
from . import public_sources

EU={"IBE.MC":("IBE","BME","EUR"),"ELE.MC":("ELE","BME","EUR"),"REP.MC":("REP","BME","EUR"),"NESN.SW":("NESN","SIX","CHF")}
cooldown={}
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
async def request(client,provider,url,**kw):
    if cooldown.get(provider,0)>time.time():return None
    try:
        r=await client.get(url,**kw)
        if r.status_code==429:
            cooldown[provider]=time.time()+900
            return None
        r.raise_for_status()
        return r.json()
    except (httpx.HTTPError,ValueError):
        cooldown[provider]=time.time()+120
        return None
async def refresh(db,symbols):
    now=int(time.time()); cached=read(db); fresh={}
    async with httpx.AsyncClient(timeout=10) as client:
        key=os.getenv("ALPACA_API_KEY"); secret=os.getenv("ALPACA_SECRET_KEY")
        if key and secret:
            data=await request(client,"alpaca","https://data.alpaca.markets/v2/stocks/snapshots",params={"symbols":",".join(s for s in symbols if s not in EU),"feed":"iex"},headers={"APCA-API-KEY-ID":key,"APCA-API-SECRET-KEY":secret})
            for s,q in (data or {}).items():
                if isinstance(q,dict) and stamp(q)>0:
                    fresh[s]={**q,"source":"Alpaca IEX","currency":"USD"}
        missing=[s for s in symbols if now-max(stamp(fresh.get(s,{})),stamp(cached.get(s,{})))>180]
        # Bound fallback requests: rotate across symbols, at most four per minute.
        missing.sort(key=lambda s:(cooldown.get("symbol:"+s,0)>now,stamp(cached.get(s,{}))))
        for s in missing[:4]:
            cooldown["symbol:"+s]=now+300
            td=os.getenv("TWELVE_DATA_API_KEY")
            if td:
                ticker,exchange,currency=EU.get(s,(s,None,"USD"))
                params={"symbol":ticker,"apikey":td}
                if exchange:params["exchange"]=exchange
                q=await request(client,"twelve","https://api.twelvedata.com/quote",params=params)
                if q and q.get("code")==429:cooldown["twelve"]=now+900
                try:
                    candidate=normalize(q["close"],q["timestamp"],q.get("previous_close"),"Twelve Data",currency)
                    if stamp(candidate)>stamp(fresh.get(s,{})):fresh[s]=candidate
                except (KeyError,TypeError,ValueError):pass
            if s not in EU and now-stamp(fresh.get(s,{}))>180 and os.getenv("FINNHUB_API_KEY"):
                q=await request(client,"finnhub","https://finnhub.io/api/v1/quote",params={"symbol":s,"token":os.getenv("FINNHUB_API_KEY")})
                try:
                    candidate=normalize(q["c"],q["t"],q["pc"],"Finnhub","USD")
                    if stamp(candidate)>stamp(fresh.get(s,{})):fresh[s]=candidate
                except (KeyError,TypeError,ValueError):pass
            if now-max(stamp(fresh.get(s,{})),stamp(cached.get(s,{})))>180:
                from .global_history import eod_quote
                candidate=await eod_quote(client,s)
                if candidate and stamp(candidate)>stamp(fresh.get(s,{})):fresh[s]=candidate
            if os.getenv("ENABLE_PUBLIC_SCRAPING","true").lower()=="true" and now-max(stamp(fresh.get(s,{})),stamp(cached.get(s,{})))>180 and cooldown.get("scrape",0)<=now and cooldown.get("scrape:"+s,0)<=now:
                cooldown["scrape:"+s]=now+300
                try:
                    currency=EU.get(s,(s,None,"USD"))[2]
                    p,t,prev=await public_sources.scrape(client,s,currency)
                    candidate=normalize(p,t,prev,"Yahoo Finance (web)",currency)
                    if t>stamp(fresh.get(s,{})):fresh[s]=candidate
                except httpx.HTTPStatusError:
                    cooldown["scrape"]=now+1800
                except (httpx.HTTPError,ValueError,KeyError,OverflowError):pass
    with closing(db()) as c,c:
        setup(c)
        for s,q in fresh.items():
            t=stamp(q)
            if 0<t<=now+30 and t>=stamp(cached.get(s,{})):
                c.execute("INSERT INTO quotes_cache VALUES(?,?,?) ON CONFLICT(symbol) DO UPDATE SET payload=excluded.payload,ts=excluded.ts WHERE excluded.ts>=quotes_cache.ts",(s,json.dumps(q),t))
                c.execute("INSERT OR IGNORE INTO quote_history VALUES(?,?,?,?,?,?)",(s,t,q["latestTrade"]["p"],q.get("currency","USD"),q.get("source","unknown"),(q.get("prevDailyBar") or {}).get("c")))
    from . import web_quotes
    if os.getenv("ENABLE_PUBLIC_SCRAPING","true").lower()=="true":
        latest=read(db)
        from .alerts import session
        candidates=[s for s in symbols if (session(s) or not latest.get(s)) and now-stamp(latest.get(s,{}))>180 and cooldown.get("extra:"+s,0)<=now]
        for s in candidates[:2]:
            cooldown["extra:"+s]=now+300
            await web_quotes.recover(db,s,EU.get(s,(s,None,"USD"))[2])
    return read(db)
