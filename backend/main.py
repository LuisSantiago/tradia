import os, sqlite3, secrets, time, hmac
from decimal import Decimal
from datetime import date, datetime, time as day_time
from zoneinfo import ZoneInfo
from fastapi import FastAPI, Depends, HTTPException, Request
from fastapi.responses import JSONResponse, RedirectResponse
from . import accounts
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from pydantic import BaseModel, Field
from typing import Literal
import httpx
import asyncio
from contextlib import closing
from . import alerts, providers

app = FastAPI(title="Tradia", docs_url=None, redoc_url=None, openapi_url=None)
security = HTTPBasic(auto_error=False)
NAMES = {"MSFT":"Microsoft","META":"Meta Platforms","MA":"Mastercard","INTC":"Intel","IBM":"IBM","SAN":"Banco Santander (ADR)","AAPL":"Apple","AMD":"AMD","GOOGL":"Alphabet (A)","WDC":"Western Digital","V":"Visa","UBER":"Uber","TSM":"TSMC (ADR)","TSLA":"Tesla","TTWO":"Take-Two Interactive","STX":"Seagate Technology","SNDK":"SanDisk","PLTR":"Palantir Technologies","NVDA":"Nvidia","AMZN":"Amazon","AVGO":"Broadcom","ASML":"ASML (ADR)","ORCL":"Oracle","MU":"Micron Technology","JPM":"JPMorgan Chase","GS":"Goldman Sachs","BAC":"Bank of America","XOM":"ExxonMobil","CVX":"Chevron","KO":"Coca-Cola","PEP":"PepsiCo","WMT":"Walmart","COST":"Costco","NFLX":"Netflix","DIS":"Disney","QCOM":"Qualcomm","CSCO":"Cisco","AMAT":"Applied Materials","JNJ":"Johnson & Johnson","PG":"Procter & Gamble"}
WATCH_ONLY = {"IBE.MC":"Iberdrola","ELE.MC":"Endesa","REP.MC":"Repsol","NESN.SW":"Nestlé","IBEX-PENDING":"IBEX 35 EUR (Acc)","SP500-PENDING":"S&P 500 USD (Acc)","ANTHROPIC-PENDING":"Anthropic"}
NAMES.update({s:WATCH_ONLY.pop(s) for s in providers.EU})
SYMBOLS = list(NAMES)
LEGACY_SYMBOLS = "NVDA AMD AVGO INTC MU ARM TSM ASML AAPL MSFT GOOG AMZN META ORCL PLTR CRM SNOW DDOG AI PATH NOW CRWD TSLA UBER RIVN NIO NFLX DIS COIN HOOD SOFI JPM GS PYPL IONQ RGTI QBTS RKLB SMCI MARA".split()

def auth(request:Request,c:HTTPBasicCredentials=Depends(security)):
    u=accounts.identity(db,request.cookies.get("tradia_session"))
    if u:return u
    if c and os.getenv("APP_PASSWORD") and hmac.compare_digest(c.username.encode(),os.getenv("APP_USERNAME","admin").encode()) and hmac.compare_digest(c.password.encode(),os.getenv("APP_PASSWORD").encode()):return {"id":1,"email":"local-admin","role":"admin"}
    raise HTTPException(401,"Inicia sesión")
def admin(u=Depends(auth)):
    if u["role"]!="admin":raise HTTPException(403,"Solo administración")
    return u
def premium(u=Depends(auth)):
    if u["role"] not in ("admin","premium"):raise HTTPException(403,"Plan Premium")
    return u

def db():
    os.makedirs("/data", exist_ok=True)
    if os.getenv("DATABASE_URL"):
        from .database import connect
        conn=connect()
    else:
        conn = sqlite3.connect("/data/tradia.db", timeout=30)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=30000")
    conn.execute("CREATE TABLE IF NOT EXISTS trades (id INTEGER PRIMARY KEY, symbol TEXT NOT NULL, side TEXT NOT NULL, cents INTEGER NOT NULL, fee_cents INTEGER NOT NULL, price_eur TEXT NOT NULL, quantity TEXT NOT NULL, created INTEGER NOT NULL)")
    conn.commit()
    return conn

class Trade(BaseModel):
    symbol: str
    side: Literal["buy", "sell"]
    amount_eur: Decimal = Field(gt=0, max_digits=12, decimal_places=2)
    date: date

def lock_trade_writes(c):
    # Serialize portfolio mutations until validation and commit/rollback finish.
    # SQLite uses a reserved write transaction; PostgreSQL uses a transaction-scoped table lock.
    if isinstance(c, sqlite3.Connection):
        c.execute("BEGIN IMMEDIATE")
    else:
        c.execute("LOCK TABLE trades IN SHARE ROW EXCLUSIVE MODE")

def trade_rows(c,uid):
    return c.execute("SELECT * FROM trades WHERE user_id=? ORDER BY created,id",(uid,)).fetchall()

def summarize_trades(rows):
    positions={}
    for r in rows:
        p=positions.setdefault(r["symbol"],dict(quantity=Decimal(0),cost=Decimal(0),realized=Decimal(0),closed_cost=Decimal(0),bought=Decimal(0),sold=Decimal(0),open=False))
        amount=Decimal(r["cents"])/100
        fee=Decimal(r["fee_cents"])/100
        if r["side"]=="buy":
            p["bought"]+=amount+fee
            p["cost"]+=amount+fee
            p["quantity"]+=Decimal(r["quantity"])
            p["open"]=True
        else:
            if not p["open"]:raise ValueError("Venta sin compra abierta")
            q=Decimal(r["quantity"])
            if r["price_eur"]=="cash-close":
                basis=p["cost"]
                p["quantity"]=Decimal(0)
                p["open"]=False
            else:
                if p["quantity"]<=0 or q>p["quantity"]:raise ValueError("Venta histórica incompatible")
                basis=p["cost"]*q/p["quantity"]
                p["quantity"]-=q
                p["open"]=p["quantity"]>0
            p["cost"]-=basis
            p["sold"]+=amount-fee
            p["closed_cost"]+=basis
            p["realized"]+=amount-fee-basis
    return positions

@app.get("/health")
def health():
    return {"ok": True}

@app.get("/api/trades", dependencies=[Depends(auth)])
def trades(u=Depends(auth)):
    with closing(db()) as c,c:
        return [dict(r) for r in reversed(trade_rows(c,u["id"]))]

@app.post("/api/trades", dependencies=[Depends(auth)])
def trade(t: Trade,u=Depends(auth)):
    if t.symbol not in SYMBOLS and t.symbol not in LEGACY_SYMBOLS:
        raise HTTPException(400,"Empresa desconocida")
    tz=ZoneInfo("Europe/Madrid")
    if t.date>datetime.now(tz).date():raise HTTPException(400,"Fecha futura")
    created=int(datetime.combine(t.date,day_time(23,59,59),tz).timestamp())
    with closing(db()) as c,c:
        lock_trade_writes(c)
        cur=c.execute("INSERT INTO trades(symbol,side,cents,fee_cents,price_eur,quantity,created,user_id) VALUES(?,?,?,?,?,?,?,?)",(t.symbol,t.side,int(t.amount_eur*100),0,"cash-close","0",created,u["id"]))
        try:summarize_trades(trade_rows(c,u["id"]))
        except ValueError as e:raise HTTPException(400,str(e))
        return {"id":cur.lastrowid}

@app.delete("/api/trades/{trade_id}", dependencies=[Depends(auth)])
def delete_trade(trade_id:int,u=Depends(auth)):
    with closing(db()) as c,c:
        lock_trade_writes(c)
        cur=c.execute("DELETE FROM trades WHERE id=? AND user_id=?",(trade_id,u["id"]))
        if not cur.rowcount:raise HTTPException(404,"Operación no encontrada")
        try:summarize_trades(trade_rows(c,u["id"]))
        except ValueError:raise HTTPException(409,"No se puede eliminar: dejaría ventas sin compras compatibles. Elimina primero las ventas dependientes.")
        return {"ok":True}

@app.get("/api/portfolio", dependencies=[Depends(auth)])
def portfolio(u=Depends(auth)):
    with closing(db()) as c,c:
        positions=summarize_trades(trade_rows(c,u["id"]))
    return {s:{**{k:str(v) for k,v in p.items() if k not in ("open","quantity")},"quantity":"1" if p["open"] else "0","return_pct":str(p["realized"]*100/p["closed_cost"]) if p["closed_cost"] else None} for s,p in positions.items()}

@app.get("/api/quotes", dependencies=[Depends(auth)])
async def quotes():
    return {"snapshots":providers.read(db),"feed":"multi"}

@app.get("/app")
def home(request:Request):
    if not accounts.identity(db,request.cookies.get("tradia_session")):return RedirectResponse("/login",303)
    from pathlib import Path
    from fastapi.responses import HTMLResponse
    return HTMLResponse(Path(__file__).with_name("dashboard.html").read_text(encoding="utf-8"), headers={"Cache-Control":"no-store"})

@app.on_event("startup")
async def start_scanner():
    from . import live,global_history,radar
    if os.getenv("DATABASE_URL"):
        from .database import migrate
        await asyncio.to_thread(migrate)
    with closing(db()) as c,c:
        c.execute("PRAGMA journal_mode=WAL")
        from . import history_import
        history_import.setup(c)
        accounts.setup(c)
    app.state.scheduler=asyncio.create_task(scheduler.loop(db,job_actions()))
    app.state.radar=asyncio.create_task(radar.loop(db,NAMES))
    app.state.scanner = asyncio.create_task(alerts.loop(db, SYMBOLS))
    app.state.stream = asyncio.create_task(live.stream(db,SYMBOLS))
    app.state.history = asyncio.create_task(global_history.loop(db,SYMBOLS))

@app.on_event("shutdown")
async def stop_scanner():
    tasks=[app.state.scanner,app.state.stream,app.state.history,app.state.radar,app.state.scheduler]
    if getattr(app.state,"manual_history",None):tasks.append(app.state.manual_history)
    for task in tasks:task.cancel()
    await asyncio.gather(*tasks,return_exceptions=True)

@app.get("/api/alerts", dependencies=[Depends(premium)])
def list_alerts(after: int = 0):
    with closing(db()) as c, c:
        alerts.setup(c)
        return [dict(r) for r in c.execute("SELECT * FROM alerts WHERE id>? ORDER BY id LIMIT 200",(after,))]

@app.get("/api/fx", dependencies=[Depends(auth)])
async def fx():
    with closing(db()) as c,c:
        c.execute("CREATE TABLE IF NOT EXISTS fx_history(date TEXT PRIMARY KEY, rate REAL, fetched INTEGER)")
        old=c.execute("SELECT date,rate,fetched FROM fx_history ORDER BY fetched DESC LIMIT 1").fetchone()
    if old and time.time()-old[2]<3600:return {"usd_eur":old[1],"date":old[0]}
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            r=await client.get("https://api.frankfurter.dev/v1/latest",params={"base":"USD","symbols":"EUR"})
            r.raise_for_status()
            data=r.json()
            with closing(db()) as c,c:
                c.execute("INSERT OR REPLACE INTO fx_history VALUES(?,?,?)",(data["date"],data["rates"]["EUR"],int(time.time())))
            return {"usd_eur":data["rates"]["EUR"],"date":data["date"]}
    except (httpx.HTTPError, KeyError, ValueError):
        if old:return {"usd_eur":old[1],"date":old[0],"stale":True}
        raise HTTPException(502,"FX unavailable")

@app.get("/api/instruments", dependencies=[Depends(auth)])
def instruments():
    return {"active":NAMES,"watch_only":WATCH_ONLY,"legacy":LEGACY_SYMBOLS}

@app.get("/api/reviews", dependencies=[Depends(premium)])
def reviews():
    with closing(db()) as c,c:
        c.execute("CREATE TABLE IF NOT EXISTS reviews(symbol TEXT PRIMARY KEY, created INTEGER, message TEXT)")
        return [dict(r) for r in c.execute("SELECT * FROM reviews ORDER BY created DESC,symbol")]


@app.get("/api/history/{symbol}", dependencies=[Depends(auth)])
def quote_history(symbol: str, days: int = 1):
    if symbol not in SYMBOLS or days not in (1,7,30,90):
        raise HTTPException(400,"Invalid instrument or period")
    with closing(db()) as c,c:
        providers.setup(c)
        if days>=30:
            from . import history_import
            history_import.setup(c)
            daily=[dict(r) for r in c.execute("SELECT symbol,ts,price,currency,source FROM daily_history WHERE symbol=? AND ts>=? ORDER BY ts",(symbol,int(time.time())-(days+1)*86400))]
            if daily:
                groups={}
                for r in daily:groups.setdefault((r["source"],r["currency"]),[]).append(r)
                return max(groups.values(),key=lambda x:len(x))
        # Downsample to at most one observation per interval, keeping real timestamps.
        interval=max(60,days*86400//1200)
        return [dict(r) for r in c.execute("""SELECT symbol,ts,price,currency,source FROM quote_history
          WHERE symbol=? AND ts>=? AND rowid IN (SELECT MAX(rowid) FROM quote_history WHERE symbol=? AND ts>=? GROUP BY ts/?)
          ORDER BY ts""",(symbol,int(time.time())-days*86400,symbol,int(time.time())-days*86400,interval))]

@app.get("/api/analysis/{symbol}", dependencies=[Depends(premium)])
def risk_analysis(symbol: str):
    if symbol not in SYMBOLS:raise HTTPException(404,"Unknown instrument")
    from .analysis import assess
    with closing(db()) as c,c:
        providers.setup(c)
        return assess(c,symbol)

@app.post("/api/ai/analyze", dependencies=[Depends(admin)])
async def ai_analyze():
    from . import ai
    try:
        symbols=active_symbols()
        if market_lock.locked():raise HTTPException(409,"Ya hay una actualización de mercado en curso")
        async with market_lock:
            if os.getenv("MARKETSTACK_API_KEY"):
                await providers.refresh_marketstack_manual(db,symbols)
            else:
                await providers.refresh(db,symbols,force=True)
        from . import simple_home,history_import
        names={s:NAMES[s] for s in symbols}
        home=simple_home.home(db,names)
        covered={p["symbol"] for p in home["projections"]}
        missing=[s for s in symbols if s not in covered]
        if missing:
            await history_import.run(db,missing,30)
        return await ai.analyze(db,names)
    except ValueError as e:raise HTTPException(400,str(e))
    except httpx.HTTPError:raise HTTPException(502,"Error del proveedor de IA; revisa clave, saldo y modelo")

@app.get("/api/ai/reports", dependencies=[Depends(premium)])
def ai_reports():
    from . import ai
    with closing(db()) as c,c:
        ai.setup(c)
        return [dict(r) for r in c.execute("SELECT id,created,model,report FROM ai_reports ORDER BY id DESC LIMIT 20")]

@app.post("/api/history/import", dependencies=[Depends(admin)])
async def import_history(days: int=7):
    from .backfill import import_history
    if days not in (7,30,90):raise HTTPException(400,"Periodo inválido")
    try:return await import_history(db,SYMBOLS,days)
    except ValueError as e:raise HTTPException(400,str(e))
    except httpx.HTTPError:raise HTTPException(502,"No se pudo completar la importación")

@app.get("/api/backtest/{symbol}", dependencies=[Depends(premium)])
def backtest(symbol:str):
    from .backtest import evaluate
    if symbol not in SYMBOLS:raise HTTPException(404,"Unknown instrument")
    with closing(db()) as c,c:
        providers.setup(c)
        return evaluate(c,symbol)

@app.get("/api/sparklines", dependencies=[Depends(auth)])
def sparklines(period: Literal["auto","today","previous","7d","30d","90d"]="auto"):
    from datetime import datetime
    from zoneinfo import ZoneInfo
    from collections import defaultdict
    now=int(time.time())
    output={}
    with closing(db()) as c,c:
        providers.setup(c)
        from . import history_import
        history_import.setup(c)
        requested=period
        for s in SYMBOLS:
            period=("today" if alerts.session(s) else "7d") if requested=="auto" else requested
            if period in ("7d","30d","90d"):
                daily=history_import.saved(c,s,int(period[:-1]))
                if len(daily)>=2:
                    output[s]={"points":[[x[1],x[2]] for x in daily],"date":str(datetime.fromtimestamp(daily[-1][1],history_import.bounds(s,7)[0]).date()),"open":alerts.session(s),"currency":daily[-1][3],"source":daily[-1][4],"daily":True,"period":period}
                    continue
            zone=ZoneInfo("Europe/Zurich" if s.endswith(".SW") else "Europe/Madrid" if s.endswith(".MC") else "America/New_York")
            today=datetime.fromtimestamp(now,zone).date()
            rows=c.execute("SELECT ts,price,currency,source FROM quote_history WHERE symbol=? AND ts>=? ORDER BY ts",(s,now-92*86400 if period=="90d" else now-32*86400 if period=="30d" else now-9*86400)).fetchall()
            groups=defaultdict(list)
            for ts,p,cur,source in rows:
                d=datetime.fromtimestamp(ts,zone);m=d.hour*60+d.minute
                if d.weekday()<5 and (540<=m<1050 if s in providers.EU else 570<=m<960) and p>0:
                    groups[d.date()].append((ts,p,cur,source))
            dates=sorted(groups)
            chosen=[today] if period=="today" else [d for d in dates if d<today][-1:] if period=="previous" else dates[-(7 if period=="7d" else 90 if period=="90d" else 30):]
            selected=[x for d in chosen for x in groups.get(d,[])]
            buckets={}
            if selected:
                currency=selected[-1][2]
                for ts,p,cur,source in selected:
                    if cur==currency:buckets[ts//(300 if period in ("today","previous") else 3600)]=(ts,p)
            output[s]={"points":list(buckets.values()),"date":str(chosen[-1]) if chosen else None,"open":alerts.session(s),"currency":selected[-1][2] if selected else None,"period":period}
    return output

@app.get("/api/news/{symbol}", dependencies=[Depends(auth)])
async def company_news(symbol: str, force: bool=False):
    from . import public_sources
    import json
    if symbol not in NAMES:raise HTTPException(404,"Unknown instrument")
    with closing(db()) as c,c:
        c.execute("CREATE TABLE IF NOT EXISTS news_cache(symbol TEXT PRIMARY KEY, ts INTEGER, payload TEXT)")
        cached=c.execute("SELECT ts,payload FROM news_cache WHERE symbol=?",(symbol,)).fetchone()
    if cached and time.time()-cached[0]<(60 if force else 900):return {"items":json.loads(cached[1]),"cached":True}
    try:items=await public_sources.news(symbol,NAMES[symbol])
    except Exception:
        if cached:return {"items":json.loads(cached[1]),"stale":True}
        raise HTTPException(502,"Noticias no disponibles")
    with closing(db()) as c,c:
        c.execute("INSERT OR REPLACE INTO news_cache VALUES(?,?,?)",(symbol,int(time.time()),json.dumps(items)))
        c.execute("CREATE TABLE IF NOT EXISTS news_history(symbol TEXT, url TEXT, payload TEXT, fetched INTEGER, PRIMARY KEY(symbol,url))")
        c.executemany("INSERT OR IGNORE INTO news_history VALUES(?,?,?,?)",[(symbol,x["url"],json.dumps(x),int(time.time())) for x in items])
    return {"items":items}

market_lock=asyncio.Lock()
@app.post("/api/market/refresh", dependencies=[Depends(admin)])
async def refresh_market():
    from . import event_logs
    if market_lock.locked():return {"status":"busy"}
    async with market_lock:
        if os.getenv("MARKETSTACK_API_KEY"):
            return await providers.refresh_marketstack_manual(db,active_symbols())
        start=time.monotonic()
        try:
            q=await providers.refresh(db,active_symbols(),force=True)
            result={"status":"updated","fresh":sum(0<=time.time()-providers.stamp(x)<=180 for x in q.values()),"total":len(SYMBOLS)}
            event_logs.record(db,"Carga de datos","Automático","ok",detail=f"{result['fresh']} cotizaciones recientes",elapsed_ms=int((time.monotonic()-start)*1000))
            return result
        except Exception as e:
            event_logs.record(db,"Carga de datos","Automático","error",type(e).__name__,elapsed_ms=int((time.monotonic()-start)*1000))
            raise

@app.post("/api/scrape/{symbol}", dependencies=[Depends(admin)])
async def scrape_symbol(symbol:str,test_all:bool=False):
    from . import web_quotes
    if symbol not in NAMES:raise HTTPException(404,"Activo desconocido")
    currency=providers.EU.get(symbol,(symbol,None,"USD"))[2]
    attempts=await web_quotes.recover(db,symbol,currency,test_all=test_all)
    q=providers.read(db).get(symbol,{})
    return {"attempts":attempts,"quote":q,"fresh":0<=time.time()-providers.stamp(q)<=180}

@app.get("/api/sources", dependencies=[Depends(admin)])
def source_status():
    from . import web_quotes
    with closing(db()) as c,c:
        web_quotes.setup(c)
        return {"enabled":sorted(web_quotes.enabled(db)),"sources":list(web_quotes.SOURCES),"stats":[dict(r) for r in c.execute("SELECT source,COUNT(*) AS total,SUM(status='ok') AS successes,AVG(elapsed_ms) AS avg_ms,MAX(ts) AS last_attempt,MAX(quote_ts) AS last_quote FROM source_attempts GROUP BY source")],"cooldowns":{s:web_quotes.cooldowns.get(s,0) for s in web_quotes.SOURCES},"attempts":[dict(r) for r in c.execute("SELECT * FROM source_attempts ORDER BY id DESC LIMIT 100")]}

from fastapi import WebSocket, WebSocketDisconnect
import base64
@app.websocket("/ws/quotes")
async def quote_socket(ws:WebSocket):
    from . import live
    expected=os.getenv("APP_USERNAME","admin")+":"+os.getenv("APP_PASSWORD","")
    supplied=ws.headers.get("authorization","")
    if not accounts.identity(db,ws.cookies.get("tradia_session")):
        await ws.close(code=1008);return
    await ws.accept()
    try:
        last=None
        while True:
            payload={"snapshots":providers.read(db),"stream":live.state}
            if payload!=last:
                await ws.send_json(payload)
                import copy
                last=copy.deepcopy(payload)
            await asyncio.sleep(5)
    except (WebSocketDisconnect,RuntimeError):pass

@app.get("/api/stream",dependencies=[Depends(admin)])
def stream_status():
    from . import live
    return live.state

@app.put("/api/sources/{source}",dependencies=[Depends(admin)])
def set_source(source:str,enabled:bool):
    from . import web_quotes
    if source not in web_quotes.SOURCES:raise HTTPException(404,"Fuente desconocida")
    web_quotes.configure(db,source,enabled)
    return {"source":source,"enabled":enabled}

from fastapi import Request
from datetime import datetime
import math,json

@app.post("/webhooks/tradingview/{token}")
async def tradingview_webhook(token:str,request:Request):
    expected=os.getenv("TRADINGVIEW_WEBHOOK_TOKEN","")
    if len(expected)<32 or not hmac.compare_digest(token.encode(),expected.encode()):
        raise HTTPException(404,"Not found")
    raw=bytearray()
    async for chunk in request.stream():
        raw.extend(chunk)
        if len(raw)>4096:raise HTTPException(413,"Payload too large")
    try:
        a=json.loads(raw)
        ticker=str(a["ticker"]).upper()
        exchange=str(a["exchange"]).upper()
        symbol={"BME:IBE":"IBE.MC","BME:ELE":"ELE.MC","BME:REP":"REP.MC","SIX:NESN":"NESN.SW","SWX:NESN":"NESN.SW"}.get(exchange+":"+ticker,ticker)
        if symbol not in SYMBOLS:raise ValueError()
        if symbol in providers.EU:
            if exchange+":"+ticker not in ("BME:IBE","BME:ELE","BME:REP","SIX:NESN","SWX:NESN"):raise ValueError()
        elif exchange not in ("NASDAQ","NYSE","AMEX","NYSEARCA","CBOE","BATS"):raise ValueError()
        currency=providers.EU.get(symbol,(symbol,None,"USD"))[2]
        if a["currency"]!=currency:raise ValueError()
        p=float(a["price"])
        dt=datetime.fromisoformat(a["time"].replace("Z","+00:00"))
        if dt.tzinfo is None:raise ValueError()
        t=int(dt.timestamp())
        if not math.isfinite(p) or p<=0 or not time.time()-86400<=t<=time.time()+5:raise ValueError()
    except (ValueError,TypeError,KeyError,AttributeError,OverflowError):
        raise HTTPException(400,"Invalid quote")
    # Alert close is a bar observation, not a verified exchange trade.
    with closing(db()) as c,c:
        providers.setup(c)
        c.execute("CREATE TABLE IF NOT EXISTS tradingview_events(symbol TEXT,ts INTEGER,price REAL,currency TEXT,exchange TEXT,received INTEGER,PRIMARY KEY(symbol,ts,price,exchange))")
        cur=c.execute("INSERT OR IGNORE INTO tradingview_events VALUES(?,?,?,?,?,?)",(symbol,t,p,currency,exchange,int(time.time())))
        duplicate=cur.rowcount==0
        q=providers.normalize(p,t,None,"TradingView alert",currency)
        q["kind"]="alert_close"
        updated=providers.store_quote(c,symbol,q) if not duplicate else False
        return {"ok":True,"symbol":symbol,"duplicate":duplicate,"updated_latest":updated}

@app.get("/api/tradingview",dependencies=[Depends(admin)])
def tradingview_status():
    with closing(db()) as c,c:
        c.execute("CREATE TABLE IF NOT EXISTS tradingview_events(symbol TEXT,ts INTEGER,price REAL,currency TEXT,exchange TEXT,received INTEGER,PRIMARY KEY(symbol,ts,price,exchange))")
        return {"configured":len(os.getenv("TRADINGVIEW_WEBHOOK_TOKEN",""))>=32,"events":[dict(r) for r in c.execute("SELECT * FROM tradingview_events ORDER BY received DESC LIMIT 50")]}

from . import radar
@app.get("/api/home")
def simple_home_view(u=Depends(auth)):
    from . import simple_home
    return simple_home.home(db, {s:NAMES[s] for s in active_symbols()}, u["role"] in ("admin","premium"))

@app.get("/api/radar",dependencies=[Depends(premium)])
def radar_view():return radar.radar(db,NAMES)
@app.get("/api/outcomes",dependencies=[Depends(premium)])
def outcomes_view():return radar.outcomes(db)
@app.get("/api/personal-alerts",dependencies=[Depends(admin)])
def personal_alerts():
    with closing(db()) as c,c:
        radar.setup(c)
        return {"rules":[dict(r) for r in c.execute("SELECT * FROM personal_rules ORDER BY id DESC")],"events":[dict(r) for r in c.execute("SELECT * FROM personal_events ORDER BY id DESC LIMIT 100")]}
class Rule(BaseModel):
    symbol:str
    kind:Literal["above","below","drop"]
    target:float=Field(gt=0,allow_inf_nan=False)
@app.post("/api/personal-alerts",dependencies=[Depends(admin)])
def add_rule(r:Rule):
    if r.symbol not in NAMES or (r.kind=="drop" and r.target>100):raise HTTPException(400,"Umbral inválido")
    with closing(db()) as c,c:
        radar.setup(c);c.execute("INSERT INTO personal_rules(symbol,kind,target) VALUES(?,?,?)",(r.symbol,r.kind,r.target))
    return {"ok":True}
@app.delete("/api/personal-alerts/{id}",dependencies=[Depends(admin)])
def remove_rule(id:int):
    with closing(db()) as c,c:
        radar.setup(c);c.execute("DELETE FROM personal_rules WHERE id=?",(id,))
    return {"ok":True}
class CalendarEvent(BaseModel):
    symbol:str
    kind:Literal["Resultados","Dividendo","Liberación","Tipos de interés","Otro"]
    day:date
    title:str=Field(min_length=1,max_length=200)
    url:str=Field(pattern=r"^https://[^\s]+$",max_length=1000)
    status:Literal["Confirmado por usuario","Estimado"]
@app.get("/api/calendar",dependencies=[Depends(premium)])
def calendar():
    with closing(db()) as c,c:
        radar.setup(c);return [dict(r) for r in c.execute("SELECT * FROM calendar_events ORDER BY day")]
@app.post("/api/calendar",dependencies=[Depends(admin)])
def add_calendar(e:CalendarEvent):
    if e.symbol not in NAMES and e.symbol!="Mercado":raise HTTPException(400,"Activo desconocido")
    with closing(db()) as c,c:
        radar.setup(c);c.execute("INSERT INTO calendar_events(symbol,kind,day,title,url,status) VALUES(?,?,?,?,?,?)",(e.symbol,e.kind,e.day.isoformat(),e.title,e.url,e.status))
    return {"ok":True}
@app.delete("/api/calendar/{id}",dependencies=[Depends(admin)])
def delete_calendar(id:int):
    with closing(db()) as c,c:
        radar.setup(c);c.execute("DELETE FROM calendar_events WHERE id=?",(id,))
    return {"ok":True}
@app.get("/api/portfolio/stats",dependencies=[Depends(auth)])
def portfolio_stats(u=Depends(auth)):
    with closing(db()) as c,c:rows=trade_rows(c,u["id"])
    prefix=[];points=[];total=Decimal(0);wins=0
    for row in rows:
        prefix.append(row)
        if row["side"]!="sell":continue
        value=sum((p["realized"] for p in summarize_trades(prefix).values()),Decimal(0))
        delta=value-total;total=value;wins+=int(delta>0)
        points.append({"date":datetime.fromtimestamp(row["created"],ZoneInfo("Europe/Madrid")).date().isoformat(),"profit":float(delta),"total":float(total)})
    return {"closed":len(points),"wins":wins,"points":points}

from . import history_import
@app.post("/api/historical-import",dependencies=[Depends(admin)])
async def start_historical_import(days:int=30):
    if days not in (7,30,90):raise HTTPException(400,"Periodo inválido")
    task=getattr(app.state,"manual_history",None)
    if task and not task.done():return {"status":"running"}
    history_import.state.update(running=True,days=days,total=len(SYMBOLS),processed=0,results=[],error=None)
    app.state.manual_history=asyncio.create_task(history_import.run(db,active_symbols(),days))
    return {"status":"started"}
@app.get("/api/historical-import",dependencies=[Depends(admin)])
def historical_import_status():return history_import.state

from . import scheduler
@app.get("/")
def showcase():
    from pathlib import Path
    from fastapi.responses import HTMLResponse
    return HTMLResponse(Path(__file__).with_name("showcase.html").read_text(encoding="utf-8"))
def job_actions():
    from . import ai,history_import
    return {"history30":lambda:history_import.run(db,active_symbols(),30),"history90":lambda:history_import.run(db,active_symbols(),90),"quotes":lambda:providers.refresh(db,active_symbols()),"ai":lambda:ai.analyze(db,NAMES)}
class JobSetting(BaseModel):
    enabled:bool
    hour:str=Field(pattern=r"^(?:[01][0-9]|2[0-3]):[0-5][0-9]$")
@app.get("/api/settings/jobs",dependencies=[Depends(admin)])
def job_settings():return scheduler.settings(db)
@app.put("/api/settings/jobs/{job}",dependencies=[Depends(admin)])
def save_job(job:str,setting:JobSetting):
    if job not in scheduler.JOBS:raise HTTPException(404,"Unknown job")
    with closing(db()) as c,c:
        scheduler.setup(c)
        c.execute("UPDATE job_settings SET enabled=?,hour=? WHERE job=?",(int(setting.enabled),setting.hour,job))
    return {"ok":True}

class Credentials(BaseModel):
    email:str=Field(max_length=254)
    password:str=Field(min_length=1,max_length=256)
@app.get("/login")
def login_page():
    from pathlib import Path
    from fastapi.responses import HTMLResponse
    return HTMLResponse(Path(__file__).with_name("login.html").read_text(encoding="utf-8"),headers={"Cache-Control":"no-store"})
class BetaRequest(BaseModel):
    email:str=Field(max_length=254)
    name:str=Field(min_length=1,max_length=100)
    plan:Literal["free","premium"]="free"

@app.post("/auth/register")
def register(v:BetaRequest):
    from . import beta
    email=v.email.strip().lower()
    if not accounts.email_valid(email) or not v.name.strip():raise HTTPException(400,"Introduce tu nombre y un correo válido")
    beta.send_request(db,email,v.name.strip(),v.plan)
    return {"ok":True}

@app.post("/api/admin/users",dependencies=[Depends(admin)])
def create_user(v:Credentials):
    email=v.email.strip().lower()
    if not accounts.email_valid(email) or len(v.password)<12:raise HTTPException(400,"Correo válido y contraseña de al menos 12 caracteres")
    try:
        with closing(db()) as c,c:
            c.execute("INSERT INTO accounts(email,password,role) VALUES(?,?,'free')",(email,accounts.password_hash(v.password)))
    except sqlite3.IntegrityError:raise HTTPException(409,"No se pudo crear la cuenta")
    return {"ok":True}
@app.post("/auth/login")
def login(v:Credentials):
    if os.getenv("APP_PASSWORD") and hmac.compare_digest(v.email.encode(),os.getenv("APP_USERNAME","admin").encode()) and hmac.compare_digest(v.password.encode(),os.getenv("APP_PASSWORD").encode()):uid=1
    else:
        with closing(db()) as c:row=c.execute("SELECT id,password FROM accounts WHERE email=?",(v.email.strip().lower(),)).fetchone()
        if not row or not accounts.verify(v.password,row[1]):raise HTTPException(401,"Credenciales incorrectas")
        uid=row[0]
    response=JSONResponse({"ok":True});accounts.issue(db,uid,response);return response
@app.post("/auth/logout")
def logout(request:Request):
    with closing(db()) as c,c:c.execute("DELETE FROM sessions WHERE token=?",(accounts.digest(request.cookies.get("tradia_session","")),))
    response=JSONResponse({"ok":True});response.delete_cookie("tradia_session",path="/");return response
@app.get("/api/me")
def me(u=Depends(auth)):return u
@app.get("/api/admin/users",dependencies=[Depends(admin)])
def users():
    with closing(db()) as c:return [dict(r) for r in c.execute("SELECT id,email,role FROM accounts ORDER BY id")]
@app.put("/api/admin/users/{uid}",dependencies=[Depends(admin)])
def role(uid:int,role:Literal["free","premium"]):
    if uid==1:raise HTTPException(400,"Administrador protegido")
    with closing(db()) as c,c:c.execute("UPDATE accounts SET role=? WHERE id=?",(role,uid))
    return {"ok":True}

@app.get("/auth/google")
def google_start():
    from urllib.parse import urlencode
    import base64,hashlib
    client=os.getenv("GOOGLE_CLIENT_ID")
    redirect=os.getenv("GOOGLE_REDIRECT_URI")
    if not client or not redirect or not os.getenv("GOOGLE_CLIENT_SECRET"):raise HTTPException(503,"Acceso Google no configurado")
    state=secrets.token_urlsafe(32);verifier=secrets.token_urlsafe(48)
    challenge=base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip("=")
    response=RedirectResponse("https://accounts.google.com/o/oauth2/v2/auth?"+urlencode({"client_id":client,"redirect_uri":redirect,"response_type":"code","scope":"openid email","state":state,"code_challenge":challenge,"code_challenge_method":"S256"}))
    response.set_cookie("tradia_oauth",state+"."+verifier,max_age=600,secure=True,httponly=True,samesite="lax")
    return response
@app.get("/auth/google/callback")
async def google_callback(request:Request,code:str="",state:str=""):
    cookie=request.cookies.get("tradia_oauth","").split(".")
    if len(cookie)!=2 or not code or not hmac.compare_digest(cookie[0],state):raise HTTPException(400,"Sesión Google inválida")
    async with httpx.AsyncClient(timeout=15) as client:
        t=await client.post("https://oauth2.googleapis.com/token",data={"code":code,"client_id":os.getenv("GOOGLE_CLIENT_ID"),"client_secret":os.getenv("GOOGLE_CLIENT_SECRET"),"redirect_uri":os.getenv("GOOGLE_REDIRECT_URI"),"grant_type":"authorization_code","code_verifier":cookie[1]})
        if t.status_code!=200:raise HTTPException(401,"Google no autorizó el acceso")
        info=await client.get("https://openidconnect.googleapis.com/v1/userinfo",headers={"Authorization":"Bearer "+t.json()["access_token"]})
        if info.status_code!=200:raise HTTPException(401,"Identidad Google no disponible")
        a=info.json()
    if not a.get("email_verified") or not a.get("sub") or not accounts.email_valid(a.get("email","")):raise HTTPException(401,"Correo Google no verificado")
    with closing(db()) as c,c:
        row=c.execute("SELECT id FROM accounts WHERE google_sub=?",(a["sub"],)).fetchone()
        if row:uid=row[0]
        else:
            raise HTTPException(403,"Solicita acceso a la beta antes de iniciar sesión.")
    response=RedirectResponse("/app",303);accounts.issue(db,uid,response);response.delete_cookie("tradia_oauth");return response
@app.get("/auth/options")
def auth_options():return {"google":all(os.getenv(k) for k in ("GOOGLE_CLIENT_ID","GOOGLE_CLIENT_SECRET","GOOGLE_REDIRECT_URI"))}

@app.get("/api/database/test",dependencies=[Depends(admin)])
def database_test():
    start=time.monotonic()
    try:
        with closing(db()) as c:
            c.execute("SELECT 1").fetchone()
        return {"ok":True,"engine":"PostgreSQL" if os.getenv("DATABASE_URL") else "SQLite","elapsed_ms":round((time.monotonic()-start)*1000,1)}
    except Exception:
        raise HTTPException(503,"No se pudo conectar a la base de datos")

@app.get("/api/marketstack/usage",dependencies=[Depends(admin)])
def marketstack_usage():
    from .marketstack_budget import status
    return status(db)

@app.get("/api/settings/logs",dependencies=[Depends(admin)])
def event_history():
    from . import event_logs,web_quotes
    with closing(db()) as c,c:
        event_logs.setup(c);web_quotes.setup(c)
        items=[dict(r) for r in c.execute("SELECT ts,kind,provider,status,error,detail,elapsed_ms FROM event_logs ORDER BY ts DESC LIMIT 500")]
        items.extend(dict(r) for r in c.execute("SELECT ts,'Cotización' AS kind,source AS provider,CASE WHEN status='ok' THEN 'ok' WHEN status='historical only or invalid' THEN 'sin datos' WHEN status LIKE '%aplazada%' THEN 'aplazada' ELSE 'error' END AS status,CASE WHEN status='ok' THEN NULL ELSE status END AS error,symbol AS detail,elapsed_ms FROM source_attempts ORDER BY ts DESC LIMIT 500"))
        return sorted(items,key=lambda x:x["ts"],reverse=True)[:500]

def active_symbols():
    with closing(db()) as c,c:
        c.execute("CREATE TABLE IF NOT EXISTS instrument_settings(symbol TEXT PRIMARY KEY, enabled INTEGER NOT NULL)")
        disabled={r[0] for r in c.execute("SELECT symbol FROM instrument_settings WHERE enabled=0")}
    return [s for s in SYMBOLS if s not in disabled]

@app.get("/api/settings/instruments",dependencies=[Depends(admin)])
def instrument_settings():
    active=set(active_symbols())
    return [{"symbol":s,"name":NAMES[s],"enabled":s in active} for s in SYMBOLS]

@app.put("/api/settings/instruments/{symbol}",dependencies=[Depends(admin)])
def set_instrument(symbol:str,enabled:bool):
    if symbol not in SYMBOLS:raise HTTPException(404,"Activo desconocido")
    with closing(db()) as c,c:
        c.execute("CREATE TABLE IF NOT EXISTS instrument_settings(symbol TEXT PRIMARY KEY, enabled INTEGER NOT NULL)")
        c.execute("INSERT INTO instrument_settings(symbol,enabled) VALUES(?,?) ON CONFLICT(symbol) DO UPDATE SET enabled=excluded.enabled",(symbol,int(enabled)))
    return {"ok":True}
