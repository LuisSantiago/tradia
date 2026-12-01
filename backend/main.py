import os, sqlite3, secrets, time, hmac
from decimal import Decimal
from fastapi import FastAPI, Depends, HTTPException
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from pydantic import BaseModel, Field
from typing import Literal
import httpx

app = FastAPI(title="Tradia", docs_url=None, redoc_url=None, openapi_url=None)
security = HTTPBasic()
SYMBOLS = "NVDA AMD AVGO INTC MU ARM TSM ASML AAPL MSFT GOOG AMZN META ORCL PLTR CRM SNOW DDOG AI PATH NOW CRWD TSLA UBER RIVN NIO NFLX DIS COIN HOOD SOFI JPM GS PYPL IONQ RGTI QBTS RKLB SMCI MARA".split()

def auth(c: HTTPBasicCredentials = Depends(security)):
    user = os.getenv("APP_USERNAME", "admin")
    password = os.getenv("APP_PASSWORD", "")
    if not password or not (hmac.compare_digest(c.username.encode(), user.encode()) and hmac.compare_digest(c.password.encode(), password.encode())):
        raise HTTPException(401, "Unauthorized", headers={"WWW-Authenticate": "Basic"})

def db():
    os.makedirs("/data", exist_ok=True)
    conn = sqlite3.connect("/data/tradia.db", timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("CREATE TABLE IF NOT EXISTS trades (id INTEGER PRIMARY KEY, symbol TEXT NOT NULL, side TEXT NOT NULL, cents INTEGER NOT NULL, fee_cents INTEGER NOT NULL, price_eur TEXT NOT NULL, quantity TEXT NOT NULL, created INTEGER NOT NULL)")
    return conn

class Trade(BaseModel):
    symbol: str
    side: Literal["buy", "sell"]
    amount_eur: Decimal = Field(gt=0, max_digits=12, decimal_places=2)
    fee_eur: Decimal = Field(default=Decimal(0), ge=0, max_digits=12, decimal_places=2)
    execution_price_eur: Decimal = Field(gt=0, max_digits=16, decimal_places=8)

@app.get("/health")
def health():
    return {"ok": True}

@app.get("/api/trades", dependencies=[Depends(auth)])
def trades():
    with db() as c:
        return [dict(r) for r in c.execute("SELECT * FROM trades ORDER BY id DESC")]

@app.post("/api/trades", dependencies=[Depends(auth)])
def trade(t: Trade):
    if t.symbol not in SYMBOLS:
        raise HTTPException(400, "Unknown symbol")
    if t.side == "sell" and t.fee_eur > t.amount_eur:
        raise HTTPException(400, "Fee exceeds proceeds")
    q = t.amount_eur / t.execution_price_eur
    with db() as c:
        c.execute("BEGIN IMMEDIATE")
        held = sum((Decimal(r["quantity"]) * (1 if r["side"] == "buy" else -1) for r in c.execute("SELECT quantity,side FROM trades WHERE symbol=?", (t.symbol,))), Decimal(0))
        if t.side == "sell" and q > held:
            raise HTTPException(400, "Insufficient holdings")
        cur = c.execute("INSERT INTO trades(symbol,side,cents,fee_cents,price_eur,quantity,created) VALUES(?,?,?,?,?,?,?)", (t.symbol,t.side,int(t.amount_eur*100),int(t.fee_eur*100),str(t.execution_price_eur),str(q),int(time.time())))
        return {"id":cur.lastrowid}

@app.get("/api/portfolio", dependencies=[Depends(auth)])
def portfolio():
    positions = {}
    with db() as c:
        for r in c.execute("SELECT * FROM trades ORDER BY id"):
            p = positions.setdefault(r["symbol"], {"quantity":Decimal(0),"cost":Decimal(0),"realized":Decimal(0)})
            q = Decimal(r["quantity"])
            amount = Decimal(r["cents"])/100
            fee = Decimal(r["fee_cents"])/100
            if r["side"] == "buy":
                p["quantity"] += q
                p["cost"] += amount+fee
            else:
                basis = p["cost"] * q / p["quantity"]
                p["realized"] += amount-fee-basis
                p["cost"] -= basis
                p["quantity"] -= q
    return {s:{k:str(v) for k,v in p.items()} for s,p in positions.items()}

@app.get("/api/quotes", dependencies=[Depends(auth)])
async def quotes():
    key, secret = os.getenv("ALPACA_API_KEY"), os.getenv("ALPACA_SECRET_KEY")
    if not key or not secret:
        raise HTTPException(503,"Market data credentials missing")
    try:
        async with httpx.AsyncClient(timeout=15) as client:
            response = await client.get("https://data.alpaca.markets/v2/stocks/snapshots", params={"symbols":",".join(SYMBOLS),"feed":"iex"},headers={"APCA-API-KEY-ID":key,"APCA-API-SECRET-KEY":secret})
            response.raise_for_status()
            return {"feed":"iex","currency":"USD","snapshots":response.json()}
    except httpx.HTTPError:
        raise HTTPException(502,"Market data unavailable")

@app.get("/", dependencies=[Depends(auth)])
def home():
    from fastapi.responses import HTMLResponse
    return HTMLResponse("""<!doctype html><html lang="es"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Tradia</title><style>body{background:#101113;color:#eee;font:16px system-ui;max-width:900px;margin:40px auto;padding:20px}a{color:#8ed6ad}pre{white-space:pre-wrap}</style><h1>tradia.</h1><p>Backend conectado. Dashboard en desarrollo.</p><p><a href="/api/portfolio">Cartera</a> · <a href="/api/trades">Operaciones</a> · <a href="/api/quotes">Cotizaciones</a></p></html>""")
