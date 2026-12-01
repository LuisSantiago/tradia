import asyncio, time, os, logging
import httpx
from contextlib import closing

def setup(c):
    c.execute("CREATE TABLE IF NOT EXISTS alerts(id INTEGER PRIMARY KEY, symbol TEXT, kind TEXT, message TEXT, created INTEGER, UNIQUE(symbol,kind,created))")
    c.execute("CREATE TABLE IF NOT EXISTS samples(symbol TEXT, ts INTEGER, price REAL, PRIMARY KEY(symbol,ts))")

async def scan(db, symbols):
    key, secret = os.getenv("ALPACA_API_KEY"), os.getenv("ALPACA_SECRET_KEY")
    if not key or not secret:
        return
    async with httpx.AsyncClient(timeout=20) as client:
        r = await client.get("https://data.alpaca.markets/v2/stocks/snapshots",params={"symbols":",".join(symbols),"feed":"iex"},headers={"APCA-API-KEY-ID":key,"APCA-API-SECRET-KEY":secret})
        r.raise_for_status()
        snapshots = r.json()
    from datetime import datetime
    now = int(time.time())
    with closing(db()) as c, c:
        setup(c)
        for symbol,q in snapshots.items():
            trade=q.get("latestTrade") or {}
            price=trade.get("p")
            if not price or not trade.get("t"): continue
            ts=int(datetime.fromisoformat(trade["t"].replace("Z","+00:00")).timestamp())
            if not 0 <= now-ts <= 180: continue
            c.execute("INSERT OR IGNORE INTO samples VALUES(?,?,?)",(symbol,ts,price))
            old=c.execute("SELECT price FROM samples WHERE symbol=? AND ts BETWEEN ? AND ? ORDER BY ts DESC LIMIT 1",(symbol,ts-1020,ts-900)).fetchone()
            prev=(q.get("prevDailyBar") or {}).get("c")
            for kind,base,limit in [("session",prev,5),("15min",old[0] if old else None,3)]:
                if not base: continue
                change=(price/base-1)*100
                if abs(change)<limit: continue
                label=kind+("_down" if change<0 else "_up")
                if c.execute("SELECT 1 FROM alerts WHERE symbol=? AND kind=? AND created>?",(symbol,label,now-3600)).fetchone(): continue
                c.execute("INSERT INTO alerts(symbol,kind,message,created) VALUES(?,?,?,?)",(symbol,label,f"{symbol}: {change:+.2f}% ({kind}), {price:.2f} USD",now))
        c.execute("DELETE FROM samples WHERE ts<?",(now-86400,))

async def loop(db,symbols):
    while True:
        try: await scan(db,symbols)
        except Exception: logging.exception("Market scan failed")
        await asyncio.sleep(60)
