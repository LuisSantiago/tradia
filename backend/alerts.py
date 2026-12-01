import asyncio, time, os, logging
import httpx
from . import providers
from datetime import datetime
from zoneinfo import ZoneInfo

def session(symbol):
    zone,start,end = ("Europe/Zurich",540,1050) if symbol.endswith(".SW") else ("Europe/Madrid",540,1050) if symbol.endswith(".MC") else ("America/New_York",570,960)
    d=datetime.now(ZoneInfo(zone)); m=d.hour*60+d.minute
    return d.weekday()<5 and start<=m<end

from contextlib import closing

def setup(c):
    c.execute("CREATE TABLE IF NOT EXISTS alerts(id INTEGER PRIMARY KEY, symbol TEXT, kind TEXT, message TEXT, created INTEGER, UNIQUE(symbol,kind,created))")
    c.execute("CREATE TABLE IF NOT EXISTS samples(symbol TEXT, ts INTEGER, price REAL, PRIMARY KEY(symbol,ts))")

async def scan(db, symbols):
    snapshots = await providers.refresh(db,symbols)
    now = int(time.time())
    with closing(db()) as c, c:
        setup(c)
        for symbol,q in snapshots.items():
            if not session(symbol): continue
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
                c.execute("INSERT INTO alerts(symbol,kind,message,created) VALUES(?,?,?,?)",(symbol,label,f"{symbol}: {change:+.2f}% ({kind}), {price:.2f} {q.get('currency','USD')}",now))
        c.execute("CREATE TABLE IF NOT EXISTS reviews(symbol TEXT PRIMARY KEY, created INTEGER, message TEXT)")
        for symbol in symbols:
            if not session(symbol): continue
            existing=c.execute("SELECT created FROM reviews WHERE symbol=?",(symbol,)).fetchone()
            if existing and existing[0]//1800==now//1800:continue
            q=snapshots.get(symbol,{})
            p=(q.get("latestTrade") or {}).get("p")
            prev=(q.get("prevDailyBar") or {}).get("c")
            msg="Sin datos recientes suficientes; no valorar entrada."
            if p and prev and 0<=now-providers.stamp(q)<=180:
                change=(p/prev-1)*100
                history=[r[0] for r in c.execute("SELECT price FROM samples WHERE symbol=? AND ts>=? ORDER BY ts",(symbol,now-1800))]
                if len(history)>=10 and change<=-2 and p>=min(history)*1.005 and p>history[-5]:
                    msg=f"Candidata a vigilar: cae {change:.2f}% frente al cierre y muestra rebote reciente. Confirmar volumen, noticias y costes antes de entrar. Puede volver a caer."
                elif change<=-2:msg=f"Cae {change:.2f}%; esperar confirmación de recuperación."
                else:msg=f"Variación {change:+.2f}%; sin señal de rebote tras caída relevante."
            c.execute("INSERT OR REPLACE INTO reviews VALUES(?,?,?)",(symbol,now,msg))
            c.execute("CREATE TABLE IF NOT EXISTS review_history(symbol TEXT, created INTEGER, message TEXT, PRIMARY KEY(symbol,created))")
            c.execute("INSERT OR IGNORE INTO review_history VALUES(?,?,?)",(symbol,now,msg))


async def loop(db,symbols):
    from .backfill import import_history
    last_import=0
    while True:
        try: await scan(db,symbols)
        except Exception: logging.exception("Market scan failed")
        if time.time()-last_import>=300 and (not last_import or any(session(s) for s in symbols)):
            first=not last_import
            last_import=time.time()
            try:
                if os.getenv("ALPACA_API_KEY") and os.getenv("ALPACA_SECRET_KEY"):
                    await import_history(db,symbols,days=7 if first else 1)
            except Exception: logging.exception("Historical gap fill failed")
        await asyncio.sleep(60)
