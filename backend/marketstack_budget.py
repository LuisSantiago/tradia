import os
from datetime import datetime, timezone
from contextlib import closing

def reserve(db, credits):
    month=datetime.now(timezone.utc).strftime("%Y-%m")
    limit=min(10000,max(0,int(os.getenv("MARKETSTACK_MONTHLY_LIMIT","9000"))))
    with closing(db()) as c,c:
        c.execute("CREATE TABLE IF NOT EXISTS marketstack_usage(month TEXT PRIMARY KEY, credits INTEGER NOT NULL)")
        c.execute("INSERT INTO marketstack_usage(month,credits) VALUES(?,0) ON CONFLICT(month) DO NOTHING",(month,))
        cur=c.execute("UPDATE marketstack_usage SET credits=credits+? WHERE month=? AND credits+?<=?",(credits,month,credits,limit))
        return cur.rowcount==1
def status(db):
    month=datetime.now(timezone.utc).strftime("%Y-%m")
    with closing(db()) as c,c:
        c.execute("CREATE TABLE IF NOT EXISTS marketstack_usage(month TEXT PRIMARY KEY, credits INTEGER NOT NULL)")
        row=c.execute("SELECT credits FROM marketstack_usage WHERE month=?",(month,)).fetchone()
    return {"month":month,"reserved":row[0] if row else 0,"limit":min(10000,max(0,int(os.getenv("MARKETSTACK_MONTHLY_LIMIT","9000"))))}

def claim_quote(db,symbol):
    import time
    now=int(time.time())
    interval=max(3600,int(os.getenv("MARKETSTACK_REFRESH_MINUTES","60"))*60)
    with closing(db()) as c,c:
        c.execute("CREATE TABLE IF NOT EXISTS marketstack_poll(symbol TEXT PRIMARY KEY, ts INTEGER NOT NULL)")
        cur=c.execute("INSERT INTO marketstack_poll(symbol,ts) VALUES(?,?) ON CONFLICT(symbol) DO UPDATE SET ts=excluded.ts WHERE marketstack_poll.ts<=?",(symbol,now,now-interval))
        claimed=cur.rowcount==1
    return claimed and reserve(db,1)
