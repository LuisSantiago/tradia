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
