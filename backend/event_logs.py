import time,logging,uuid
from contextlib import closing
from functools import wraps
import httpx

def setup(c):
    c.execute("CREATE TABLE IF NOT EXISTS event_logs(event_id TEXT PRIMARY KEY, ts INTEGER NOT NULL, kind TEXT NOT NULL, provider TEXT, status TEXT NOT NULL, error TEXT, detail TEXT, elapsed_ms INTEGER)")
    c.execute("CREATE INDEX IF NOT EXISTS event_logs_ts ON event_logs(ts)")

def record(db,kind,provider,status,error=None,detail=None,elapsed_ms=None):
    try:
        with closing(db()) as c,c:
            setup(c)
            c.execute("INSERT INTO event_logs VALUES(?,?,?,?,?,?,?,?)",(uuid.uuid4().hex,int(time.time()),kind,provider,status,error,detail,elapsed_ms))
    except Exception:logging.exception("Unable to persist event log")

def tracked(kind,provider):
    def decorate(fn):
        @wraps(fn)
        async def wrapped(db,*args,**kwargs):
            start=time.monotonic()
            source=provider() if callable(provider) else provider
            try:
                result=await fn(db,*args,**kwargs)
                error=result.get("error") if isinstance(result,dict) else None
                record(db,kind,source,"error" if error else "cached" if isinstance(result,dict) and result.get("cached") else "ok",error,elapsed_ms=int((time.monotonic()-start)*1000))
                return result
            except Exception as e:
                error="HTTP "+str(e.response.status_code) if isinstance(e,httpx.HTTPStatusError) else type(e).__name__
                record(db,kind,source,"error",error,elapsed_ms=int((time.monotonic()-start)*1000))
                raise
        return wrapped
    return decorate
