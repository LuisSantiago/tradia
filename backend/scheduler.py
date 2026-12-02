import asyncio,time,logging
from datetime import datetime
from zoneinfo import ZoneInfo
from contextlib import closing
JOBS={"history30":"Importar 30 días","history90":"Importar 90 días","quotes":"Actualizar cotizaciones","ai":"Análisis IA"}
def setup(c):
    c.execute("CREATE TABLE IF NOT EXISTS job_settings(job TEXT PRIMARY KEY,enabled INTEGER NOT NULL,hour TEXT NOT NULL,last_day TEXT)")
    c.execute("CREATE TABLE IF NOT EXISTS job_runs(id INTEGER PRIMARY KEY,job TEXT,started INTEGER,finished INTEGER,status TEXT)")
    for job in JOBS:c.execute("INSERT OR IGNORE INTO job_settings VALUES(?,0,?,NULL)",(job,"09:00" if job=="ai" else "07:00"))
def settings(db):
    with closing(db()) as c,c:
        setup(c)
        return {"jobs":[dict(r) for r in c.execute("SELECT * FROM job_settings")],"runs":[dict(r) for r in c.execute("SELECT * FROM job_runs ORDER BY id DESC LIMIT 100")]}
async def execute(db,job,actions):
    with closing(db()) as c,c:
        setup(c)
        i=c.execute("INSERT INTO job_runs(job,started,status) VALUES(?,?,'running')",(job,int(time.time()))).lastrowid
    status="ok"
    try:await actions[job]()
    except asyncio.CancelledError:status="cancelled";raise
    except Exception as e:status="error: "+type(e).__name__;logging.exception("Scheduled job %s",job)
    finally:
        with closing(db()) as c,c:c.execute("UPDATE job_runs SET finished=?,status=? WHERE id=?",(int(time.time()),status,i))
async def loop(db,actions):
    while True:
        try:
            now=datetime.now(ZoneInfo("Europe/Madrid"))
            for row in settings(db)["jobs"]:
                if row["enabled"] and row["hour"]==now.strftime("%H:%M") and row["last_day"]!=now.date().isoformat():
                    with closing(db()) as c,c:
                        cur=c.execute("UPDATE job_settings SET last_day=? WHERE job=? AND (last_day IS NULL OR last_day<>?)",(now.date().isoformat(),row["job"],now.date().isoformat()))
                        claimed=cur.rowcount
                    if claimed:await execute(db,row["job"],actions)
        except Exception:logging.exception("Scheduler")
        await asyncio.sleep(15)
