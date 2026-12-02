import time,math,statistics,asyncio,os,logging,json
from contextlib import closing
from datetime import datetime
from zoneinfo import ZoneInfo
from . import providers

def setup(c):
    c.execute("CREATE TABLE IF NOT EXISTS daily_history(symbol TEXT,ts INTEGER,price REAL,currency TEXT,source TEXT,PRIMARY KEY(symbol,ts,source))")
    c.execute("CREATE TABLE IF NOT EXISTS radar_picks(report_id INTEGER,symbol TEXT,rank INTEGER,created INTEGER,price REAL,currency TEXT,source TEXT,PRIMARY KEY(report_id,symbol))")
    c.execute("CREATE TABLE IF NOT EXISTS personal_rules(id INTEGER PRIMARY KEY,symbol TEXT,kind TEXT,target REAL,triggered INTEGER DEFAULT 0)")
    c.execute("CREATE TABLE IF NOT EXISTS personal_events(id INTEGER PRIMARY KEY,rule_id INTEGER,created INTEGER,message TEXT)")
    c.execute("CREATE TABLE IF NOT EXISTS calendar_events(id INTEGER PRIMARY KEY,symbol TEXT,kind TEXT,day TEXT,title TEXT,url TEXT,status TEXT)")
def series(c,s):
    groups={}
    for x in c.execute("SELECT ts,price,currency,source FROM daily_history WHERE symbol=? AND price>0 AND ts>=? ORDER BY ts",(s,int(time.time())-65*86400)):
        groups.setdefault((x[2],x[3]),[]).append(tuple(x))
    return max(groups.values(),key=len,default=[])
def radar(db,names):
    now=time.time();quotes=providers.read(db);out=[]
    with closing(db()) as c,c:
        setup(c);providers.setup(c)
        for s,name in names.items():
            rows=[x for x in series(c,s) if x[0]>=now-65*86400];q=quotes.get(s,{})
            a={"symbol":s,"name":name,"score":None,"r30":None,"r60":None,"risk":"Sin datos","reason":"Histórico insuficiente","age":round(now-providers.stamp(q)) if providers.stamp(q) else None,"source":q.get("source"),"disagreement":None}
            recent=c.execute("SELECT source,price,currency,ts FROM quote_history WHERE symbol=? AND ts>=? ORDER BY ts DESC",(s,int(now)-120)).fetchall()
            by={}
            for x in recent:
                if x[2]==q.get("currency") and x[1]>0:by.setdefault(x[0],x[1])
            if len(by)>1:a["disagreement"]=round((max(by.values())/min(by.values())-1)*100,2)
            if len(rows)>=35 and rows[-1][0]>=now-5*86400 and rows[-1][0]-rows[0][0]>=55*86400:
                p=rows[-1][1];base=min(rows,key=lambda x:abs(x[0]-(rows[-1][0]-30*86400)))
                r30=(p/base[1]-1)*100;r60=(p/rows[0][1]-1)*100
                vol=statistics.stdev([math.log(y[1]/x[1]) for x,y in zip(rows,rows[1:])])*100
                draw=(1-p/max(x[1] for x in rows))*100
                score=round(max(0,min(100,50+r30*.9+r60*.5-vol*4-draw*.5)))
                a.update(score=score,r30=round(r30,2),r60=round(r60,2),risk="Alto" if vol>=3 else "Medio" if vol>=1.5 else "Bajo relativo",reason="Tendencia positiva" if r30>0 and r60>0 else "Tendencia mixta o negativa",volatility=round(vol,2))
            out.append(a)
    return sorted(out,key=lambda a:a["score"] if a["score"] is not None else -1,reverse=True)
def capture(c,report_id,report,assets,created):
    import re
    by={a["symbol"]:a for a in assets}
    for line in report.splitlines():
        cells=[x.strip().replace("*","") for x in line.strip().strip("|").split("|")]
        if len(cells)<7 or not re.fullmatch(r"\d{1,2}\.? ",cells[0]+" "):continue
        rank=int(cells[0].rstrip("."));label=cells[1].casefold()
        matches=[a for a in by.values() if label in (a["symbol"].casefold(),a["name"].casefold(),(a["name"]+" ("+a["symbol"]+")").casefold())]
        if len(matches)!=1 or not 1<=rank<=10:continue
        a=matches[0];rows=a.get("daily_prices",[])
        if not rows or not rows[-1][3].endswith(" Daily"):continue
        _,p,currency,source=rows[-1]
        c.execute("INSERT OR IGNORE INTO radar_picks VALUES(?,?,?,?,?,?,?)",(report_id,a["symbol"],rank,created,p,currency,source))
def outcomes(db):
    with closing(db()) as c,c:
        setup(c);out=[]
        for r in c.execute("SELECT * FROM radar_picks ORDER BY created DESC,rank LIMIT 200"):
            a=dict(r)
            for days in (1,7,30,60):
                target=r["created"]+days*86400
                x=c.execute("SELECT price,ts FROM daily_history WHERE symbol=? AND currency=? AND source=? AND ts>=? AND ts<=? ORDER BY ts LIMIT 1",(r["symbol"],r["currency"],r["source"],target,target+5*86400)).fetchone()
                a[str(days)]=round((x[0]/r["price"]-1)*100,2) if x and time.time()>=target else None
            out.append(a)
        return out
async def loop(db,names):
    from . import ai,global_history
    while True:
        try:
            q=providers.read(db)
            with closing(db()) as c,c:
                setup(c);ai.setup(c)
                for r in c.execute("SELECT * FROM personal_rules WHERE triggered=0").fetchall():
                    v=q.get(r["symbol"],{});p=v.get("latestTrade",{}).get("p");prev=v.get("prevDailyBar",{}).get("c")
                    if not p or not 0<=time.time()-providers.stamp(v)<=180:continue
                    hit=(p>=r["target"] if r["kind"]=="above" else p<=r["target"] if r["kind"]=="below" else bool(prev and (p/prev-1)*100<=-r["target"]))
                    if hit:
                        c.execute("UPDATE personal_rules SET triggered=1 WHERE id=?",(r["id"],))
                        c.execute("INSERT INTO personal_events(rule_id,created,message) VALUES(?,?,?)",(r["id"],int(time.time()),r["symbol"]+" · Umbral alcanzado: "+str(p)+" "+v["currency"]))
                last=c.execute("SELECT MAX(created) FROM ai_reports").fetchone()[0] or 0
            if os.getenv("AI_DAILY","false").lower()=="true" and datetime.now(ZoneInfo("Europe/Madrid")).hour>=9 and time.time()-last>=23*3600:
                await ai.analyze(db,names)
        except Exception:logging.exception("Radar background task")
        await asyncio.sleep(60)
