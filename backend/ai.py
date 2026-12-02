import os,time,json,asyncio
from contextlib import closing
import httpx
from .analysis import assess
from . import providers
lock=asyncio.Lock()

def setup(c):
    c.execute("CREATE TABLE IF NOT EXISTS ai_reports(id INTEGER PRIMARY KEY, created INTEGER, model TEXT, report TEXT, input_json TEXT)")

async def analyze(db,symbols):
    provider=os.getenv("AI_PROVIDER","openai").strip().lower()
    if provider not in ("openai","deepseek"):raise ValueError("AI_PROVIDER debe ser openai o deepseek")
    key=os.getenv("DEEPSEEK_API_KEY" if provider=="deepseek" else "OPENAI_API_KEY")
    if not key:raise ValueError("Configura la clave API de "+provider+" en Dokploy")
    model=os.getenv("DEEPSEEK_MODEL","deepseek-flash") if provider=="deepseek" else os.getenv("OPENAI_MODEL","gpt-4.1-mini")
    model_label=provider+":"+model
    async with lock:
        with closing(db()) as c,c:
            setup(c);providers.setup(c)
            previous=c.execute("SELECT created,report FROM ai_reports WHERE model=? ORDER BY id DESC LIMIT 1",(model_label,)).fetchone()
            if previous and time.time()-previous[0]<120:return {"created":previous[0],"report":previous[1],"cached":True}
        from . import global_history
        with closing(db()) as c,c:
            c.execute("CREATE TABLE IF NOT EXISTS daily_history(symbol TEXT,ts INTEGER,price REAL,currency TEXT,source TEXT,PRIMARY KEY(symbol,ts,source))")
            stale=[s for s in symbols if not c.execute("SELECT 1 FROM daily_history WHERE symbol=? AND ts>=? LIMIT 1",(s,int(time.time())-4*86400)).fetchone()]
        if stale:
            try:await global_history.recover_daily(db,stale)
            except Exception:pass
        data=[];missing=[]
        with closing(db()) as c,c:
            for s in symbols:
                a=assess(c,s)
                daily=c.execute("SELECT ts,price,currency,source FROM daily_history WHERE symbol=? AND ts>=? ORDER BY ts",(s,int(time.time())-65*86400)).fetchall()
                if not daily:
                    daily=c.execute("SELECT q.ts,q.price,q.currency,q.source FROM quote_history q JOIN (SELECT MAX(rowid) AS rid FROM quote_history WHERE symbol=? AND ts>=? GROUP BY date(ts,'unixepoch'),source,currency) d ON q.rowid=d.rid ORDER BY q.ts",(s,int(time.time())-65*86400)).fetchall()
                groups={}
                for row in daily:groups.setdefault((row[2],row[3]),[]).append(list(row))
                series=max(groups.values(),key=lambda x:(x[-1][0]-x[0][0],len(x)),default=[])
                if not series or series[-1][0]-series[0][0]<55*86400 or series[-1][0]<time.time()-5*86400:missing.append(s)
                data.append({"symbol":s,"name":symbols[s],"metrics":a,"daily_prices":series})
        research=os.getenv("AI_WEB_RESEARCH","false").lower()=="true" and bool(missing)
        if not data:raise ValueError("No hay datos disponibles")
        payload=json.dumps({"assets":data,"missing_60d":missing,"as_of":int(time.time())},ensure_ascii=False)
        instructions="Analiza todas las empresas y todo el histórico diario disponible de los últimos 30 y 60 días naturales, compara rendimientos, tendencia, volatilidad y caídas desde máximos. No mezcles monedas ni fuentes, distingue cierres diarios de muestras intradía y no confundas rendimiento pasado con rentabilidad futura. En español sencillo, mójate: ordena las 10 empresas en las que invertirías hipotéticamente según atractivo y riesgo, si hay suficientes datos. Si no hay diez candidatas justificables, incluye menos y explica por qué. No inventes datos, no garantices ganancias, no ejecutes órdenes. Devuelve Markdown: ## Resumen, ## Top 10 inversiones con tabla Posición | Empresa | 30 días (%) | 60 días (%) | Riesgo | Decisión | Motivo sencillo. Una fila por empresa, escribe Empresa como Nombre (TICKER) exacto del input, motivo de máximo 25 palabras. Usa N/D si falta cobertura, indica fecha y fuente en ## Cobertura. Añade ## Cuándo esperar y riesgos. No HTML ni bloques de código."
        if research:instructions+=" Comprueba el estado anterior de las acciones con histórico insuficiente mediante búsqueda web. Cita URL, fecha, mercado y moneda. Distingue información externa de precios almacenados. No inventes series ni señales intradía con datos incompletos."
        async with httpx.AsyncClient(timeout=120) as client:
            if provider=="deepseek" and research:
                response=await client.post("https://api.deepseek.com/v1/responses",headers={"Authorization":"Bearer "+key},json={"model":"deepseek-v4-pro","tools":[{"type":"web_search"}],"input":instructions+"\n"+payload,"max_output_tokens":4000})
                response.raise_for_status();body=response.json()
                report="\n".join(p["text"] for item in body.get("output",[]) for p in item.get("content",[]) if p.get("type")=="output_text")
                model_label="deepseek:deepseek-v4-pro"
            elif provider=="deepseek":
                response=await client.post("https://api.deepseek.com/chat/completions",headers={"Authorization":"Bearer "+key},json={"model":model,"messages":[{"role":"system","content":instructions},{"role":"user","content":payload}],"thinking":{"type":"disabled"},"max_tokens":4000})
                response.raise_for_status()
                body=response.json()
                choices=body.get("choices") or []
                report=(choices[0].get("message",{}).get("content") or "") if choices else ""
            else:
                response=await client.post("https://api.openai.com/v1/responses",headers={"Authorization":"Bearer "+key},json={"model":model,"instructions":instructions,"input":payload,"max_output_tokens":4000,**({"tools":[{"type":"web_search"}]} if research else {})})
                response.raise_for_status()
                body=response.json()
                report="\n".join(p["text"] for item in body.get("output",[]) for p in item.get("content",[]) if p.get("type")=="output_text")
        if research:
            links=[]
            for item in body.get("output",[]):
                for part in item.get("content",[]):
                    for a in part.get("annotations",[]):
                        if a.get("url"):links.append(a["url"])
            if links:report+="\n\nFuentes: "+"\n".join(dict.fromkeys(links))
        if not report:raise ValueError("El modelo no devolvió un informe")
        now=int(time.time())
        with closing(db()) as c,c:
            from . import radar
            setup(c);radar.setup(c);cur=c.execute("INSERT INTO ai_reports(created,model,report,input_json) VALUES(?,?,?,?)",(now,model_label,report,payload))
            radar.capture(c,cur.lastrowid,report,data,now)
        return {"created":now,"report":report}
