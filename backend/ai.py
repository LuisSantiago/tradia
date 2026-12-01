import os,time,json,asyncio
from contextlib import closing
import httpx
from .analysis import assess
from . import providers
lock=asyncio.Lock()

def setup(c):
    c.execute("CREATE TABLE IF NOT EXISTS ai_reports(id INTEGER PRIMARY KEY, created INTEGER, model TEXT, report TEXT, input_json TEXT)")

async def analyze(db,symbols):
    key=os.getenv("OPENAI_API_KEY")
    if not key:raise ValueError("Configura OPENAI_API_KEY en Dokploy")
    async with lock:
        with closing(db()) as c,c:
            setup(c);providers.setup(c)
            previous=c.execute("SELECT created,report FROM ai_reports ORDER BY id DESC LIMIT 1").fetchone()
            if previous and time.time()-previous[0]<120:return {"created":previous[0],"report":previous[1],"cached":True}
            data=[]
            for s in symbols:
                a=assess(c,s)
                if a.get("status")!="fresh" or "risk" not in a:continue
                rows=c.execute("SELECT ts,price FROM quote_history WHERE symbol=? AND source=? AND currency=? AND ts>=? ORDER BY ts DESC LIMIT 60",(s,a["source"],a["currency"],int(time.time())-3600)).fetchall()
                data.append({"symbol":s,"name":symbols[s],"metrics":a,"observations":[list(x) for x in reversed(rows)]})
        if not data:raise ValueError("No hay suficientes cotizaciones recientes para analizar")
        model=os.getenv("OPENAI_MODEL","gpt-4.1-mini")
        payload=json.dumps(data,ensure_ascii=False)
        async with httpx.AsyncClient(timeout=90) as client:
            response=await client.post("https://api.openai.com/v1/responses",headers={"Authorization":"Bearer "+key},json={"model":model,"instructions":"Analiza únicamente los datos suministrados en español sencillo. Distingue observaciones de hipótesis. Prioriza hasta cinco candidatos, explica riesgo, escenarios de subida y caída para 5000 EUR antes de costes, y cuándo no operar. No inventes noticias, volumen, probabilidades ni beneficios garantizados. Indica cobertura limitada y fechas. No ejecutes órdenes.","input":payload,"max_output_tokens":2200})
            response.raise_for_status()
            body=response.json()
        report="\n".join(p["text"] for item in body.get("output",[]) for p in item.get("content",[]) if p.get("type")=="output_text")
        if not report:raise ValueError("El modelo no devolvió un informe")
        now=int(time.time())
        with closing(db()) as c,c:
            setup(c);c.execute("INSERT INTO ai_reports(created,model,report,input_json) VALUES(?,?,?,?)",(now,model,report,payload))
        return {"created":now,"report":report}
