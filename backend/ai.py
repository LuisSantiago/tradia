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
            data=[]
            for s in symbols:
                a=assess(c,s)
                if a.get("status")!="fresh" or "risk" not in a:continue
                rows=c.execute("SELECT ts,price FROM quote_history WHERE symbol=? AND source=? AND currency=? AND ts>=? ORDER BY ts DESC LIMIT 60",(s,a["source"],a["currency"],int(time.time())-3600)).fetchall()
                data.append({"symbol":s,"name":symbols[s],"metrics":a,"observations":[list(x) for x in reversed(rows)]})
        missing=[s for s in symbols if s not in {x["symbol"] for x in data}]
        if missing:
            from . import global_history
            await global_history.recover(db,missing[:8])
            with closing(db()) as c,c:
                data=[]
                for s in symbols:
                    a=assess(c,s)
                    rows=c.execute("SELECT ts,price,currency,source FROM quote_history WHERE symbol=? AND ts>=? ORDER BY ts DESC LIMIT 60",(s,int(time.time())-7*86400)).fetchall()
                    data.append({"symbol":s,"name":symbols[s],"metrics":a,"observations":[list(x) for x in reversed(rows)]})
        research=os.getenv("AI_WEB_RESEARCH","false").lower()=="true" and bool(missing)
        if not data:raise ValueError("No hay datos disponibles")
        payload=json.dumps({"assets":data,"missing_before_recovery":missing},ensure_ascii=False)
        instructions="Analiza únicamente los datos suministrados en español sencillo. Distingue observaciones de hipótesis. Prioriza hasta cinco candidatos, explica riesgo, escenarios de subida y caída para 5000 EUR antes de costes, y cuándo no operar. No inventes noticias, volumen, probabilidades ni beneficios garantizados. Indica cobertura limitada y fechas. No ejecutes órdenes."
        instructions+=" Devuelve Markdown legible: empieza con ## Resumen, luego ## Comparativa con una tabla Markdown de columnas Activo | Precio y moneda | Fecha y fuente | Riesgo | Escenario alcista (€) | Escenario bajista (€) | Valoración. Usa una fila por candidato, cifras hipotéticas para 5000 EUR, y N/D si faltan datos. Añade ## Motivos y riesgos, ## Cuándo esperar y ## Cobertura. Usa párrafos cortos, listas y negritas. No uses HTML ni bloques de código. No inventes cifras para completar tablas."
        if research:instructions+=" Comprueba el estado anterior de las acciones con histórico insuficiente mediante búsqueda web. Cita URL, fecha, mercado y moneda. Distingue información externa de precios almacenados. No inventes series ni señales intradía con datos incompletos."
        async with httpx.AsyncClient(timeout=120) as client:
            if provider=="deepseek" and research:
                response=await client.post("https://api.deepseek.com/v1/responses",headers={"Authorization":"Bearer "+key},json={"model":"deepseek-v4-pro","tools":[{"type":"web_search"}],"input":instructions+"\n"+payload,"max_output_tokens":4000})
                response.raise_for_status();body=response.json()
                report="\n".join(p["text"] for item in body.get("output",[]) for p in item.get("content",[]) if p.get("type")=="output_text")
                model_label="deepseek:deepseek-v4-pro"
            elif provider=="deepseek":
                response=await client.post("https://api.deepseek.com/chat/completions",headers={"Authorization":"Bearer "+key},json={"model":model,"messages":[{"role":"system","content":instructions},{"role":"user","content":payload}],"thinking":{"type":"disabled"},"max_tokens":2200})
                response.raise_for_status()
                body=response.json()
                choices=body.get("choices") or []
                report=(choices[0].get("message",{}).get("content") or "") if choices else ""
            else:
                response=await client.post("https://api.openai.com/v1/responses",headers={"Authorization":"Bearer "+key},json={"model":model,"instructions":instructions,"input":payload,"max_output_tokens":4000 if research else 2200,**({"tools":[{"type":"web_search"}]} if research else {})})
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
            setup(c);c.execute("INSERT INTO ai_reports(created,model,report,input_json) VALUES(?,?,?,?)",(now,model_label,report,payload))
        return {"created":now,"report":report}
