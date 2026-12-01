import time,statistics
def assess(c,symbol):
    now=int(time.time())
    latest=c.execute("SELECT ts,price,currency,source,previous_close FROM quote_history WHERE symbol=? ORDER BY ts DESC LIMIT 1",(symbol,)).fetchone()
    if not latest:return {"status":"missing","comment":"Todavía no hay cotizaciones guardadas."}
    ts,p,currency,source,prev=latest
    rows=c.execute("SELECT ts,price FROM quote_history WHERE symbol=? AND currency=? AND source=? AND ts>=? ORDER BY ts",(symbol,currency,source,now-3600)).fetchall()
    result={"status":"stale" if now-ts>180 else "fresh","price":p,"currency":currency,"source":source,"timestamp":ts,"samples":len(rows)}
    if now-ts>180 or len(rows)<10 or rows[-1][0]-rows[0][0]<900:
        return {**result,"comment":"Datos antiguos o historial insuficiente. No hay base para estimar una entrada."}
    prices=[r[1] for r in rows if r[1]>0]
    if len(prices)<10:return {**result,"comment":"Historial insuficiente."}
    low,high=min(prices),max(prices)
    observed=(high/low-1)*100
    rebound=(p/low-1)*100
    change=(p/prev-1)*100 if prev and prev>0 else None
    risk="alto" if observed>=3 else "moderado" if observed>=1 else "menor relativo"
    upside=max(0,(high/p-1)*100)
    downside=max(0,(1-low/p)*100)
    candidate=change is not None and change<=-2 and rebound>=.5 and p>prices[-5]
    comment=("Posible rebote tras una caída; confirmar noticias y volumen." if candidate else "No se confirma una oportunidad de recuperación.")+" El máximo y mínimo recientes son referencias observadas, no objetivos garantizados."
    return {**result,"risk":risk,"observed_range_pct":observed,"upside_pct":upside,"downside_pct":downside,"change_pct":change,"candidate":candidate,"comment":comment}
