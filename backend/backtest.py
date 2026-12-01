from datetime import datetime
from zoneinfo import ZoneInfo
def evaluate(c,symbol):
    rows=c.execute("SELECT ts,price FROM quote_history WHERE symbol=? AND source='Alpaca IEX 5Min' ORDER BY ts",(symbol,)).fetchall()
    sessions={}
    for ts,p in rows:
        d=datetime.fromtimestamp(ts,ZoneInfo("America/New_York"))
        if p>0 and d.weekday()<5 and 570<=d.hour*60+d.minute<960:sessions.setdefault(d.date(),[]).append((ts,p))
    results=[];prev=None
    for day,bars in sorted(sessions.items()):
        if prev and len(bars)>=12:
            for i in range(6,len(bars)-2):
                p=bars[i][1];low=min(x[1] for x in bars[i-6:i+1])
                if p/prev-1<=-.02 and p/low-1>=.005 and p>bars[i-3][1]:
                    entry=bars[i+1][1];exit=bars[-1][1]
                    for _,v in bars[i+2:]:
                        if v/entry-1>=.01 or v/entry-1<=-.0075:exit=v;break
                    results.append((exit/entry-1)*100-.2);break
        if bars:prev=bars[-1][1]
    return {"trades":len(results),"positive":sum(x>0 for x in results),"mean_net_pct":sum(results)/len(results) if results else None,"assumed_cost_pct":.2,"note":"Simulación exploratoria con cierres de barras, una operación por sesión, sin garantía ni validación fuera de muestra."}
