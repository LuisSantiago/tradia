"""Read-only home signals and historical illustrations; no forecast guarantee."""
import math
import statistics
import time
from collections import defaultdict
from contextlib import closing
from datetime import datetime, timezone

# Established-company screening universe, NOT a solvency assessment.
ESTABLISHED = set("MSFT AAPL GOOGL MA V IBM JNJ PG KO PEP WMT COST CSCO JPM XOM CVX ASML TSM".split())

def day(ts):
    return datetime.fromtimestamp(ts, timezone.utc).date().isoformat()

def clean(rows):
    groups = defaultdict(dict)
    for ts, price, currency, source in rows:
        if price and price > 0 and math.isfinite(price) and currency in ("EUR", "USD") and source:
            groups[(currency, source)][day(ts)] = (ts, float(price))
    if not groups:
        return None, None, []
    (currency, source), items = max(groups.items(), key=lambda x: (max(v[0] for v in x[1].values()) // 86400, len(x[1]), str(x[0])))
    return currency, source, sorted(items.values())

def signal(prices):
    if len(prices) < 35:
        return None
    returns = [b / a - 1 for a, b in zip(prices, prices[1:])]
    drop = returns[-1]
    vol = statistics.stdev(returns[-30:])
    if not -.04 <= drop <= -.005 or vol > .025 or prices[-1] < statistics.mean(prices[-30:]) * .97:
        return None
    # Compare historical similar pullbacks, using non-overlapping 5-session windows.
    hits = total = 0
    i = 30
    while i + 5 < len(prices) - 1:
        d = prices[i] / prices[i-1] - 1
        if -.04 <= d <= -.005 and prices[i] >= statistics.mean(prices[i-29:i+1]) * .97:
            past_vol = statistics.stdev(returns[i-30:i])
            if past_vol <= .025:
                total += 1
                hits += prices[i+5] > prices[i]
                i += 5
        i += 1
    if total < 10 or hits / total < .65:
        return None
    return {"change": round(drop * 100, 2), "hits": hits, "samples": total,
            "historical_rate": round(hits / total * 100), "volatility": round(vol*100, 2)}

def home(db, names, include_signals=True):
    now = time.time()
    picks, examples = [], []
    with closing(db()) as c, c:
        from .radar import setup
        setup(c)
        for symbol, name in names.items():
            raw = c.execute("SELECT ts,price,currency,source FROM daily_history WHERE symbol=? AND ts>=? AND ts<=? ORDER BY ts", (symbol, int(now)-370*86400, int(now))).fetchall()
            currency, source, rows = clean(raw)
            if len(rows) < 2 or now - rows[-1][0] > 5*86400:
                continue
            end_ts, end_price = rows[-1]
            prices = [p for _, p in rows]
            for sessions in (1, 5, 20):
                if len(rows) <= sessions:
                    continue
                start_ts, start_price = rows[-1-sessions]
                if end_ts-start_ts > (sessions*3+4)*86400:
                    continue
                pct = (end_price/start_price-1)*100
                examples.append({"symbol":symbol, "name":name, "sessions":sessions,
                    "start":day(start_ts), "end":day(end_ts), "currency":currency,
                    "source":source, "change":round(pct,4)})
            if include_signals and symbol in ESTABLISHED:
                result = signal(prices)
                if result and all(b[0]-a[0]<=7*86400 for a,b in zip(rows[-35:],rows[-34:])):
                    picks.append(dict(result, symbol=symbol, name=name, date=day(end_ts), source=source))
    picks.sort(key=lambda x:(-x["historical_rate"],-x["samples"],x["volatility"]))
    examples.sort(key=lambda x:(x["sessions"],x["symbol"]))
    return {"picks":picks[:5], "examples":examples, "generated":int(now), "fundamentals_verified":False}
