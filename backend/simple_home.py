"""Read-only home signals and historical illustrations; no forecast guarantee."""
import math
import statistics
import time
from collections import defaultdict
from contextlib import closing
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

# Established-company screening universe, NOT a solvency assessment.
ESTABLISHED = set("MSFT AAPL GOOGL MA V IBM JNJ PG KO PEP WMT COST CSCO JPM XOM CVX ASML TSM".split())

def day(ts, tz=timezone.utc):
    return datetime.fromtimestamp(ts, tz).date().isoformat()

def clean(rows, tz=timezone.utc):
    groups = defaultdict(dict)
    for ts, price, currency, source in rows:
        if price and price > 0 and math.isfinite(price) and currency in ("EUR", "USD", "CHF") and source and source.endswith(" Daily"):
            groups[(currency, source)][day(ts, tz)] = (ts, float(price))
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

def trend_scenarios(prices):
    """Conditional extrapolation of recent price behavior, not a prediction."""
    if len(prices) < 9:
        return []
    recent = prices[-61:]
    if any(not math.isfinite(p) or p <= 0 for p in recent):
        return []
    # Exclude discontinuities that can be caused by splits or extraordinary events.
    if any(abs(b / a - 1) > .15 for a, b in zip(recent, recent[1:])):
        return []
    scenarios = []
    for horizon in (1, 5):
        changes = [(recent[i] / recent[i-horizon] - 1) * 100
                   for i in range(len(recent)-1, horizon-1, -horizon)]
        if len(changes) < 8:
            continue
        low, _, high = statistics.quantiles(changes, n=4, method="inclusive")
        scenarios.append({"sessions":horizon, "change":round(statistics.median(changes),4),
                          "low":round(low,4), "high":round(high,4),
                          "worst":round(min(changes),4), "samples":len(changes)})
    return scenarios

def home(db, names, include_signals=True):
    now = time.time()
    picks, examples, projections = [], [], []
    from . import providers
    quotes = providers.read(db)
    with closing(db()) as c, c:
        from .radar import setup
        setup(c)
        for symbol, name in names.items():
            raw = c.execute("SELECT ts,price,currency,source FROM daily_history WHERE symbol=? AND ts>=? AND ts<=? ORDER BY ts", (symbol, int(now)-370*86400, int(now))).fetchall()
            tz = ZoneInfo("Europe/Zurich" if symbol.endswith(".SW") else "Europe/Madrid" if symbol in providers.EU else "America/New_York")
            currency, source, rows = clean(raw, tz)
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
                    "start":day(start_ts, tz), "end":day(end_ts, tz), "currency":currency,
                    "source":source, "change":round(pct,4)})
            q = quotes.get(symbol, {})
            stamp = providers.stamp(q)
            p, prev = q.get("latestTrade", {}).get("p"), q.get("prevDailyBar", {}).get("c")
            if (stamp and 0 <= now-stamp <= 1800 and q.get("kind") != "eod"
                    and q.get("currency") == currency and p and prev and p > 0 and prev > 0
                    and day(stamp, tz) > day(end_ts, tz) and day(stamp, tz) == day(now, tz)
                    and abs(prev/end_price-1) <= .005):
                examples.append({"symbol":symbol, "name":name, "sessions":1,
                    "start":day(end_ts, tz), "end":day(stamp, tz), "currency":currency,
                    "source":q.get("source") or source, "change":round((p/prev-1)*100,4),
                    "intraday":True, "timestamp":stamp})
            if include_signals:
                if len(rows) >= 9 and now-end_ts <= 5*86400 and all(
                        b[0]-a[0]<=5*86400 for a,b in zip(rows[-61:][:-1], rows[-61:][1:])):
                    for scenario in trend_scenarios(prices):
                        projections.append(dict(scenario, symbol=symbol, name=name,
                                                currency=currency, source=source, date=day(end_ts,tz),
                                                reference_price=p if p and p>0 and q.get("currency")==currency and stamp>=end_ts and 0<=now-stamp<=4*86400 else end_price,
                                                reference_ts=stamp if p and p>0 and q.get("currency")==currency and stamp>=end_ts and 0<=now-stamp<=4*86400 else end_ts,
                                                reference_source=q.get("source") if p and p>0 and q.get("currency")==currency and stamp>=end_ts and 0<=now-stamp<=4*86400 else source))
                result = signal(prices) if symbol in ESTABLISHED else None
                if result and all(b[0]-a[0]<=7*86400 for a,b in zip(rows[-35:],rows[-34:])):
                    picks.append(dict(result, symbol=symbol, name=name, date=day(end_ts, tz), source=source))
    picks.sort(key=lambda x:(-x["historical_rate"],-x["samples"],x["volatility"]))
    examples.sort(key=lambda x:(not x.get("intraday"),x["sessions"],x["symbol"]))
    return {"picks":picks[:5], "examples":examples, "projections":projections, "generated":int(now), "fundamentals_verified":False}
