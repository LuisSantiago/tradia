import time,math, re
from html.parser import HTMLParser
from urllib.parse import urlparse
from datetime import datetime
import xml.etree.ElementTree as ET
import httpx

class QuoteParser(HTMLParser):
    def __init__(self,symbol):
        super().__init__();self.symbol=symbol;self.fields={}
    def handle_starttag(self,tag,attrs):
        a=dict(attrs)
        if tag=="fin-streamer" and a.get("data-symbol")==self.symbol and a.get("data-value"):
            self.fields[a.get("data-field")]=a["data-value"]

async def scrape(client,symbol,currency):
    r=await client.get("https://finance.yahoo.com/quote/"+symbol+"/",headers={"User-Agent":"Tradia personal market dashboard"},follow_redirects=False)
    r.raise_for_status()
    parser=QuoteParser(symbol);parser.feed(r.text)
    f=parser.fields
    p=float(f["regularMarketPrice"]);ts=int(float(f["regularMarketTime"]))
    if not math.isfinite(p) or p<=0 or not 0<ts<=time.time():raise ValueError("Invalid quote")
    prev=f.get("regularMarketPreviousClose")
    return p,ts,float(prev) if prev else None

async def news(symbol,name):
    async with httpx.AsyncClient(timeout=10) as client:
        r=await client.get("https://news.google.com/rss/search",params={"q":'"'+name.replace(" (ADR)","")+'" bolsa acciones when:7d',"hl":"es","gl":"ES","ceid":"ES:es"})
        r.raise_for_status()
    root=ET.fromstring(r.content)
    items=[]
    for e in root.findall("./channel/item")[:12]:
        link=e.findtext("link","")
        if urlparse(link).scheme!="https":continue
        items.append({"title":e.findtext("title",""),"url":link,"published":e.findtext("pubDate",""),"source":e.findtext("source","")})
    return items
