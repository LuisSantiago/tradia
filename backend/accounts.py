import os,secrets,hashlib,hmac,time,re
from contextlib import closing
from fastapi import HTTPException
def setup(c):
    c.execute("CREATE TABLE IF NOT EXISTS accounts(id INTEGER PRIMARY KEY,email TEXT UNIQUE,password TEXT,role TEXT NOT NULL,google_sub TEXT UNIQUE)")
    c.execute("CREATE TABLE IF NOT EXISTS sessions(token TEXT PRIMARY KEY,user_id INTEGER NOT NULL,expires INTEGER NOT NULL)")
    c.execute("INSERT OR IGNORE INTO accounts(id,email,role) VALUES(1,?,'admin')",("local-admin",))
    if "user_id" not in [r[1] for r in c.execute("PRAGMA table_info(trades)")]:
        c.execute("ALTER TABLE trades ADD COLUMN user_id INTEGER NOT NULL DEFAULT 1")
    c.execute("CREATE INDEX IF NOT EXISTS trades_user ON trades(user_id,created)")
def digest(s):return hashlib.sha256(s.encode()).hexdigest()
def password_hash(p):
    salt=secrets.token_hex(16)
    return salt+":"+hashlib.scrypt(p.encode(),salt=bytes.fromhex(salt),n=16384,r=8,p=1).hex()
def verify(p,stored):
    if not stored:return False
    salt,value=stored.split(":")
    return hmac.compare_digest(value,hashlib.scrypt(p.encode(),salt=bytes.fromhex(salt),n=16384,r=8,p=1).hex())
def identity(db,token):
    if not token:return None
    with closing(db()) as c:
        row=c.execute("SELECT a.id,a.email,a.role FROM accounts a JOIN sessions s ON a.id=s.user_id WHERE s.token=? AND s.expires>?",(digest(token),int(time.time()))).fetchone()
        return dict(row) if row else None
def issue(db,uid,response):
    token=secrets.token_urlsafe(32)
    with closing(db()) as c,c:
        c.execute("DELETE FROM sessions WHERE expires<=?",(int(time.time()),))
        c.execute("INSERT INTO sessions VALUES(?,?,?)",(digest(token),uid,int(time.time())+604800))
    response.set_cookie("tradia_session",token,max_age=604800,httponly=True,secure=True,samesite="lax",path="/")
def email_valid(email):return len(email)<=254 and bool(re.fullmatch(r"[^\s@]+@[^\s@]+\.[^\s@]+",email))
