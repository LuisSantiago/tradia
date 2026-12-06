import os,time,smtplib,ssl,logging
from email.message import EmailMessage
from contextlib import closing
from fastapi import HTTPException

def send_request(db,email,name,plan):
    host=os.getenv("SMTP_HOST")
    user=os.getenv("SMTP_USER")
    password=os.getenv("SMTP_PASSWORD")
    sender=os.getenv("SMTP_FROM") or user
    if not all((host,user,password,sender)):
        raise HTTPException(503,"Las solicitudes no están disponibles temporalmente.")
    now=int(time.time())
    with closing(db()) as c,c:
        c.execute("CREATE TABLE IF NOT EXISTS beta_requests(email TEXT PRIMARY KEY, ts INTEGER NOT NULL)")
        count=c.execute("SELECT COUNT(*) FROM beta_requests WHERE ts>?",(now-3600,)).fetchone()[0]
        if count>=20:raise HTTPException(429,"Inténtalo más tarde.")
        claim=c.execute("INSERT INTO beta_requests(email,ts) VALUES(?,?) ON CONFLICT(email) DO UPDATE SET ts=excluded.ts WHERE beta_requests.ts<?",(email,now,now-86400))
        if not claim.rowcount:raise HTTPException(429,"Ya se ha enviado una solicitud recientemente.")
    try:
        msg=EmailMessage()
        msg["From"]=sender
        msg["To"]="xtravagancia@gmail.com"
        msg["Reply-To"]=email
        msg["Subject"]="Tradia | Solicitud de acceso a la beta"
        msg.set_content(f"Nombre: {name}\nCorreo: {email}\nPlan de interés: {plan}\n")
        port=int(os.getenv("SMTP_PORT","587"))
        context=ssl.create_default_context()
        if port==465:
            with smtplib.SMTP_SSL(host,port,timeout=15,context=context) as smtp:
                smtp.login(user,password)
                smtp.send_message(msg)
        else:
            with smtplib.SMTP(host,port,timeout=15) as smtp:
                smtp.starttls(context=context)
                smtp.login(user,password)
                smtp.send_message(msg)
    except Exception:
        logging.exception("Beta request delivery failed")
        with closing(db()) as c,c:
            c.execute("DELETE FROM beta_requests WHERE email=? AND ts=?",(email,now))
        raise HTTPException(503,"No hemos podido enviar tu solicitud. Inténtalo más tarde.")
