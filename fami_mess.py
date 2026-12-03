import asyncio, hashlib, json, re, sqlite3
from datetime import datetime, timezone
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect, Depends
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
import uvicorn, os

DB = "fami_mess.db"
online: dict[int, WebSocket] = {}
lock = asyncio.Lock()

def db():
    con = sqlite3.connect(DB)
    con.row_factory = sqlite3.Row
    return con

def h(p: str) -> str:
    return p  # TEMPORARY: plain text, hashing disabled for testing

def init_db():
    con = db()
    con.execute("""CREATE TABLE IF NOT EXISTS users (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        username TEXT UNIQUE NOT NULL,
        password TEXT NOT NULL)""")
    cols = [r["name"] for r in con.execute("PRAGMA table_info(users)")]
    if "phone" not in cols:
        con.execute("ALTER TABLE users ADD COLUMN phone TEXT")
    con.execute("CREATE UNIQUE INDEX IF NOT EXISTS users_phone ON users(phone) WHERE phone IS NOT NULL")
    con.execute("""CREATE TABLE IF NOT EXISTS messages (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        sender_id INTEGER NOT NULL,
        receiver_id INTEGER NOT NULL,
        text TEXT NOT NULL,
        created_at TEXT NOT NULL,
        delivered INTEGER NOT NULL DEFAULT 0)""")
    con.commit(); con.close()

app = FastAPI()

async def broadcast(payload: dict, skip: int | None = None):
    async with lock:
        targets = [s for k, s in online.items() if k != skip]
    for t in targets:
        try:
            await t.send_json(payload)
        except Exception:
            pass
security = HTTPBasic()

def norm_phone(v: str) -> str:
    """Digits only, keeps a leading + ; returns '' if it doesn't look like a phone number."""
    v = (v or "").strip()
    d = re.sub(r"\D", "", v)
    return d if 7 <= len(d) <= 15 and re.fullmatch(r"[+\d\s()\-.]+", v) else ""

def find_or_create_user(login: str, password: str) -> int:
    # TEMPORARY testing bypass: password is ignored; unknown users are created on the fly.
    # `login` is a phone number or a username.
    login = (login or "").strip()
    if not login:
        raise HTTPException(401, "неверный логин или пароль")
    phone = norm_phone(login)
    con = db()
    row = None
    if phone:
        row = con.execute("SELECT id FROM users WHERE phone=?", (phone,)).fetchone()
    if row is None:
        row = con.execute("SELECT id FROM users WHERE username=?", (login,)).fetchone()
    if row is None:
        name = login
        try:
            cur = con.execute("INSERT INTO users (username,password,phone) VALUES (?,?,?)",
                              (name, h(password or ""), phone or None))
            con.commit()
        except sqlite3.IntegrityError:
            con.close(); raise HTTPException(401, "неверный логин или пароль")
        uid = cur.lastrowid
    else:
        uid = row["id"]
    con.close()
    return uid

def get_user(cred: HTTPBasicCredentials = Depends(security)) -> int:
    return find_or_create_user(cred.username, cred.password)

class Creds(BaseModel):
    username: str
    password: str
    phone: str = ""

@app.post("/register")
def register(c: Creds):
    name = c.username.strip()
    phone = norm_phone(c.phone)
    if c.phone.strip() and not phone:
        raise HTTPException(400, "неверный номер телефона")
    if not phone:
        raise HTTPException(400, "укажи номер телефона")
    if not name:
        name = "+" + phone
    con = db()
    try:
        cur = con.execute("INSERT INTO users (username,password,phone) VALUES (?,?,?)",
                          (name, h(c.password), phone))
        con.commit()
    except sqlite3.IntegrityError:
        con.close(); raise HTTPException(400, "имя или номер уже заняты")
    con.close()
    return {"ok": True, "id": cur.lastrowid}

@app.get("/me")
def me(uid: int = Depends(get_user)):
    return {"id": uid}

@app.get("/users")
def users(uid: int = Depends(get_user)):
    con = db()
    rows = con.execute("SELECT id, username, phone FROM users WHERE id != ?", (uid,)).fetchall()
    con.close()
    return [{"id": r["id"], "username": r["username"], "phone": r["phone"],
             "online": r["id"] in online} for r in rows]

@app.get("/history")
def history(with_user: int, limit: int = 100, uid: int = Depends(get_user)):
    con = db()
    rows = con.execute("""SELECT id, sender_id, text, created_at, delivered FROM messages
        WHERE (sender_id=? AND receiver_id=?) OR (sender_id=? AND receiver_id=?)
        ORDER BY id DESC LIMIT ?""",
        (uid, with_user, with_user, uid, limit)).fetchall()
    con.close()
    return [{"id": r["id"], "from": r["sender_id"], "text": r["text"], "at": r["created_at"],
             "delivered": bool(r["delivered"])}
            for r in reversed(rows)]

@app.websocket("/ws")
async def ws(sock: WebSocket):
    await sock.accept()
    try:
        hello = json.loads(await sock.receive_text())
    except Exception:
        await sock.close(); return
    try:
        uid = find_or_create_user(hello.get("username",""), hello.get("password",""))
    except HTTPException:
        await sock.send_json({"error": "auth"}); await sock.close(); return
    con = db()
    pending = con.execute("""SELECT id, sender_id, text, created_at FROM messages
        WHERE receiver_id=? AND delivered=0 ORDER BY id""", (uid,)).fetchall()
    con.close()

    async with lock:
        old = online.get(uid)
        online[uid] = sock
    if old is not None:
        try: await old.close()
        except Exception: pass
    await broadcast({"presence": {"id": uid, "online": True}}, skip=uid)
    for p in pending:
        await sock.send_json({"id": p["id"], "from": p["sender_id"], "to": uid, "text": p["text"], "at": p["created_at"]})
        c = db(); c.execute("UPDATE messages SET delivered=1 WHERE id=?", (p["id"],)); c.commit(); c.close()
        async with lock:
            snd = online.get(p["sender_id"])
        if snd:
            try:
                await snd.send_json({"delivered_ids": [p["id"]]})
            except Exception:
                pass

    try:
        while True:
            data = json.loads(await sock.receive_text())
            if data.get("ping"):
                await sock.send_json({"pong": 1}); continue
            text = (data.get("text") or "").strip()
            to = int(data.get("to", 0))
            if not text or not to or to == uid:
                continue
            now = datetime.now(timezone.utc).isoformat()
            c = db()
            cur = c.execute("""INSERT INTO messages (sender_id,receiver_id,text,created_at,delivered)
                VALUES (?,?,?,?,0)""", (uid, to, text, now))
            mid = cur.lastrowid
            c.commit(); c.close()
            async with lock:
                target = online.get(to)
            delivered = False
            if target:
                try:
                    await target.send_json({"id": mid, "from": uid, "to": to, "text": text, "at": now})
                    c = db(); c.execute("UPDATE messages SET delivered=1 WHERE id=?", (mid,))
                    c.commit(); c.close()
                    delivered = True
                except Exception:
                    pass
            await sock.send_json({"id": mid, "from": uid, "to": to, "text": text, "at": now,
                                  "delivered": delivered})
    except WebSocketDisconnect:
        pass
    finally:
        async with lock:
            gone = online.get(uid) is sock
            if gone:
                online.pop(uid, None)
        if gone:
            await broadcast({"presence": {"id": uid, "online": False}})

init_db()
from fastapi.responses import RedirectResponse
@app.get("/", include_in_schema=False)
def root():
    return RedirectResponse("/app/")

app.mount("/app", StaticFiles(directory="static", html=True), name="app")

if __name__ == "__main__":
    init_db()
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run(app, host="0.0.0.0", port=port)
