import asyncio, json, sqlite3, os
from datetime import datetime, timezone
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect, Depends
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
import uvicorn

DB = "fami_mess.db"
online: dict[int, WebSocket] = {}
lock = asyncio.Lock()

def db():
    con = sqlite3.connect(DB)
    con.row_factory = sqlite3.Row
    return con

def init_db():
    con = db()
    con.execute("""CREATE TABLE IF NOT EXISTS users (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        username TEXT UNIQUE NOT NULL,
        password TEXT NOT NULL,
        avatar TEXT DEFAULT '👤')""")
    con.execute("""CREATE TABLE IF NOT EXISTS messages (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        sender_id INTEGER NOT NULL,
        receiver_id INTEGER NOT NULL,
        text TEXT,
        media TEXT,
        created_at TEXT NOT NULL,
        delivered INTEGER NOT NULL DEFAULT 0)""")
    con.commit(); con.close()

init_db()

app = FastAPI()
security = HTTPBasic()

def get_user(cred: HTTPBasicCredentials = Depends(security)) -> int:
    con = db()
    row = con.execute("SELECT id FROM users WHERE username=? AND password=?", (cred.username, cred.password)).fetchone()
    con.close()
    if row is None: raise HTTPException(401, "неверный логин или пароль")
    return row["id"]

class Creds(BaseModel):
    username: str
    password: str
    avatar: str = '👤'

@app.post("/register")
def register(c: Creds):
    con = db()
    try:
        con.execute("INSERT INTO users (username, password, avatar) VALUES (?, ?, ?)", (c.username, c.password, c.avatar))
        con.commit()
    except sqlite3.IntegrityError:
        con.close(); raise HTTPException(400, "имя занято")
    con.close()
    return {"ok": True}

@app.get("/me")
def me(uid: int = Depends(get_user)):
    return {"id": uid}

@app.get("/users")
def users(uid: int = Depends(get_user)):
    con = db()
    rows = con.execute("SELECT id, username, avatar FROM users WHERE id != ?", (uid,)).fetchall()
    con.close()
    return [{"id": r["id"], "username": r["username"], "avatar": r["avatar"], "online": r["id"] in online} for r in rows]

@app.get("/history")
def history(with_user: int, limit: int = 100, uid: int = Depends(get_user)):
    con = db()
    rows = con.execute("""SELECT id, sender_id, text, media, created_at FROM messages
        WHERE (sender_id=? AND receiver_id=?) OR (sender_id=? AND receiver_id=?)
        ORDER BY id DESC LIMIT ?""", (uid, with_user, with_user, uid, limit)).fetchall()
    con.close()
    return [{"id": r["id"], "from": r["sender_id"], "text": r["text"], "media": r["media"], "at": r["created_at"]} for r in reversed(rows)]

@app.delete("/messages/{msg_id}")
def delete_msg(msg_id: int, uid: int = Depends(get_user)):
    con = db()
    con.execute("DELETE FROM messages WHERE id=? AND sender_id=?", (msg_id, uid))
    con.commit(); con.close()
    return {"ok": True}

async def broadcast_status(uid: int, is_online: bool):
    async with lock:
        for sock in online.values():
            try: await sock.send_json({"type": "status", "user_id": uid, "online": is_online})
            except: pass

@app.websocket("/ws")
async def ws(sock: WebSocket):
    await sock.accept()
    try: hello = json.loads(await sock.receive_text())
    except: await sock.close(); return
    
    con = db()
    row = con.execute("SELECT id FROM users WHERE username=? AND password=?", (hello.get("username",""), hello.get("password",""))).fetchone()
    if row is None:
        con.close(); await sock.send_json({"error": "auth"}); await sock.close(); return
    uid = row["id"]
    con.close()

    async with lock: online[uid] = sock
    await broadcast_status(uid, True)

    try:
        while True:
            data = json.loads(await sock.receive_text())
            
            if data.get("type") == "typing":
                async with lock: target = online.get(int(data.get("to", 0)))
                if target: await target.send_json({"type": "typing", "from": uid})
                continue

            text = data.get("text")
            media = data.get("media")
            to = int(data.get("to", 0))
            if not text and not media: continue
            if not to or to == uid: continue
            
            now = datetime.now(timezone.utc).isoformat()
            c = db()
            cur = c.execute("""INSERT INTO messages (sender_id, receiver_id, text, media, created_at, delivered)
                VALUES (?,?,?,?,?,0)""", (uid, to, text, media, now))
            mid = cur.lastrowid
            c.commit(); c.close()
            
            async with lock: target = online.get(to)
            if target:
                try:
                    await target.send_json({"type": "msg", "id": mid, "from": uid, "text": text, "media": media, "at": now})
                    c = db(); c.execute("UPDATE messages SET delivered=1 WHERE id=?", (mid,)); c.commit(); c.close()
                except: pass
    except WebSocketDisconnect: pass
    finally:
        async with lock:
            if online.get(uid) is sock: online.pop(uid, None)
        await broadcast_status(uid, False)

app.mount("/app", StaticFiles(directory="static", html=True), name="app")

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", 8000)))
