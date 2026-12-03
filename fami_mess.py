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
        password TEXT NOT NULL)""")
    con.execute("""CREATE TABLE IF NOT EXISTS messages (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        sender_id INTEGER NOT NULL,
        receiver_id INTEGER NOT NULL,
        text TEXT NOT NULL,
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
    if row is None:
        raise HTTPException(401, "неверный логин или пароль")
    return row["id"]

class Creds(BaseModel):
    username: str
    password: str

@app.post("/register")
def register(c: Creds):
    con = db()
    try:
        con.execute("INSERT INTO users (username, password) VALUES (?, ?)", (c.username, c.password))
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
    rows = con.execute("SELECT id, username FROM users WHERE id != ?", (uid,)).fetchall()
    con.close()
    result = []
    for r in rows:
        result.append({
            "id": r["id"],
            "username": r["username"],
            "online": r["id"] in online
        })
    return result

@app.get("/history")
def history(with_user: int, limit: int = 50, uid: int = Depends(get_user)):
    con = db()
    rows = con.execute("""SELECT sender_id, text, created_at FROM messages
        WHERE (sender_id=? AND receiver_id=?) OR (sender_id=? AND receiver_id=?)
        ORDER BY id DESC LIMIT ?""",
        (uid, with_user, with_user, uid, limit)).fetchall()
    con.close()
    return [{"from": r["sender_id"], "text": r["text"], "at": r["created_at"]} for r in reversed(rows)]

async def broadcast_status(uid: int, is_online: bool):
    async with lock:
        for sock in online.values():
            try:
                await sock.send_json({"type": "status", "user_id": uid, "online": is_online})
            except Exception:
                pass

@app.websocket("/ws")
async def ws(sock: WebSocket):
    await sock.accept()
    try:
        hello = json.loads(await sock.receive_text())
    except Exception:
        await sock.close(); return
    
    con = db()
    row = con.execute("SELECT id FROM users WHERE username=? AND password=?", 
                      (hello.get("username",""), hello.get("password",""))).fetchone()
    if row is None:
        con.close(); await sock.send_json({"error": "auth"}); await sock.close(); return
    
    uid = row["id"]
    pending = con.execute("""SELECT id, sender_id, text, created_at FROM messages
        WHERE receiver_id=? AND delivered=0 ORDER BY id""", (uid,)).fetchall()
    con.close()

    async with lock:
        online[uid] = sock
    
    await broadcast_status(uid, True)

    for p in pending:
        await sock.send_json({"from": p["sender_id"], "text": p["text"], "at": p["created_at"]})
        c = db(); c.execute("UPDATE messages SET delivered=1 WHERE id=?", (p["id"],)); c.commit(); c.close()

    try:
        while True:
            data = json.loads(await sock.receive_text())
            text = (data.get("text") or "").strip()
            to = int(data.get("to", 0))
            if not text or not to or to == uid:
                continue
            
            now = datetime.now(timezone.utc).isoformat()
            c = db()
            cur = c.execute("""INSERT INTO messages (sender_id, receiver_id, text, created_at, delivered)
                VALUES (?,?,?,?,0)""", (uid, to, text, now))
            mid = cur.lastrowid
            c.commit(); c.close()
            
            async with lock:
                target = online.get(to)
            if target:
                try:
                    await target.send_json({"from": uid, "text": text, "at": now})
                    c = db(); c.execute("UPDATE messages SET delivered=1 WHERE id=?", (mid,))
                    c.commit(); c.close()
                except Exception:
                    pass
    except WebSocketDisconnect:
        pass
    finally:
        async with lock:
            if online.get(uid) is sock:
                online.pop(uid, None)
        await broadcast_status(uid, False)

app.mount("/app", StaticFiles(directory="static", html=True), name="app")

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run(app, host="0.0.0.0", port=port)
