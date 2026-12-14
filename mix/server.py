# server.py
import json, sqlite3, hashlib, time, os
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
import uvicorn

app = FastAPI()
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

DB = "mix.db"
conn = sqlite3.connect(DB, check_same_thread=False)
conn.execute("""CREATE TABLE IF NOT EXISTS users (
  nick TEXT PRIMARY KEY, password TEXT, number TEXT UNIQUE,
  blocked INTEGER DEFAULT 0, is_admin INTEGER DEFAULT 0)""")
conn.execute("""CREATE TABLE IF NOT EXISTS messages (
  id INTEGER PRIMARY KEY AUTOINCREMENT, from_nick TEXT, to_nick TEXT,
  text TEXT, ts INTEGER)""")
conn.commit()

clients = {}
online = {}

def hash_pw(p): return hashlib.sha256(p.encode()).hexdigest()

def next_number():
    cur = conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]
    return f"MIX-{100000 + cur + 1}"

@app.get("/")
async def index():
    return FileResponse("index.html")

@app.post("/register")
async def register(payload: dict):
    nick = (payload.get("nick") or "").strip()
    pw = payload.get("password") or ""
    if not nick or not pw: return {"ok": False, "error": "Ник и пароль обязательны"}
    if not nick.replace("_","").isalnum(): return {"ok": False, "error": "Только буквы, цифры, _"}
    cur = conn.execute("SELECT nick FROM users WHERE nick=?", (nick,))
    if cur.fetchone(): return {"ok": False, "error": "Ник уже занят"}
    num = next_number()
    is_admin = 1 if nick == "admin" else 0
    conn.execute("INSERT INTO users (nick,password,number,is_admin) VALUES (?,?,?,?)",
                 (nick, hash_pw(pw), num, is_admin))
    conn.commit()
    return {"ok": True, "number": num, "is_admin": bool(is_admin)}

@app.post("/login")
async def login(payload: dict):
    nick = (payload.get("nick") or "").strip()
    pw = payload.get("password") or ""
    cur = conn.execute("SELECT password,number,blocked,is_admin FROM users WHERE nick=?", (nick,))
    row = cur.fetchone()
    if not row or row[0] != hash_pw(pw): return {"ok": False, "error": "Неверный ник или пароль"}
    if row[2]: return {"ok": False, "error": "Вы заблокированы"}
    return {"ok": True, "number": row[1], "is_admin": bool(row[3])}

@app.get("/users")
async def users():
    cur = conn.execute("SELECT nick,number,blocked FROM users")
    return [{"nick": r[0], "number": r[1], "blocked": bool(r[2])} for r in cur.fetchall()]

@app.post("/admin/block")
async def admin_block(payload: dict):
    nick = payload.get("nick")
    conn.execute("UPDATE users SET blocked=1 WHERE nick=?", (nick,))
    conn.commit(); return {"ok": True}

@app.post("/admin/unblock")
async def admin_unblock(payload: dict):
    nick = payload.get("nick")
    conn.execute("UPDATE users SET blocked=0 WHERE nick=?", (nick,))
    conn.commit(); return {"ok": True}

@app.post("/admin/rename")
async def admin_rename(payload: dict):
    old = payload.get("old"); new = payload.get("new")
    if not old or not new: return {"ok": False, "error": "Укажите старый и новый ник"}
    cur = conn.execute("SELECT nick FROM users WHERE nick=?", (new,))
    if cur.fetchone(): return {"ok": False, "error": "Новый ник занят"}
    conn.execute("UPDATE users SET nick=? WHERE nick=?", (new, old))
    conn.commit(); return {"ok": True}

@app.post("/admin/messages")
async def admin_messages(payload: dict):
    a = payload.get("a"); b = payload.get("b")
    cur = conn.execute("""SELECT from_nick,to_nick,text,ts FROM messages
        WHERE (from_nick=? AND to_nick=?) OR (from_nick=? AND to_nick=?)
        ORDER BY ts ASC""", (a,b,b,a))
    return [{"from":r[0],"to":r[1],"text":r[2],"ts":r[3]} for r in cur.fetchall()]

@app.websocket("/ws")
async def ws(ws: WebSocket):
    await ws.accept()
    nick = None
    try:
        while True:
            raw = await ws.receive_text()
            msg = json.loads(raw)
            t = msg.get("type")
            if t == "hello":
                nick = msg.get("nick")
                clients[ws] = nick
                online[nick] = ws
                await ws.send_text(json.dumps({"type":"hello_ok","nick":nick}))
            elif t == "message":
                to = msg.get("to"); text = msg.get("text","")
                from_nick = clients.get(ws)
                if not from_nick: continue
                cur = conn.execute("SELECT blocked FROM users WHERE nick=?", (from_nick,))
                r = cur.fetchone()
                if r and r[0]:
                    await ws.send_text(json.dumps({"type":"error","text":"Вы заблокированы"}))
                    continue
                conn.execute("INSERT INTO messages (from_nick,to_nick,text,ts) VALUES (?,?,?,?)",
                             (from_nick, to, text, int(time.time()*1000)))
                conn.commit()
                out = json.dumps({"type":"message","from":from_nick,"to":to,"text":text})
                if to in online:
                    await online[to].send_text(out)
                await ws.send_text(out)
            elif t == "history":
                a = msg.get("a"); b = msg.get("b")
                cur = conn.execute("""SELECT from_nick,to_nick,text,ts FROM messages
                    WHERE (from_nick=? AND to_nick=?) OR (from_nick=? AND to_nick=?)
                    ORDER BY ts ASC""", (a,b,b,a))
                rows = [{"from":r[0],"to":r[1],"text":r[2],"ts":r[3]} for r in cur.fetchall()]
                await ws.send_text(json.dumps({"type":"history","messages":rows}))
            elif t == "call":
                to = msg.get("to")
                if to in online:
                    await online[to].send_text(json.dumps({"type":"call","from":clients.get(ws),"sdp":msg.get("sdp")}))
            elif t == "answer":
                to = msg.get("to")
                if to in online:
                    await online[to].send_text(json.dumps({"type":"answer","from":clients.get(ws),"sdp":msg.get("sdp")}))
            elif t == "ice":
                to = msg.get("to")
                if to in online:
                    await online[to].send_text(json.dumps({"type":"ice","from":clients.get(ws),"candidate":msg.get("candidate")}))
            elif t == "hangup":
                to = msg.get("to")
                if to in online:
                    await online[to].send_text(json.dumps({"type":"hangup","from":clients.get(ws)}))
    except WebSocketDisconnect:
        if nick: online.pop(nick, None)
        clients.pop(ws, None)

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run(app, host="0.0.0.0", port=port)
