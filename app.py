"""Anime Chess — online server (WebSocket relay + PostgreSQL).

Ishga tushirish:
    .venv\\Scripts\\python.exe -m uvicorn app:app --host 0.0.0.0 --port 8765

Muhit o'zgaruvchilari:
    DATABASE_URL  — PostgreSQL ulanish satri (parol pgpass.conf dan olinadi)
    PORT          — hosting uchun (Render/Railway kabi xizmatlar beradi)

Protokol (JSON matn, /ws):
  C->S  {"type":"create","name","token","mode":"full"}
        <- {"type":"room","code","seat":0,"token","name","mode","status"}
  C->S  {"type":"join","code","name","token"}
        <- {"type":"room","code","seat":1,"token","name","mode","status","opponent","moves":[...]}
            raqibga {"type":"peer","online":true,"seat":1,"name"}
  C->S  {"type":"resume","code","token"}      (qayta ulanish)
        <- {"type":"room",...,"moves":[...]}
  C->S  {"type":"relay","data":{...}}         -> raqibga {"type":"relay","data":{...}}
            data.type == "move"  -> moves jadvaliga yoziladi
            data.type == "state" -> rooms.state yangilanadi
  C->S  {"type":"history"}                    <- {"type":"history","moves":[...]}
  C->S  {"type":"ping"}                       <- {"type":"pong"}
  C->S  {"type":"leave"}
"""
from __future__ import annotations

import asyncio
import json
import os
import secrets
from contextlib import asynccontextmanager

import psycopg
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from psycopg.rows import dict_row

# O'yin uchun alohida rol: ach_online (baza egasi). Parol pgpass.conf dan olinadi:
#   127.0.0.1:5432:anime_chess_online:ach_online:PAROL
DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql://ach_online@127.0.0.1:5432/anime_chess_online"
)
CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
CODE_LEN = 6
VALID_MODES = ("full", "classic")

SCHEMA = [
    """
    CREATE TABLE IF NOT EXISTS rooms (
        code TEXT PRIMARY KEY,
        status TEXT NOT NULL DEFAULT 'waiting',
        mode TEXT NOT NULL DEFAULT 'full',
        host_name TEXT NOT NULL DEFAULT '',
        host_token TEXT NOT NULL DEFAULT '',
        guest_name TEXT,
        guest_token TEXT,
        state JSONB,
        result TEXT,
        created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS moves (
        id BIGSERIAL PRIMARY KEY,
        code TEXT NOT NULL REFERENCES rooms(code) ON DELETE CASCADE,
        ply INT NOT NULL,
        seat INT NOT NULL,
        payload JSONB NOT NULL,
        created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        UNIQUE (code, ply)
    )
    """,
    "CREATE INDEX IF NOT EXISTS moves_code_idx ON moves(code, ply)",
]


# ---------------------------------------------------------------- DB (sinxron)

def _connect() -> psycopg.Connection:
    return psycopg.connect(DATABASE_URL, connect_timeout=6, row_factory=dict_row)


def init_db() -> None:
    with _connect() as conn:
        for stmt in SCHEMA:
            conn.execute(stmt)
        # 24 soatdan oshgan "ochiq" xonalarni yopamiz
        conn.execute(
            "UPDATE rooms SET status = 'closed' WHERE status IN ('waiting', 'playing') "
            "AND updated_at < now() - interval '24 hours'"
        )
        conn.commit()


def _db_create_room(name: str, token: str, mode: str) -> str:
    with _connect() as conn:
        for _ in range(25):
            code = "".join(secrets.choice(CODE_ALPHABET) for _ in range(CODE_LEN))
            try:
                conn.execute(
                    "INSERT INTO rooms(code, status, mode, host_name, host_token) "
                    "VALUES (%s, 'waiting', %s, %s, %s)",
                    (code, mode, name, token),
                )
                conn.commit()
                return code
            except psycopg.errors.UniqueViolation:
                conn.rollback()
    raise RuntimeError("bo'sh xona kodi topilmadi")


def _db_join_room(code: str, name: str, token: str) -> tuple[dict | None, str]:
    """(xona, holat): holat = host | guest | room_not_found | room_full | room_closed."""
    with _connect() as conn:
        row = conn.execute("SELECT * FROM rooms WHERE code = %s FOR UPDATE", (code,)).fetchone()
        if row is None:
            return None, "room_not_found"
        if row["host_token"] == token:
            return row, "host"
        if row["guest_token"] == token:
            if row["guest_name"] != name:
                conn.execute(
                    "UPDATE rooms SET guest_name = %s, updated_at = now() WHERE code = %s",
                    (name, code),
                )
                conn.commit()
                row["guest_name"] = name
            return row, "guest"
        if row["guest_token"]:
            return row, "room_full"
        if row["status"] == "closed":
            return row, "room_closed"
        new_status = "playing" if row["status"] == "waiting" else row["status"]
        conn.execute(
            "UPDATE rooms SET guest_name = %s, guest_token = %s, status = %s, updated_at = now() "
            "WHERE code = %s",
            (name, token, new_status, code),
        )
        conn.commit()
        row["guest_name"] = name
        row["guest_token"] = token
        row["status"] = new_status
        return row, "guest"


def _db_resume(code: str, token: str) -> tuple[dict | None, str]:
    with _connect() as conn:
        row = conn.execute("SELECT * FROM rooms WHERE code = %s", (code,)).fetchone()
        if row is None:
            return None, "room_not_found"
        if row["host_token"] == token:
            return row, "host"
        if row["guest_token"] and row["guest_token"] == token:
            return row, "guest"
        return None, "bad_token"


def _db_save_move(code: str, ply: int, seat: int, payload: dict) -> None:
    with _connect() as conn:
        conn.execute(
            "INSERT INTO moves(code, ply, seat, payload) VALUES (%s, %s, %s, %s::jsonb) "
            "ON CONFLICT (code, ply) DO NOTHING",
            (code, ply, seat, json.dumps(payload, ensure_ascii=False)),
        )
        conn.execute("UPDATE rooms SET updated_at = now() WHERE code = %s", (code,))
        conn.commit()


def _db_save_state(code: str, state: dict, status: str | None, result: str | None) -> None:
    with _connect() as conn:
        conn.execute(
            "UPDATE rooms SET state = %s::jsonb, status = COALESCE(%s, status), "
            "result = COALESCE(%s, result), updated_at = now() WHERE code = %s",
            (json.dumps(state, ensure_ascii=False), status, result, code),
        )
        conn.commit()


def _db_moves(code: str) -> list[dict]:
    with _connect() as conn:
        rows = conn.execute(
            "SELECT ply, seat, payload FROM moves WHERE code = %s ORDER BY ply", (code,)
        ).fetchall()
        return [{"ply": r["ply"], "seat": r["seat"], "payload": r["payload"]} for r in rows]


# ---------------------------------------------------------------- xotiradagi ulanishlar

class Hub:
    def __init__(self) -> None:
        self.rooms: dict[str, dict[int, WebSocket]] = {}

    def attach(self, code: str, seat: int, ws: WebSocket) -> None:
        self.rooms.setdefault(code, {})[seat] = ws

    def detach(self, code: str, seat: int, ws: WebSocket) -> None:
        r = self.rooms.get(code)
        if not r:
            return
        if r.get(seat) is ws:
            r.pop(seat, None)
        if not r:
            self.rooms.pop(code, None)

    def other(self, code: str, seat: int) -> WebSocket | None:
        return self.rooms.get(code, {}).get(1 - seat)


hub = Hub()


async def _send(ws: WebSocket | None, obj: dict) -> None:
    if ws is None:
        return
    try:
        await ws.send_text(json.dumps(obj, ensure_ascii=False))
    except Exception:
        pass


def _clean_name(v) -> str:
    s = "".join(ch for ch in str(v or "") if ch.isprintable()).strip()
    return s[:24] or "PLAYER"


def _clean_code(v) -> str:
    return "".join(ch for ch in str(v or "").upper() if ch in CODE_ALPHABET)[:CODE_LEN]


@asynccontextmanager
async def lifespan(_app: FastAPI):
    try:
        init_db()
    except Exception as exc:  # masalan, pgpass.conf yo'q — parol so'ralmaydi
        print("[online] DB ga ulanib bo'lmadi (pgpass.conf ni tekshiring):", repr(exc), flush=True)
        raise
    yield


app = FastAPI(title="Anime Chess Online", version="1.0", lifespan=lifespan)


@app.get("/")
async def health() -> dict:
    return {"ok": True, "service": "anime-chess-online"}


def _db_room_public(code: str) -> dict | None:
    with _connect() as conn:
        return conn.execute(
            "SELECT code, status, mode, host_name, guest_name FROM rooms WHERE code = %s", (code,)
        ).fetchone()


@app.get("/rooms/{code}")
async def room_info(code: str) -> dict:
    c = _clean_code(code)
    row = await asyncio.to_thread(_db_room_public, c) if c else None
    if row is None:
        return {"ok": False, "error": "room_not_found"}
    return {
        "ok": True, "code": row["code"], "status": row["status"], "mode": row["mode"],
        "host": row["host_name"], "guest": row["guest_name"] or "",
    }


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket) -> None:
    await ws.accept()
    code = ""
    seat = -1
    name = ""
    token = ""
    try:
        while True:
            raw = await ws.receive_text()
            try:
                msg = json.loads(raw)
            except Exception:
                await _send(ws, {"type": "error", "code": "bad_json"})
                continue
            if not isinstance(msg, dict):
                continue
            mtype = str(msg.get("type", ""))
            try:
                if mtype == "ping":
                    await _send(ws, {"type": "pong"})
                elif mtype == "create":
                    name = _clean_name(msg.get("name"))
                    token = str(msg.get("token") or secrets.token_hex(8))[:64]
                    mode = str(msg.get("mode") or "full")
                    if mode not in VALID_MODES:
                        mode = "full"
                    code = await asyncio.to_thread(_db_create_room, name, token, mode)
                    seat = 0
                    hub.attach(code, seat, ws)
                    await _send(ws, {
                        "type": "room", "code": code, "seat": seat, "token": token,
                        "name": name, "mode": mode, "status": "waiting",
                    })
                elif mtype == "join":
                    c = _clean_code(msg.get("code"))
                    nm = _clean_name(msg.get("name"))
                    tk = str(msg.get("token") or secrets.token_hex(8))[:64]
                    if not c:
                        await _send(ws, {"type": "error", "code": "bad_code"})
                        continue
                    row, st = await asyncio.to_thread(_db_join_room, c, nm, tk)
                    if row is None or st in ("room_not_found", "room_full", "room_closed"):
                        await _send(ws, {"type": "error", "code": st})
                        continue
                    code = c
                    seat = 0 if st == "host" else 1
                    token = tk
                    name = row["host_name"] if seat == 0 else (row["guest_name"] or nm)
                    hub.attach(code, seat, ws)
                    opponent = (row["guest_name"] if seat == 0 else row["host_name"]) or ""
                    opponent_online = hub.other(code, seat) is not None and bool(opponent)
                    moves = await asyncio.to_thread(_db_moves, code)
                    await _send(ws, {
                        "type": "room", "code": code, "seat": seat, "token": token,
                        "name": name, "mode": row["mode"], "status": row["status"],
                        "opponent": opponent, "opponent_online": opponent_online,
                        "moves": moves,
                    })
                    other = hub.other(code, seat)
                    if other is not None:
                        await _send(other, {
                            "type": "peer", "online": True,
                            "seat": seat, "name": row["host_name"] if seat == 0 else (row["guest_name"] or nm),
                        })
                elif mtype == "resume":
                    c = _clean_code(msg.get("code"))
                    tk = str(msg.get("token") or "")[:64]
                    row, st = await asyncio.to_thread(_db_resume, c, tk)
                    if row is None:
                        await _send(ws, {"type": "error", "code": st})
                        continue
                    code = c
                    seat = 0 if st == "host" else 1
                    token = tk
                    name = row["host_name"] if seat == 0 else (row["guest_name"] or "PLAYER")
                    hub.attach(code, seat, ws)
                    opponent = (row["guest_name"] if seat == 0 else row["host_name"]) or ""
                    moves = await asyncio.to_thread(_db_moves, code)
                    await _send(ws, {
                        "type": "room", "code": code, "seat": seat, "token": token,
                        "name": name, "mode": row["mode"], "status": row["status"],
                        "opponent": opponent,
                        "opponent_online": hub.other(code, seat) is not None and bool(opponent),
                        "moves": moves,
                    })
                    other = hub.other(code, seat)
                    if other is not None:
                        await _send(other, {"type": "peer", "online": True, "seat": seat, "name": name})
                elif mtype == "relay":
                    data = msg.get("data")
                    if not code or seat < 0 or not isinstance(data, dict):
                        await _send(ws, {"type": "error", "code": "not_in_room"})
                        continue
                    dtype = data.get("type")
                    if dtype == "move" and isinstance(data.get("ply"), int):
                        await asyncio.to_thread(_db_save_move, code, int(data["ply"]), seat, data)
                    elif dtype == "state" and isinstance(data.get("state"), dict):
                        await asyncio.to_thread(
                            _db_save_state, code, data["state"],
                            str(data.get("status") or "") or None,
                            str(data.get("result") or "") or None,
                        )
                    other = hub.other(code, seat)
                    if other is not None:
                        await _send(other, {"type": "relay", "data": data})
                elif mtype == "history":
                    if not code:
                        await _send(ws, {"type": "error", "code": "not_in_room"})
                        continue
                    moves = await asyncio.to_thread(_db_moves, code)
                    await _send(ws, {"type": "history", "moves": moves})
                elif mtype == "leave":
                    if code and seat >= 0:
                        hub.detach(code, seat, ws)
                        other = hub.other(code, seat)
                        if other is not None:
                            await _send(other, {"type": "peer", "online": False, "seat": seat, "name": name})
                    code, seat, name, token = "", -1, "", ""
                    await _send(ws, {"type": "left"})
                else:
                    await _send(ws, {"type": "error", "code": "unknown_type"})
            except Exception as exc:  # DB xatolari va h.k.
                print("[online] xato:", repr(exc), flush=True)
                await _send(ws, {"type": "error", "code": "server_error"})
    except WebSocketDisconnect:
        pass
    except Exception as exc:
        print("[online] ws xato:", repr(exc), flush=True)
    finally:
        if code and seat >= 0:
            hub.detach(code, seat, ws)
            other = hub.other(code, seat)
            if other is not None:
                await _send(other, {"type": "peer", "online": False, "seat": seat, "name": name})

if __name__ == "__main__":
    # Lokal yoki oddiy VPS: python app.py (PORT muhit o'zgaruvchisi bo'lmasa 8765).
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8765")))
