"""Anime Chess — online server (WebSocket relay + PostgreSQL).

Ishga tushirish:
    .venv\\Scripts\\python.exe -m uvicorn app:app --host 0.0.0.0 --port 8765

Muhit o'zgaruvchilari:
    DATABASE_URL  — PostgreSQL ulanish satri (parol pgpass.conf dan olinadi)
    PORT          — hosting uchun (Render/Railway kabi xizmatlar beradi)

Protokol (JSON matn, /ws):
  C->S  {"type":"create","name","token","mode":"full","color":"white|black|random"}
        <- {"type":"room","code","seat":0,"token","name","mode","status","color":"white|black"}
            (mode: "full" = Anime Chess, "classic" = Classic Chess; color — SHU o'yinchining rangi;
             eski mijoz color yubormasa — host oq, mehmon qora)
  C->S  {"type":"join","code","name","token"}
        <- {"type":"room","code","seat":1,"token","name","mode","status","color","opponent","moves":[...]}
            raqibga {"type":"peer","online":true,"seat":1,"name"}
  C->S  {"type":"resume","code","token"}      (qayta ulanish)
        <- {"type":"room",...,"moves":[...]}
  C->S  {"type":"relay","data":{...}}         -> raqibga {"type":"relay","data":{...}}
            data.type == "move"  -> moves jadvaliga yoziladi
            data.type == "state" -> rooms.state yangilanadi
  C->S  {"type":"history"}                    <- {"type":"history","moves":[...]}
  C->S  {"type":"ping"}                       <- {"type":"pong"}
  C->S  {"type":"leave"}

Himoya (security):
  - har bir ulanish uchun token-bucket: portlash (flood) -> {"type":"error","code":"rate_limited"}
  - IP bo'yicha: bir vaqtdagi ulanishlar soni, xona yaratish (create) va qo'shilish/resume
    urinishlari oynali limiti; /rooms/{code} ham cheklangan
  - xabar hajmi chegarasi (MAX_MSG_BYTES) -> "too_large" va ulanish yopiladi
  - relay ichidagi ma'lumot tekshiriladi: move (ply, from/to, chain_to) va state
    (status/result/fen) -> "bad_move" / "bad_state"; relay hajmi MAX_RELAY_BYTES dan oshmaydi
  - bitta soket boshqa xonaga o'tsa, eskisidan chiqariladi (raqibga "peer offline")
  - davriy tozalash: 24 soatdan oshgan ochiq xonalar yopiladi, 7 kundan oshganlari o'chiriladi
"""
from __future__ import annotations

import asyncio
import json
import os
import secrets
import time
from collections import deque
from contextlib import asynccontextmanager, suppress

import psycopg
from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from psycopg.rows import dict_row

# O'yin uchun alohida rol: ach_online (baza egasi). Parol pgpass.conf dan olinadi:
#   127.0.0.1:5432:anime_chess_online:ach_online:PAROL
DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql://ach_online@127.0.0.1:5432/anime_chess_online"
)
CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
CODE_LEN = 6
VALID_MODES = ("full", "classic")
VALID_COLORS = ("white", "black", "random")

# --- Himoya chegaralari (oddiy o'yinchi hech qachon yetib bormaydi, faqat bot/flood uchun) ---
MAX_MSG_BYTES = 16 * 1024          # bitta kelgan WebSocket xabarining eng katta hajmi
MAX_RELAY_BYTES = 12 * 1024        # relay qilinadigan "data" ning eng katta JSON hajmi
BUCKET_RATE = 10.0                 # ulanish bo'yicha: soniyada tiklanadigan tokenlar
BUCKET_CAP = 30.0                  # ulanish bo'yicha: portlash zaxirasi
BUCKET_STRIKES = 8                 # token tugagach nechta xabardan keyin ulanish yopiladi
MAX_CONNS_PER_IP = 24              # bir IP dan bir vaqtdagi ulanishlar
CREATE_LIMIT = 6                   # oynada (WINDOW_SEC) xona yaratish soni
JOIN_LIMIT = 20                    # oynada join/resume urinishlari (muvaffaqiyatsizlari ham)
INFO_LIMIT = 60                    # oynada GET /rooms/{code} so'rovlari
WINDOW_SEC = 30.0
CLEANUP_INTERVAL = 30 * 60.0       # davriy tozalash oralig'i (soniya)
MAX_PLY = 9999
MAX_FEN = 500

SCHEMA = [
    """
    CREATE TABLE IF NOT EXISTS rooms (
        code TEXT PRIMARY KEY,
        status TEXT NOT NULL DEFAULT 'waiting',
        mode TEXT NOT NULL DEFAULT 'full',
        host_name TEXT NOT NULL DEFAULT '',
        host_token TEXT NOT NULL DEFAULT '',
        host_color TEXT NOT NULL DEFAULT 'white',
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
    # eski bazalar uchun: host rangini qo'shamiz (mavjud xonalar — host oq)
    "ALTER TABLE rooms ADD COLUMN IF NOT EXISTS host_color TEXT NOT NULL DEFAULT 'white'",
]


# ---------------------------------------------------------------- DB (sinxron)

def _connect() -> psycopg.Connection:
    return psycopg.connect(DATABASE_URL, connect_timeout=6, row_factory=dict_row)


def _db_cleanup() -> None:
    """24 soatdan oshgan ochiq xonalarni yopadi, 7 kundan oshganlarini o'chiradi."""
    with _connect() as conn:
        conn.execute(
            "UPDATE rooms SET status = 'closed' WHERE status IN ('waiting', 'playing') "
            "AND updated_at < now() - interval '24 hours'"
        )
        conn.execute(
            "DELETE FROM rooms WHERE status = 'closed' "
            "AND updated_at < now() - interval '7 days'"
        )
        conn.commit()


def init_db() -> None:
    with _connect() as conn:
        for stmt in SCHEMA:
            conn.execute(stmt)
        conn.commit()
    _db_cleanup()


def _resolve_host_color(raw) -> str:
    """create'dagi "color": white | black | random (random shu yerda hal qilinadi).
    Ko'rsatilmagan/notanish — "white" (eski mijozlar bilan moslik: host oq, mehmon qora)."""
    c = str(raw or "white").strip().lower()
    if c == "random":
        return secrets.choice(("white", "black"))
    if c == "black":
        return "black"
    return "white"


def _seat_color(host_color: str, seat: int) -> str:
    """Xonadagi o'rindiq (0 = host, 1 = mehmon) rangini qaytaradi."""
    host_is_white = host_color != "black"
    return "white" if (host_is_white == (seat == 0)) else "black"


def _db_create_room(name: str, token: str, mode: str, host_color: str = "white") -> str:
    with _connect() as conn:
        for _ in range(25):
            code = "".join(secrets.choice(CODE_ALPHABET) for _ in range(CODE_LEN))
            try:
                conn.execute(
                    "INSERT INTO rooms(code, status, mode, host_name, host_token, host_color) "
                    "VALUES (%s, 'waiting', %s, %s, %s, %s)",
                    (code, mode, name, token, host_color),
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

    def detach(self, code: str, seat: int, ws: WebSocket) -> bool:
        """ws haqiqatan shu o'rindiqdan chiqarilgan bo'lsa True (aks holda — eski soket)."""
        r = self.rooms.get(code)
        if r is None:
            return False
        if r.get(seat) is not ws:
            if not r:
                self.rooms.pop(code, None)
            return False
        r.pop(seat, None)
        if not r:
            self.rooms.pop(code, None)
        return True

    def other(self, code: str, seat: int) -> WebSocket | None:
        return self.rooms.get(code, {}).get(1 - seat)


hub = Hub()


# ---------------------------------------------------------------- himoya (rate limit, validatsiya)

class Bucket:
    """Bitta ulanish uchun token-bucket: portlash va spamni to'xtatadi."""

    __slots__ = ("tokens", "stamp", "strikes")

    def __init__(self) -> None:
        self.tokens = BUCKET_CAP
        self.stamp = time.monotonic()
        self.strikes = 0

    def take(self) -> bool:
        now = time.monotonic()
        elapsed = now - self.stamp
        if elapsed > 0:
            self.tokens = min(BUCKET_CAP, self.tokens + elapsed * BUCKET_RATE)
            self.stamp = now
        if self.tokens >= 1.0:
            self.tokens -= 1.0
            self.strikes = 0
            return True
        self.strikes += 1
        return False


class Guard:
    """IP bo'yicha hisoblagichlar (bitta event loop ichida, qulfsiz)."""

    def __init__(self) -> None:
        self.conns: dict[str, int] = {}
        self.windows: dict[str, dict[str, deque[float]]] = {}

    def enter(self, ip: str) -> bool:
        n = self.conns.get(ip, 0)
        if n >= MAX_CONNS_PER_IP:
            return False
        self.conns[ip] = n + 1
        return True

    def leave(self, ip: str) -> None:
        n = self.conns.get(ip, 0) - 1
        if n > 0:
            self.conns[ip] = n
        else:
            self.conns.pop(ip, None)

    def allow(self, ip: str, kind: str, limit: int) -> bool:
        now = time.monotonic()
        w = self.windows.setdefault(ip, {}).setdefault(kind, deque())
        while w and now - w[0] > WINDOW_SEC:
            w.popleft()
        if len(w) >= limit:
            return False
        w.append(now)
        return True

    def prune(self) -> None:
        now = time.monotonic()
        for ip in list(self.windows):
            kinds = self.windows[ip]
            for kind in list(kinds):
                w = kinds[kind]
                while w and now - w[0] > WINDOW_SEC:
                    w.popleft()
                if not w:
                    kinds.pop(kind, None)
            if not kinds and ip not in self.conns:
                self.windows.pop(ip, None)


guard = Guard()


def _client_ip(ws_or_req) -> str:
    client = getattr(ws_or_req, "client", None)
    host = getattr(client, "host", None)
    return str(host or "unknown")


def _is_int(v) -> bool:
    return isinstance(v, int) and not isinstance(v, bool)


def _valid_move(data: dict) -> bool:
    """Relay qilinadigan yurish xabari: ply, move.from/to, cap_sq, chain_to chegarada."""
    ply = data.get("ply")
    if not _is_int(ply) or not (0 <= ply <= MAX_PLY):
        return False
    mv = data.get("move")
    if not isinstance(mv, dict):
        return False
    for key in ("from", "to"):
        v = mv.get(key)
        if not _is_int(v) or not (0 <= v <= 63):
            return False
    cap = mv.get("cap_sq", -1)
    if not _is_int(cap) or not (-1 <= cap <= 63):
        return False
    chain = data.get("chain_to", -1)
    if not _is_int(chain) or not (-1 <= chain <= 63):
        return False
    return True


def _valid_state(data: dict) -> bool:
    """Relay qilinadigan yakun xabari: status finished, result 1/-1/0, kichik state.fen."""
    if data.get("status") != "finished":
        return False
    if str(data.get("result", "")) not in ("1", "-1", "0"):
        return False
    state = data.get("state")
    if not isinstance(state, dict) or len(state) > 64:
        return False
    fen = state.get("fen", "")
    if not isinstance(fen, str) or len(fen) > MAX_FEN:
        return False
    return True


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


async def _maintenance_loop() -> None:
    """Har 30 daqiqada eski xonalarni tozalaydi va Guard xotirasini siqadi."""
    while True:
        await asyncio.sleep(CLEANUP_INTERVAL)
        guard.prune()
        try:
            await asyncio.to_thread(_db_cleanup)
        except Exception as exc:
            print("[online] tozalash xatosi:", repr(exc), flush=True)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    try:
        init_db()
    except Exception as exc:  # masalan, pgpass.conf yo'q — parol so'ralmaydi
        print("[online] DB ga ulanib bo'lmadi (pgpass.conf ni tekshiring):", repr(exc), flush=True)
        raise
    task = asyncio.create_task(_maintenance_loop())
    try:
        yield
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task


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
async def room_info(code: str, request: Request) -> dict:
    if not guard.allow(_client_ip(request), "info", INFO_LIMIT):
        return {"ok": False, "error": "rate_limited"}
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
    ip = _client_ip(ws)
    if not guard.enter(ip):
        await ws.accept()
        await _send(ws, {"type": "error", "code": "rate_limited"})
        with suppress(Exception):
            await ws.close(code=1008)
        return
    try:
        await ws.accept()
        await _ws_session(ws, ip)
    finally:
        guard.leave(ip)


async def _ws_session(ws: WebSocket, ip: str) -> None:
    code = ""
    seat = -1
    name = ""
    token = ""
    bucket = Bucket()

    async def detach_current() -> None:
        """Soket boshqa xonaga o'tayotganda eskisidan chiqaradi (raqibga 'peer offline')."""
        nonlocal code, seat, name, token
        if code and seat >= 0 and hub.detach(code, seat, ws):
            # faqat haqiqiy o'rindiq egasi ketganda raqibga xabar beramiz
            other = hub.other(code, seat)
            if other is not None:
                await _send(other, {"type": "peer", "online": False, "seat": seat, "name": name})
        code, seat, name, token = "", -1, "", ""

    try:
        while True:
            raw = await ws.receive_text()
            # 1) xabar hajmi (avval belgilar soni, keyin haqiqiy UTF-8 baytlar)
            if len(raw) > MAX_MSG_BYTES or len(raw.encode("utf-8", "ignore")) > MAX_MSG_BYTES:
                await _send(ws, {"type": "error", "code": "too_large"})
                with suppress(Exception):
                    await ws.close(code=1009)
                return
            # 2) ulanish bo'yicha tezlik (token-bucket); takroriy portlashda ulanish yopiladi
            if not bucket.take():
                if bucket.strikes == 1:
                    await _send(ws, {"type": "error", "code": "rate_limited"})
                if bucket.strikes >= BUCKET_STRIKES:
                    with suppress(Exception):
                        await ws.close(code=1008)
                    return
                continue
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
                    if not guard.allow(ip, "create", CREATE_LIMIT):
                        await _send(ws, {"type": "error", "code": "rate_limited"})
                        continue
                    nm = _clean_name(msg.get("name"))
                    tk = str(msg.get("token") or secrets.token_hex(8))[:64]
                    mode = str(msg.get("mode") or "full")
                    if mode not in VALID_MODES:
                        mode = "full"
                    host_color = _resolve_host_color(msg.get("color"))
                    new_code = await asyncio.to_thread(_db_create_room, nm, tk, mode, host_color)
                    await detach_current()
                    name, token, code, seat = nm, tk, new_code, 0
                    hub.attach(code, seat, ws)
                    await _send(ws, {
                        "type": "room", "code": code, "seat": seat, "token": token,
                        "name": name, "mode": mode, "status": "waiting", "color": host_color,
                    })
                elif mtype == "join":
                    if not guard.allow(ip, "join", JOIN_LIMIT):
                        await _send(ws, {"type": "error", "code": "rate_limited"})
                        continue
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
                    await detach_current()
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
                        "color": _seat_color(row["host_color"], seat),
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
                    if not guard.allow(ip, "join", JOIN_LIMIT):
                        await _send(ws, {"type": "error", "code": "rate_limited"})
                        continue
                    c = _clean_code(msg.get("code"))
                    tk = str(msg.get("token") or "")[:64]
                    if not c:
                        await _send(ws, {"type": "error", "code": "bad_code"})
                        continue
                    row, st = await asyncio.to_thread(_db_resume, c, tk)
                    if row is None:
                        await _send(ws, {"type": "error", "code": st})
                        continue
                    await detach_current()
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
                        "color": _seat_color(row["host_color"], seat),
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
                    # 3) relay hajmi va mazmuni tekshiriladi (baza va raqibga faqat toza ma'lumot)
                    try:
                        size = len(json.dumps(data, ensure_ascii=False).encode("utf-8"))
                    except (TypeError, ValueError):
                        await _send(ws, {"type": "error", "code": "bad_json"})
                        continue
                    if size > MAX_RELAY_BYTES:
                        await _send(ws, {"type": "error", "code": "too_large"})
                        continue
                    dtype = data.get("type")
                    if dtype == "move":
                        if not _valid_move(data):
                            await _send(ws, {"type": "error", "code": "bad_move"})
                            continue
                        await asyncio.to_thread(_db_save_move, code, int(data["ply"]), seat, data)
                    elif dtype == "state":
                        if not _valid_state(data):
                            await _send(ws, {"type": "error", "code": "bad_state"})
                            continue
                        await asyncio.to_thread(
                            _db_save_state, code, data["state"], "finished", str(data["result"])
                        )
                    else:
                        await _send(ws, {"type": "error", "code": "bad_relay"})
                        continue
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
                    await detach_current()
                    await _send(ws, {"type": "left"})
                else:
                    await _send(ws, {"type": "error", "code": "unknown_type"})
            except Exception as exc:  # DB xatolari va h.k. (tafsilot mijozga yuborilmaydi)
                print("[online] xato:", repr(exc), flush=True)
                await _send(ws, {"type": "error", "code": "server_error"})
    except WebSocketDisconnect:
        pass
    except Exception as exc:
        print("[online] ws xato:", repr(exc), flush=True)
    finally:
        await detach_current()

if __name__ == "__main__":
    # Lokal yoki oddiy VPS: python app.py (PORT muhit o'zgaruvchisi bo'lmasa 8765).
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8765")))
