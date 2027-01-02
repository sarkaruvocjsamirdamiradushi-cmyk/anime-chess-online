"""Anime Chess — online server (WebSocket relay + PostgreSQL).

Ishga tushirish:
    .venv\\Scripts\\python.exe -m uvicorn app:app --host 0.0.0.0 --port 8765

Muhit o'zgaruvchilari:
    DATABASE_URL  — PostgreSQL ulanish satri (parol pgpass.conf dan olinadi)
    PORT          — hosting uchun (Render/Railway kabi xizmatlar beradi)

Protokol (JSON matn, /ws):
  C->S  {"type":"create","name","token","mode":"full","color":"white|black|random","account_token"?}
        <- {"type":"room","code","seat":0,"token","name","mode","status","color":"white|black","account"?}
            (mode: "full" = Anime Chess, "classic" = Classic Chess; color — SHU o'yinchining rangi;
             eski mijoz color yubormasa — host oq, mehmon qora)
  C->S  {"type":"join","code","name","token","account_token"?}
        <- {"type":"room","code","seat":1,"token","name","mode","status","color","opponent","moves":[...],"account"?}
            raqibga {"type":"peer","online":true,"seat":1,"name"}
  C->S  {"type":"resume","code","token"}      (qayta ulanish)
        <- {"type":"room",...,"moves":[...],"account"?,"claims":{...},"settled":bool,"result"?}
  C->S  {"type":"relay","data":{...}}         -> raqibga {"type":"relay","data":{...}}
            data.type == "move"   -> moves jadvaliga yoziladi
            data.type == "state"  -> rooms.state yangilanadi
            data.type == "action" -> faqat relay (bazaga yozilmaydi); action:
                "draw_offer" | "draw_accept" | "draw_decline" (durang taklifi)
                "vs_profile" (VS intro: ism + base64 kichik avatar; <= 7200 belgi)
  C->S  {"type":"history"}                    <- {"type":"history","moves":[...]}
  C->S  {"type":"ping"}                       <- {"type":"pong"}
  C->S  {"type":"leave"}

  --- Rasmiy akkaunt + Bounty + tezkor o'yin (qo'shimcha, eski mijozlarga ta'sir qilmaydi) ---
  C->S  {"type":"account","token"?,"name"?}
        <- {"type":"account","account_id","token","name","bounty","peak_bounty","wins","losses","draws","title"}
           (title — peak_bounty bo'yicha: unvon Bounty tushganda ham saqlanadi)
  C->S  {"type":"result","match_id":<xona kodi>,"outcome":"win|loss|draw|timeout_win","pgn"?}
        <- {"type":"result_waiting","match_id"}                  (faqat birinchi da'vo)
        <- {"type":"result_confirmed","match_id","account_id","outcome","delta","before","bounty",
            "peak_bounty","wins","losses","draws","opponent","opponent_bounty","mode","title"}
            (ikkala tomon da'volari mos kelgach; Bounty bir tranzaksiyada, match_id takrorlanmaydi)
        <- {"type":"result_disputed","match_id"}                 (da'volar mos emas — Bounty o'zgarmaydi)
        <- {"type":"error","code":"no_account|bad_match|bad_result|already_claimed|not_in_room"}
  C->S  {"type":"quick","mode":"full|classic","name"?,"account_token"?}   (tezkor o'yin navbati)
        <- {"type":"quick_waiting","mode","bounty","band"}       (raqib kutilmoqda)
        <- {"type":"room",...,"quick":true,"opponent_bounty":...} (mos raqib topildi — ikkalasiga)
  C->S  {"type":"quick_cancel"}               <- {"type":"quick_left"}
  C->S  {"type":"abandon","aborted"?,"moves"?,"account_token"?}   (o'yinni tashlab ketish)
        (yurishlar soni bazadan: <10 -> "abort" ikkala tomonga, chiqqanga -40, raqibga 0;
         >=10 -> chiqqanga "loss" FIXED -40, raqibga "win" (+50/+25). Quick emas xonada 0)
        <- raqibga relay {"type":"state","status":"finished","result":"1|-1|0","reason":"abort|abandon"}
        <- ikkala tomonga {"type":"result_confirmed",...}; chiqqanga {"type":"abandoned","account":{...}}
  C->S  {"type":"set_bounty","bounty":N,"account_token"?}   (FAQAT "destroyer" egasi akkaunti)
        <- {"type":"account",...} | {"type":"error","code":"forbidden|bad_bounty"}
  C->S  {"type":"leaderboard","period":"daily|weekly|monthly|yearly","account_token"?}
        <- {"type":"leaderboard","period","since","total","entries":[
              {"rank","account_id","name","bounty","peak_bounty","title","gain","games",
               "wins","losses","draws","is_me"}],
            "me": {...}|null}
            (FAQAT rasmiy onlayn akkauntlar; davr boshidan beri tasdiqlangan o'yinlardagi
             Bounty o'sishi bo'yicha; farming uchun belgilanganlar (flagged) chiqmaydi;
             token hech qachon qaytmaydi. Xato: {"type":"error","code":"bad_period"})
  Akkaunt `create`/`join`/`quick` ichida `account_token` bilan ham bog'lanadi (javobdagi
  "account" maydonida token qaytadi). Bounty faqat serverda hisoblanadi; mijoz hech qachon
  Bounty yubormaydi — faqat natija da'vosini bildiradi.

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
import re
import secrets
import time
from collections import deque
from contextlib import asynccontextmanager, suppress

import psycopg
from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from psycopg.rows import dict_row
from starlette.websockets import WebSocketState

# O'yin uchun alohida rol: ach_online (baza egasi). Parol pgpass.conf dan olinadi:
#   127.0.0.1:5432:anime_chess_online:ach_online:PAROL
DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql://ach_online@127.0.0.1:5432/anime_chess_online"
)
CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
CODE_LEN = 6
VALID_MODES = ("full", "classic")
VALID_COLORS = ("white", "black", "random")
# Xona vaqt rejimlari (mijozdagi TimeControl.MODES id lari bilan bir xil). Bo'sh/notanish = cheksiz.
VALID_TIME_CONTROLS = ("rapid_10", "rapid_10_5", "blitz_3", "blitz_3_2", "bullet_1", "bullet_1_2")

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

# --- Rasmiy Bounty iqtisodiyoti (mijozdagi ACHBounty bilan bir xil qoidalar) ---
START_BOUNTY = 100                 # yangi rasmiy akkaunt
HIGH_RANGE_MIN = 900               # 900+ diapazoni (diapazon o'yin BOSHIDA aniqlanadi)
BOUNTY_FLOOR = 0                   # Bounty manfiy bo'lmaydi
DELTAS_LOW = {"win": 50, "loss": -40, "draw": 5, "timeout_win": 40}
DELTAS_HIGH = {"win": 25, "loss": -15, "draw": -1, "timeout_win": 20}
OUTCOMES = ("win", "loss", "draw", "timeout_win")
# --- O'yinni tashlab ketish (abandon): jarima HAR DOIM -40 (diapazonga qaramay), floor 0 ---
ABANDON_DELTA = -40
ABANDON_ABORT_MOVES = 10           # bundan kam yurish bilan chiqilsa — o'yin bekor qilinadi ("abort")
# --- Dev/test: Bounty'ni qo'lda faqat shu nomli akkauntlar o'zgartira oladi ---
# Egasi akkauntining nomi "DESTROYTER" (profil shu nom bilan bog'langan); "destroyer" ham qabul qilinadi.
DEV_BOUNTY_ACCOUNTS = {"destroyer", "destroyter"}
DEV_BOUNTY_MAX = 10000000
# Oq va Qora da'volari mos kelishi kerak bo'lgan juftliklar:
AGREE = {("win", "loss"), ("loss", "win"), ("draw", "draw"),
         ("timeout_win", "loss"), ("loss", "timeout_win")}
TITLES = ((5000, "pk"), (4200, "kf"), (3800, "dp"), (3000, "ss"))   # (min bounty, kod)
MAX_PGN_CHARS = 4000
FARM_PAIR_LIMIT = 5                # bir soatda bir juftlikning tasdiqlangan o'yinlari (farming monitoringi)
FARM_WINDOW_SEC = 3600
QUICK_LIMIT = 20                   # 30 s oynada quick so'rovlari (umumiy NAT ortidagi o'yinchilar uchun zaxira)
ACCOUNT_LIMIT = 30                 # 30 s oynada account so'rovlari
RESULT_LIMIT = 20                  # 30 s oynada result da'volari
QUICK_BAND_BASE = 100              # tezkor o'yinda Bounty farqi: boshlang'ich kenglik
QUICK_BAND_STEP = 50               # har QUICK_BAND_EVERY soniyada kenglik shuncha oshadi
QUICK_BAND_EVERY = 5.0
QUICK_BAND_MAX = 100000
# --- Leaderboard (kunlik/haftalik/oylik/yillik) — faqat rasmiy onlayn akkauntlar ---
LEADERBOARD_PERIODS = {"daily": "day", "weekly": "week", "monthly": "month", "yearly": "year"}
LEADERBOARD_TZ = "Asia/Tashkent"    # davr chegaralari Toshkent vaqti bo'yicha (UTC+5)
LEADERBOARD_TOP = 20                # jadvalda ko'rsatiladigan eng ko'p o'yinchi
LEADERBOARD_LIMIT = 40              # 30 s oynada leaderboard so'rovlari
_HEX_RE = re.compile(r"^[0-9a-fA-F]{8,64}$")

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
    # vaqt rejimi ('' = cheksiz) va tezkor o'yin bayrog'i (faqat quick o'yinlar reytingli —
    # Bounty faqat Quick Match'da o'zgaradi; xona kodi o'yinlari Bounty'ga ta'sir qilmaydi)
    "ALTER TABLE rooms ADD COLUMN IF NOT EXISTS time_control TEXT NOT NULL DEFAULT ''",
    "ALTER TABLE rooms ADD COLUMN IF NOT EXISTS quick BOOLEAN NOT NULL DEFAULT false",
    # --- Rasmiy akkaunt / Bounty / natija (qo'shimcha ustunlar; eski xonalar uchun NULL) ---
    "ALTER TABLE rooms ADD COLUMN IF NOT EXISTS host_account TEXT",
    "ALTER TABLE rooms ADD COLUMN IF NOT EXISTS guest_account TEXT",
    """
    CREATE TABLE IF NOT EXISTS accounts (
        account_id TEXT PRIMARY KEY,
        token TEXT NOT NULL UNIQUE,
        name TEXT NOT NULL DEFAULT 'PLAYER',
        bounty INT NOT NULL DEFAULT 100,
        peak_bounty INT NOT NULL DEFAULT 100,
        wins INT NOT NULL DEFAULT 0,
        losses INT NOT NULL DEFAULT 0,
        draws INT NOT NULL DEFAULT 0,
        flagged BOOLEAN NOT NULL DEFAULT false,
        created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        last_seen TIMESTAMPTZ NOT NULL DEFAULT now()
    )
    """,
    # Eng yuqori (peak) Bounty — unvon va ramka Bounty tushganda ham saqlanib qoladi.
    # Eski akkauntlar uchun: peak hozirgi Bounty dan kam bo'lmasin (bir marta to'ldiriladi).
    "ALTER TABLE accounts ADD COLUMN IF NOT EXISTS peak_bounty INT NOT NULL DEFAULT 100",
    "UPDATE accounts SET peak_bounty = bounty WHERE peak_bounty < bounty",
    # Bounty o'zgarishlari tarixi (tranzaksiya jurnali). (account_id, match_id) UNIKAL —
    # bitta o'yin uchun ikki marta mukofot berilmaydi.
    """
    CREATE TABLE IF NOT EXISTS bounty_tx (
        id BIGSERIAL PRIMARY KEY,
        account_id TEXT NOT NULL REFERENCES accounts(account_id),
        match_id TEXT NOT NULL,
        result TEXT NOT NULL,
        delta INT NOT NULL,
        before INT NOT NULL,
        after INT NOT NULL,
        mode TEXT NOT NULL DEFAULT 'full',
        opponent_id TEXT NOT NULL DEFAULT '',
        created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        UNIQUE (account_id, match_id)
    )
    """,
    "CREATE INDEX IF NOT EXISTS bounty_tx_account_idx ON bounty_tx(account_id, created_at DESC)",
    # Rasmiy o'yin natijasi: ikkala tomonning da'vosi + server tasdig'i.
    """
    CREATE TABLE IF NOT EXISTS matches (
        code TEXT PRIMARY KEY,
        mode TEXT NOT NULL DEFAULT 'full',
        white_account TEXT,
        black_account TEXT,
        white_name TEXT NOT NULL DEFAULT '',
        black_name TEXT NOT NULL DEFAULT '',
        white_claim TEXT,
        black_claim TEXT,
        white_pgn TEXT,
        black_pgn TEXT,
        status TEXT NOT NULL DEFAULT 'pending',
        created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        settled_at TIMESTAMPTZ
    )
    """,
    # Takroriy o'yin (farming) monitoringi: bir juftlik qisqa vaqtda ko'p o'ynasa belgilanadi.
    """
    CREATE TABLE IF NOT EXISTS farm_flags (
        id BIGSERIAL PRIMARY KEY,
        match_id TEXT NOT NULL,
        account_id TEXT NOT NULL,
        other_id TEXT NOT NULL,
        pair_matches INT NOT NULL,
        created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        UNIQUE (match_id, account_id)
    )
    """,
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


# --- Bir martalik tozalash (2027-01): sinov/debug akkauntlari (test_ws.py: ALPHA2, BETA,
# ABANDONA/B, LBALPHA/LBBETA va standart nomli "ACH Player") reytingdan butunlay olib tashlanadi.
LEGACY_TEST_ACCOUNTS = (
    "AC-ZS9CQSZ4", "AC-E9N72LJT", "AC-QDLRJDR9", "AC-9RDYYWF4",
    "AC-NTPZ37SH", "AC-5W9KGEZ4", "AC-FF7ARZ7L",
)


def _db_remove_legacy_test_accounts(conn) -> int:
    with conn.cursor() as cur:
        cur.execute("DELETE FROM bounty_tx WHERE account_id = ANY(%s)", (list(LEGACY_TEST_ACCOUNTS),))
        cur.execute("DELETE FROM farm_flags WHERE account_id = ANY(%s)", (list(LEGACY_TEST_ACCOUNTS),))
        cur.execute("DELETE FROM accounts WHERE account_id = ANY(%s)", (list(LEGACY_TEST_ACCOUNTS),))
        return cur.rowcount


def init_db() -> None:
    with _connect() as conn:
        for stmt in SCHEMA:
            conn.execute(stmt)
        removed = _db_remove_legacy_test_accounts(conn)
        conn.commit()
    if removed:
        print("[online] legacy test accounts removed:", removed, flush=True)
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


def _clean_time_control(raw) -> str:
    """Vaqt rejimi id si: faqat VALID_TIME_CONTROLS; bo'sh/notanish — '' (cheksiz vaqt)."""
    s = str(raw or "").strip()
    return s if s in VALID_TIME_CONTROLS else ""


def _db_create_room(name: str, token: str, mode: str, host_color: str = "white",
                    host_account: str | None = None, guest_name: str | None = None,
                    guest_token: str | None = None, guest_account: str | None = None,
                    time_control: str = "", quick: bool = False) -> str:
    """Yangi xona yaratadi. Mehmon ma'lumotlari berilsa — darhol 'playing' (tezkor o'yin).
    `time_control` — TimeControl id ('' = cheksiz); `quick` — True faqat Quick Match xonasida
    (Bounty/statistika faqat shunday xonalarda o'zgaradi)."""
    status = "playing" if guest_token else "waiting"
    tc = _clean_time_control(time_control)
    with _connect() as conn:
        for _ in range(25):
            code = "".join(secrets.choice(CODE_ALPHABET) for _ in range(CODE_LEN))
            try:
                conn.execute(
                    "INSERT INTO rooms(code, status, mode, host_name, host_token, host_color, "
                    "host_account, guest_name, guest_token, guest_account, time_control, quick) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                    (code, status, mode, name, token, host_color, host_account or None,
                     guest_name, guest_token, guest_account or None, tc, bool(quick)),
                )
                conn.commit()
                return code
            except psycopg.errors.UniqueViolation:
                conn.rollback()
    raise RuntimeError("bo'sh xona kodi topilmadi")


def _db_join_room(code: str, name: str, token: str, account_id: str = "") -> tuple[dict | None, str]:
    """(xona, holat): holat = host | guest | room_not_found | room_full | room_closed."""
    acc = account_id or None
    with _connect() as conn:
        row = conn.execute("SELECT * FROM rooms WHERE code = %s FOR UPDATE", (code,)).fetchone()
        if row is None:
            return None, "room_not_found"
        if row["host_token"] == token:
            if acc and not row.get("host_account"):
                conn.execute(
                    "UPDATE rooms SET host_account = %s, updated_at = now() WHERE code = %s",
                    (acc, code),
                )
                conn.commit()
                row["host_account"] = acc
            return row, "host"
        if row["guest_token"] == token:
            changed = False
            if row["guest_name"] != name:
                row["guest_name"] = name
                changed = True
            if acc and not row.get("guest_account"):
                row["guest_account"] = acc
                changed = True
            if changed:
                conn.execute(
                    "UPDATE rooms SET guest_name = %s, guest_account = COALESCE(guest_account, %s), "
                    "updated_at = now() WHERE code = %s",
                    (name, acc, code),
                )
                conn.commit()
            return row, "guest"
        if row["guest_token"]:
            return row, "room_full"
        if row["status"] == "closed":
            return row, "room_closed"
        new_status = "playing" if row["status"] == "waiting" else row["status"]
        conn.execute(
            "UPDATE rooms SET guest_name = %s, guest_token = %s, guest_account = %s, status = %s, "
            "updated_at = now() WHERE code = %s",
            (name, token, acc, new_status, code),
        )
        conn.commit()
        row["guest_name"] = name
        row["guest_token"] = token
        row["guest_account"] = acc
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


# ---------------------------------------------------------------- akkaunt / Bounty / natija (DB)

def _clean_token(v) -> str:
    """Akkaunt tokeni: 8–64 belgi, faqat hex. Noto'g'ri bo'lsa — bo'sh (yangi token beriladi)."""
    s = str(v or "").strip()
    return s.lower() if _HEX_RE.match(s) else ""


def _new_account_id() -> str:
    return "AC-" + "".join(secrets.choice(CODE_ALPHABET) for _ in range(8))


def title_code(bounty: int) -> str:
    """Unvon kodi (mijozdagi ACHBounty.TITLES bilan bir xil): 3000 dan past — ""."""
    for minimum, code in TITLES:
        if bounty >= minimum:
            return code
    return ""


def bounty_delta(bounty: int, outcome: str) -> int:
    """Diapazon o'yin BOSHIDAGI Bountydan aniqlanadi; Bounty 0 dan pastga tushmaydi."""
    table = DELTAS_HIGH if bounty >= HIGH_RANGE_MIN else DELTAS_LOW
    d = int(table.get(outcome, 0))
    if bounty + d < BOUNTY_FLOOR:
        d = BOUNTY_FLOOR - bounty
    return d


def _account_public(row: dict) -> dict:
    bounty = int(row["bounty"])
    peak = max(bounty, int(row.get("peak_bounty") or 0))
    return {
        "account_id": row["account_id"], "token": row["token"], "name": row["name"],
        "bounty": bounty, "peak_bounty": peak, "wins": int(row["wins"]),
        "losses": int(row["losses"]), "draws": int(row["draws"]),
        "title": title_code(peak),
    }


def _db_account_get_or_create(token: str = "", name: str = "") -> dict:
    """Token bo'yicha akkauntni qaytaradi; bo'lmasa yangi ochadi (100 Bounty)."""
    tk = _clean_token(token)
    nm = _clean_name(name) if str(name or "").strip() else ""
    with _connect() as conn:
        row = None
        if tk:
            row = conn.execute("SELECT * FROM accounts WHERE token = %s", (tk,)).fetchone()
        if row is None:
            new_tk = secrets.token_hex(16)
            for _ in range(25):
                try:
                    row = conn.execute(
                        "INSERT INTO accounts(account_id, token, name, bounty, last_seen) "
                        "VALUES (%s, %s, %s, %s, now()) RETURNING *",
                        (_new_account_id(), new_tk, nm or "PLAYER", START_BOUNTY),
                    ).fetchone()
                    conn.commit()
                    break
                except psycopg.errors.UniqueViolation:
                    conn.rollback()
            if row is None:
                raise RuntimeError("akkaunt ID topilmadi")
            return dict(row)
        if nm and nm != row["name"]:
            conn.execute(
                "UPDATE accounts SET name = %s, updated_at = now(), last_seen = now() WHERE token = %s",
                (nm, tk),
            )
            row = dict(row)
            row["name"] = nm
        else:
            conn.execute("UPDATE accounts SET last_seen = now() WHERE token = %s", (tk,))
        conn.commit()
        return dict(row)


def _db_claims(code: str) -> dict:
    with _connect() as conn:
        m = conn.execute(
            "SELECT white_claim, black_claim, status FROM matches WHERE code = %s", (code,)
        ).fetchone()
    if m is None:
        return {"white": "", "black": "", "status": ""}
    return {"white": m["white_claim"] or "", "black": m["black_claim"] or "", "status": m["status"]}


def _claims_for_seat(claims: dict, seat: int, host_color: str) -> dict:
    """Shu o'rindiq uchun da'volar: o'ziniki (mine) va raqibniki."""
    host_white = host_color != "black"
    seat_white = (seat == 0) == host_white
    return {
        "mine": claims["white"] if seat_white else claims["black"],
        "opponent": claims["black"] if seat_white else claims["white"],
        "status": claims["status"],
    }


def _db_result_payload(conn, code: str, seat: int, room: dict, m: dict) -> dict | None:
    """Tasdiqlangan o'yin uchun shu o'rindiq egasiga `result_confirmed` payloadi."""
    acc = room.get("host_account") if seat == 0 else room.get("guest_account")
    if not acc:
        return None
    host_white = room["host_color"] != "black"
    seat_white = (seat == 0) == host_white
    arow = conn.execute("SELECT * FROM accounts WHERE account_id = %s", (acc,)).fetchone()
    tx = conn.execute(
        "SELECT * FROM bounty_tx WHERE account_id = %s AND match_id = %s", (acc, code)
    ).fetchone()
    if arow is None:
        return None
    if tx is None and bool(room.get("quick")):
        return None
    opp_acc = m["black_account"] if seat_white else m["white_account"]
    opp_row = None
    if opp_acc:
        opp_row = conn.execute("SELECT bounty FROM accounts WHERE account_id = %s", (opp_acc,)).fetchone()
    opponent = (room.get("guest_name") or "") if seat == 0 else (room.get("host_name") or "")
    opp_bounty = int(opp_row["bounty"]) if opp_row else 0
    if tx is None:
        # Xona kodi o'yini (quick=False): Bounty va statistika o'zgarmaydi — reytingli emas.
        # Hozirgi Bounty "o'zgarmagan" holda qaytadi (before == after), delta = 0.
        cur = int(arow["bounty"])
        peak = max(cur, int(arow.get("peak_bounty") or 0))
        claim = m["white_claim"] if seat_white else m["black_claim"]
        return {
            "type": "result_confirmed", "match_id": code, "account_id": acc,
            "rated": False,
            "outcome": str(claim or ""), "delta": 0, "before": cur,
            "after": cur, "bounty": cur, "peak_bounty": peak,
            "wins": int(arow["wins"]), "losses": int(arow["losses"]), "draws": int(arow["draws"]),
            "opponent": opponent, "opponent_bounty": opp_bounty,
            "mode": m["mode"], "title": title_code(peak),
        }
    peak = max(int(arow["bounty"]), int(tx["after"]), int(arow.get("peak_bounty") or 0))
    return {
        "type": "result_confirmed", "match_id": code, "account_id": acc,
        "rated": True,
        "outcome": tx["result"], "delta": int(tx["delta"]), "before": int(tx["before"]),
        "after": int(tx["after"]), "bounty": int(arow["bounty"]), "peak_bounty": peak,
        "wins": int(arow["wins"]), "losses": int(arow["losses"]), "draws": int(arow["draws"]),
        "opponent": opponent, "opponent_bounty": opp_bounty,
        "mode": m["mode"], "title": title_code(peak),
    }


def _db_account_by_id(account_id: str) -> dict | None:
    if not account_id:
        return None
    with _connect() as conn:
        row = conn.execute("SELECT * FROM accounts WHERE account_id = %s", (account_id,)).fetchone()
    return dict(row) if row else None


def _leaderboard_rank_key(row: dict) -> tuple:
    """Reyting tartibi: davrdagi o'sish (gain) kamayish tartibida, so'ng joriy Bounty,
    davrdagi g'alabalar, ism va account_id (barqaror tartib uchun)."""
    return (-int(row["gain"]), -int(row["bounty"]), -int(row["wins"]),
            str(row["name"]).casefold(), str(row["account_id"]))


def _leaderboard_entry(row: dict, rank: int, me_id: str) -> dict:
    """Leaderboard yozuvi. Token HECH QACHON qaytmaydi."""
    bounty = int(row["bounty"])
    peak = max(bounty, int(row.get("peak_bounty") or 0))
    return {
        "rank": rank, "account_id": row["account_id"], "name": row["name"],
        "bounty": bounty, "peak_bounty": peak, "title": title_code(peak),
        "gain": int(row["gain"]), "games": int(row["games"]),
        "wins": int(row["wins"]), "losses": int(row["losses"]), "draws": int(row["draws"]),
        "is_me": bool(me_id) and row["account_id"] == me_id,
    }


def _db_leaderboard(period: str, token: str = "") -> dict:
    """Davr bo'yicha reyting: FAQAT rasmiy onlayn akkauntlar, davr boshidan beri tasdiqlangan
    o'yinlardagi Bounty o'sishi (bounty_tx.delta yig'indisi) bo'yicha. Farming uchun belgilangan
    (flagged) akkauntlar chiqmaydi. `me` — so'rovchi akkaunt (token bo'yicha): jadvalda bo'lsa
    o'z o'rni bilan, davrda o'ynamagan bo'lsa rank=0 bilan, token yo'q/noto'g'ri bo'lsa None."""
    unit = LEADERBOARD_PERIODS[period]
    tk = _clean_token(token)
    me_id = ""
    with _connect() as conn:
        since = conn.execute(
            "SELECT date_trunc(%s, now() AT TIME ZONE %s) AT TIME ZONE %s AS since",
            (unit, LEADERBOARD_TZ, LEADERBOARD_TZ),
        ).fetchone()["since"]
        if tk:
            acc = conn.execute(
                "SELECT account_id, flagged FROM accounts WHERE token = %s", (tk,)
            ).fetchone()
            if acc is not None and not acc["flagged"]:
                me_id = acc["account_id"]
        rows = conn.execute(
            "SELECT a.account_id, a.name, a.bounty, a.peak_bounty, "
            "       COALESCE(SUM(t.delta), 0)::int AS gain, count(*)::int AS games, "
            "       count(*) FILTER (WHERE t.result IN ('win', 'timeout_win'))::int AS wins, "
            "       count(*) FILTER (WHERE t.result = 'loss')::int AS losses, "
            "       count(*) FILTER (WHERE t.result = 'draw')::int AS draws "
            "FROM bounty_tx t JOIN accounts a ON a.account_id = t.account_id "
            "WHERE t.created_at >= %s AND a.flagged = false "
            "GROUP BY a.account_id, a.name, a.bounty, a.peak_bounty",
            (since,),
        ).fetchall()
    rows = sorted((dict(r) for r in rows), key=_leaderboard_rank_key)
    entries: list[dict] = []
    me: dict | None = None
    for idx, r in enumerate(rows, start=1):
        if idx <= LEADERBOARD_TOP:
            entries.append(_leaderboard_entry(r, idx, me_id))
        if me_id and r["account_id"] == me_id:
            me = _leaderboard_entry(r, idx, me_id)
    if me is None and me_id:
        # Akkaunt bor, lekin bu davrda tasdiqlangan o'yini yo'q — rank=0 (jadvalda emas).
        with _connect() as conn:
            acc = conn.execute("SELECT * FROM accounts WHERE account_id = %s", (me_id,)).fetchone()
        if acc is not None:
            me = _leaderboard_entry(
                {**dict(acc), "gain": 0, "games": 0, "wins": 0, "losses": 0, "draws": 0}, 0, me_id
            )
    return {
        "type": "leaderboard", "period": period, "since": since.isoformat(),
        "total": len(rows), "entries": entries, "me": me,
    }


def _account_msg(row: dict) -> dict:
    return {"type": "account", **_account_public(row)}


def _db_settled_result(code: str, seat: int) -> dict | None:
    """Resume/join paytida: o'yin allaqachon tasdiqlangan bo'lsa — o'yinchi natijasi."""
    with _connect() as conn:
        room = conn.execute("SELECT * FROM rooms WHERE code = %s", (code,)).fetchone()
        if room is None:
            return None
        m = conn.execute("SELECT * FROM matches WHERE code = %s", (code,)).fetchone()
        if m is None or m["status"] != "confirmed":
            return None
        return _db_result_payload(conn, code, seat, room, m)


def _db_result_claim(code: str, seat: int, outcome: str, pgn: str) -> dict:
    """Natija da'vosini yozadi. Ikkala tomon da'volari mos kelsa — bitta tranzaksiyada
    ikkala akkauntning Bounty'si, statistikasi va tarixi yoziladi (takroriy mukofot yo'q).

    Qaytaradi: {"status": "waiting"|"confirmed"|"disputed"|"duplicate"|"no_account"|
                          "already_claimed"|"already_other"|"bad_match",
                "events": [{"seat": int, "payload": {...}}, ...]}
    """
    with _connect() as conn:
        room = conn.execute("SELECT * FROM rooms WHERE code = %s", (code,)).fetchone()
        if room is None:
            return {"status": "bad_match", "events": []}
        acc = room["host_account"] if seat == 0 else room["guest_account"]
        if not acc:
            return {"status": "no_account", "events": []}
        # Akkaunt o'yinchining O'ZI ekanligini tekshiramiz (session.account_id == o'rindiq akkaunti)
        host_white = room["host_color"] != "black"
        seat_white = (seat == 0) == host_white
        m = conn.execute("SELECT * FROM matches WHERE code = %s FOR UPDATE", (code,)).fetchone()
        if m is None:
            conn.execute(
                "INSERT INTO matches(code, mode, white_account, black_account, white_name, black_name) "
                "VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (code) DO NOTHING",
                (code, room["mode"],
                 room["host_account"] if host_white else room["guest_account"],
                 room["guest_account"] if host_white else room["host_account"],
                 room["host_name"] if host_white else (room["guest_name"] or ""),
                 (room["guest_name"] or "") if host_white else room["host_name"]),
            )
            m = conn.execute("SELECT * FROM matches WHERE code = %s FOR UPDATE", (code,)).fetchone()
        if m["status"] == "confirmed":
            events = []
            for s in (0, 1):
                p = _db_result_payload(conn, code, s, room, m)
                if p is not None:
                    events.append({"seat": s, "payload": p})
            conn.commit()
            return {"status": "duplicate", "events": events}
        if m["status"] == "disputed":
            conn.commit()
            return {"status": "disputed", "events": []}
        claim_col = "white_claim" if seat_white else "black_claim"
        pgn_col = "white_pgn" if seat_white else "black_pgn"
        old = m[claim_col]
        if old is None:
            conn.execute(
                f"UPDATE matches SET {claim_col} = %s, {pgn_col} = %s WHERE code = %s",
                (outcome, pgn[:MAX_PGN_CHARS], code),
            )
            m = conn.execute("SELECT * FROM matches WHERE code = %s FOR UPDATE", (code,)).fetchone()
        elif old != outcome:
            conn.rollback()
            return {"status": "already_claimed", "events": []}
        w, b = m["white_claim"], m["black_claim"]
        if not w or not b:
            conn.commit()
            return {"status": "waiting", "events": []}
        if (w, b) not in AGREE:
            conn.execute(
                "UPDATE matches SET status = 'disputed', settled_at = now() WHERE code = %s", (code,)
            )
            conn.commit()
            return {"status": "disputed", "events": []}
        # --- Ikkala da'vo mos. Bounty/statistika FAQAT Quick Match xonasida (quick=True) o'zgaradi.
        # Xona kodi orqali o'yin (quick=False): o'yin tasdiqlanadi, lekin Bounty tegilmaydi
        # (bounty_tx yozilmaydi, farming belgisi ham qo'yilmaydi).
        is_quick = bool(room.get("quick"))
        if is_quick:
            # Har bir akkaunt uchun alohida, takroriy mukofotga qarshi himoya bilan
            for side_white, side_out in ((True, w), (False, b)):
                side_acc = m["white_account"] if side_white else m["black_account"]
                if not side_acc:
                    continue
                arow = conn.execute(
                    "SELECT * FROM accounts WHERE account_id = %s FOR UPDATE", (side_acc,)
                ).fetchone()
                if arow is None:
                    continue
                before = int(arow["bounty"])
                delta = bounty_delta(before, side_out)
                after = max(BOUNTY_FLOOR, before + delta)
                tx = conn.execute(
                    "INSERT INTO bounty_tx(account_id, match_id, result, delta, before, after, mode, opponent_id) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s) "
                    "ON CONFLICT (account_id, match_id) DO NOTHING RETURNING id",
                    (side_acc, code, side_out, delta, before, after, m["mode"],
                     (m["black_account"] if side_white else m["white_account"]) or ""),
                ).fetchone()
                if tx is not None:
                    stat = {"win": "wins", "timeout_win": "wins", "loss": "losses", "draw": "draws"}[side_out]
                    conn.execute(
                        f"UPDATE accounts SET bounty = %s, peak_bounty = GREATEST(peak_bounty, %s), "
                        f"{stat} = {stat} + 1, updated_at = now() WHERE account_id = %s",
                        (after, after, side_acc),
                    )
        conn.execute(
            "UPDATE matches SET status = 'confirmed', settled_at = now() WHERE code = %s", (code,)
        )
        conn.execute("UPDATE rooms SET status = 'finished', updated_at = now() WHERE code = %s", (code,))
        m = conn.execute("SELECT * FROM matches WHERE code = %s", (code,)).fetchone()
        if is_quick:
            # --- Farming monitoringi: bir juftlik FARM_WINDOW_SEC ichida FARM_PAIR_LIMIT+ o'ynasa belgilanadi
            wa, ba = m["white_account"] or "", m["black_account"] or ""
            if wa and ba:
                cnt = conn.execute(
                    "SELECT count(*) AS n FROM matches WHERE status = 'confirmed' "
                    "AND settled_at > now() - (%s * interval '1 second') "
                    "AND ((white_account = %s AND black_account = %s) OR (white_account = %s AND black_account = %s))",
                    (FARM_WINDOW_SEC, wa, ba, ba, wa),
                ).fetchone()["n"]
                if int(cnt) >= FARM_PAIR_LIMIT:
                    for a_id, o_id in ((wa, ba), (ba, wa)):
                        conn.execute(
                            "INSERT INTO farm_flags(match_id, account_id, other_id, pair_matches) "
                            "VALUES (%s, %s, %s, %s) ON CONFLICT (match_id, account_id) DO NOTHING",
                            (code, a_id, o_id, int(cnt)),
                        )
                        conn.execute("UPDATE accounts SET flagged = true WHERE account_id = %s", (a_id,))
        events = []
        for s in (0, 1):
            p = _db_result_payload(conn, code, s, room, m)
            if p is not None:
                events.append({"seat": s, "payload": p})
        conn.commit()
        return {"status": "confirmed", "events": events}


def _abandon_delta(bounty: int) -> int:
    """Tashlab ketish jarimasi: har doim -40 (diapazonga qaramay), Bounty 0 dan pastga tushmaydi."""
    d = ABANDON_DELTA
    if bounty + d < BOUNTY_FLOOR:
        d = BOUNTY_FLOOR - bounty
    return d


def _db_abandon(code: str, seat: int, aborted: bool) -> dict:
    """O'yinchi o'yinni tashlab ketdi (bosh menyuga chiqib ✕ bosdi yoki 30 s javob bermadi).

    `aborted=True` (yurishlar < 10): ikkala tomon natijasi "abort" — chiqqan tomon -40
    (floor 0), qolgan tomon 0 (statistika o'zgarmaydi). `aborted=False` (10+ yurish):
    chiqqan tomon "loss" (FIXED -40, losses+1), qolgan tomon "win" (oddiy +50/+25, wins+1).
    Quick bo'lmagan xonada (quick=False) Bounty/statistika o'zgarmaydi.
    Qaytaradi: {"status": "confirmed"|"duplicate"|"disputed"|"bad_match",
                "events": [...], "account": dict|None, "aborted": bool}
    """
    with _connect() as conn:
        room = conn.execute("SELECT * FROM rooms WHERE code = %s", (code,)).fetchone()
        if room is None:
            return {"status": "bad_match", "events": [], "account": None, "aborted": aborted}
        host_white = room["host_color"] != "black"
        seat_white = (seat == 0) == host_white
        acc_id = room["host_account"] if seat == 0 else room["guest_account"]

        def _acc_public(a_id: str | None) -> dict | None:
            if not a_id:
                return None
            r = conn.execute("SELECT * FROM accounts WHERE account_id = %s", (a_id,)).fetchone()
            return _account_public(r) if r is not None else None

        m = conn.execute("SELECT * FROM matches WHERE code = %s FOR UPDATE", (code,)).fetchone()
        if m is None:
            conn.execute(
                "INSERT INTO matches(code, mode, white_account, black_account, white_name, black_name) "
                "VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (code) DO NOTHING",
                (code, room["mode"],
                 room["host_account"] if host_white else room["guest_account"],
                 room["guest_account"] if host_white else room["host_account"],
                 room["host_name"] if host_white else (room["guest_name"] or ""),
                 (room["guest_name"] or "") if host_white else room["host_name"]),
            )
            m = conn.execute("SELECT * FROM matches WHERE code = %s FOR UPDATE", (code,)).fetchone()
        if m["status"] in ("confirmed", "disputed"):
            events = []
            if m["status"] == "confirmed":
                for s in (0, 1):
                    p = _db_result_payload(conn, code, s, room, m)
                    if p is not None:
                        events.append({"seat": s, "payload": p})
            conn.commit()
            return {"status": m["status"], "events": events, "account": _acc_public(acc_id),
                    "aborted": aborted}
        my_out, opp_out = ("abort", "abort") if aborted else ("loss", "win")
        w_out = my_out if seat_white else opp_out
        b_out = opp_out if seat_white else my_out
        if bool(room.get("quick")):
            for side_white, side_out in ((True, w_out), (False, b_out)):
                side_acc = m["white_account"] if side_white else m["black_account"]
                if not side_acc:
                    continue
                arow = conn.execute(
                    "SELECT * FROM accounts WHERE account_id = %s FOR UPDATE", (side_acc,)
                ).fetchone()
                if arow is None:
                    continue
                before = int(arow["bounty"])
                if side_out == "abort":
                    # Chiqqan tomon -40; qolgan tomon 0 (lekin tx yozuvi baribir kerak — payload uchun).
                    delta = _abandon_delta(before) if (side_white == seat_white) else 0
                elif side_out == "loss":
                    delta = _abandon_delta(before)      # FIXED -40 (yuqori diapazonda ham)
                else:
                    delta = bounty_delta(before, side_out)
                after = max(BOUNTY_FLOOR, before + delta)
                tx = conn.execute(
                    "INSERT INTO bounty_tx(account_id, match_id, result, delta, before, after, mode, opponent_id) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s) "
                    "ON CONFLICT (account_id, match_id) DO NOTHING RETURNING id",
                    (side_acc, code, side_out, delta, before, after, m["mode"],
                     (m["black_account"] if side_white else m["white_account"]) or ""),
                ).fetchone()
                if tx is not None:
                    stat = {"win": "wins", "loss": "losses"}.get(side_out, "")
                    if stat:
                        conn.execute(
                            f"UPDATE accounts SET bounty = %s, peak_bounty = GREATEST(peak_bounty, %s), "
                            f"{stat} = {stat} + 1, updated_at = now() WHERE account_id = %s",
                            (after, after, side_acc),
                        )
                    else:
                        conn.execute(
                            "UPDATE accounts SET bounty = %s, peak_bounty = GREATEST(peak_bounty, %s), "
                            "updated_at = now() WHERE account_id = %s",
                            (after, after, side_acc),
                        )
        conn.execute(
            "UPDATE matches SET white_claim = COALESCE(white_claim, %s), "
            "black_claim = COALESCE(black_claim, %s), status = 'confirmed', settled_at = now() "
            "WHERE code = %s",
            (w_out, b_out, code),
        )
        conn.execute("UPDATE rooms SET status = 'finished', updated_at = now() WHERE code = %s", (code,))
        m = conn.execute("SELECT * FROM matches WHERE code = %s", (code,)).fetchone()
        events = []
        for s in (0, 1):
            p = _db_result_payload(conn, code, s, room, m)
            if p is not None:
                events.append({"seat": s, "payload": p})
        acc = _acc_public(acc_id)
        conn.commit()
        return {"status": "confirmed", "events": events, "account": acc, "aborted": aborted}


def _db_set_bounty(account_id: str, value: int) -> dict | None:
    """Dev/test: akkaunt Bounty'sini qo'lda o'rnatadi (peak_bounty kamida shu qiymat bo'ladi)."""
    if not account_id or not _is_int(value) or value < BOUNTY_FLOOR or value > DEV_BOUNTY_MAX:
        return None
    with _connect() as conn:
        row = conn.execute(
            "UPDATE accounts SET bounty = %s, peak_bounty = GREATEST(peak_bounty, %s), updated_at = now() "
            "WHERE account_id = %s RETURNING *",
            (value, value, account_id),
        ).fetchone()
        conn.commit()
    return dict(row) if row is not None else None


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
    """Mijoz IP si. Render/proksi orqasida `client.host` — proksi manzili bo'ladi (hamma
    mijozlar bitta IP bo'lib ko'rinadi). Shuning uchun X-Forwarded-For ning OXIRGI qiymati
    olinadi (uni proksi qo'shadi — mijoz soxtalashtira olmaydi); u bo'lmasa X-Real-IP,
    keyin to'g'ridan-to'g'ri ulanish manzili."""
    headers = getattr(ws_or_req, "headers", None)
    if headers is not None:
        try:
            xff = str(headers.get("x-forwarded-for") or "")
        except Exception:
            xff = ""
        parts = [p.strip() for p in xff.split(",") if p.strip()]
        if parts:
            return parts[-1][:64]
        try:
            real = str(headers.get("x-real-ip") or "").strip()
        except Exception:
            real = ""
        if real:
            return real[:64]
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


MAX_VS_NAME = 24
MAX_VS_AVATAR = 7200


def _valid_vs_profile(data: dict) -> bool:
    """VS intro profili: qisqa ism + base64 kichik avatar (yoki bo'sh); faqat relay uchun."""
    name = data.get("name", "")
    avatar = data.get("avatar", "")
    if not isinstance(name, str) or len(name) > MAX_VS_NAME:
        return False
    if not isinstance(avatar, str) or len(avatar) > MAX_VS_AVATAR:
        return False
    if avatar and not re.fullmatch(r"[A-Za-z0-9+/=]+", avatar):
        return False
    return True


async def _send(ws: WebSocket | None, obj: dict) -> bool:
    """Yuboradi; muvaffaqiyatli bo'lsa True (ulanish uzilgan bo'lsa — False)."""
    if ws is None:
        return False
    try:
        await ws.send_text(json.dumps(obj, ensure_ascii=False))
        return True
    except Exception:
        return False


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
        quick_queue.prune()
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


class Session:
    """Bitta WebSocket ulanishining holati (tezkor o'yin navbatidan ham yangilanadi)."""

    __slots__ = ("ws", "ip", "code", "seat", "name", "token", "account_id", "account_row")

    def __init__(self, ws: WebSocket, ip: str) -> None:
        self.ws = ws
        self.ip = ip
        self.code = ""
        self.seat = -1
        self.name = ""
        self.token = ""
        self.account_id = ""
        self.account_row: dict | None = None


class QuickQueue:
    """Tezkor o'yin navbati: eng yaqin Bounty tanlanadi, kutish vaqti o'tishi bilan diapazon
    kengayadi. Bitta ulanish/akkaunt navbatda faqat bir marta turadi va topilgach ikkalasi ham
    navbatdan chiqariladi — bir o'yinchi bir vaqtda ikki o'yinda bo'lmaydi."""

    def __init__(self) -> None:
        self.waiting: list[dict] = []
        self.lock = asyncio.Lock()

    def remove_ws(self, ws: WebSocket) -> None:
        self.waiting = [e for e in self.waiting if e["sess"].ws is not ws]

    def remove_account(self, account_id: str) -> None:
        if account_id:
            self.waiting = [e for e in self.waiting if e["account_id"] != account_id]

    def prune(self) -> None:
        """Ulanishi allaqachon yopilgan sessiyalarni navbatdan chiqaradi. Proksi/uzilish
        sababli navbatda qolib ketgan o'lik yozuv bilan juftlashib qolmaslik uchun."""
        alive: list[dict] = []
        for e in self.waiting:
            ws = e["sess"].ws
            cs = getattr(ws, "client_state", WebSocketState.CONNECTED)
            aps = getattr(ws, "application_state", WebSocketState.CONNECTED)
            if cs == WebSocketState.CONNECTED and aps == WebSocketState.CONNECTED:
                alive.append(e)
        self.waiting = alive

    def band_for(self, entry: dict, now: float) -> float:
        waited = max(0.0, now - entry["joined_at"])
        return float(min(QUICK_BAND_MAX, QUICK_BAND_BASE + QUICK_BAND_STEP * int(waited / QUICK_BAND_EVERY)))

    def best_match(self, entry: dict, now: float) -> dict | None:
        best: dict | None = None
        best_dist = 0
        for other in self.waiting:
            if other is entry or other["mode"] != entry["mode"]:
                continue
            # Bir xil vaqt rejimi (bo'sh = cheksiz) bilandagina tezkor o'yin juftlashadi.
            if other.get("time_control", "") != entry.get("time_control", ""):
                continue
            if other["account_id"] == entry["account_id"] or other["sess"].ws is entry["sess"].ws:
                continue
            dist = abs(int(other["bounty"]) - int(entry["bounty"]))
            band = max(self.band_for(entry, now), self.band_for(other, now))
            if dist > band:
                continue
            if best is None or dist < best_dist or (dist == best_dist and other["joined_at"] < best["joined_at"]):
                best, best_dist = other, dist
        return best


quick_queue = QuickQueue()


async def _detach_session(s: Session) -> None:
    """Sessiyani joriy xonadan va tezkor o'yin navbatidan chiqaradi (raqibga 'peer offline')."""
    quick_queue.remove_ws(s.ws)
    if s.code and s.seat >= 0 and hub.detach(s.code, s.seat, s.ws):
        other_ws = hub.other(s.code, s.seat)
        if other_ws is not None:
            await _send(other_ws, {"type": "peer", "online": False, "seat": s.seat, "name": s.name})
    s.code, s.seat, s.name, s.token = "", -1, "", ""


async def _bind_account(sess: Session, msg: dict, name_hint: str = "") -> dict | None:
    """Xabardagi ixtiyoriy `account_token` bo'yicha akkauntni bog'laydi (bo'lmasa — avvalgi)."""
    tok = _clean_token(msg.get("account_token"))
    if tok:
        row = await asyncio.to_thread(
            _db_account_get_or_create, tok, name_hint or str(msg.get("name") or "")
        )
        sess.account_id = row["account_id"]
        sess.account_row = row
        return row
    return sess.account_row


async def _seat_account(sess: Session, room: dict, seat: int) -> dict | None:
    """O'rindiqning rasmiy akkauntini qaytaradi va sessiyaga bog'laydi (bo'lsa)."""
    acc_id = room.get("host_account") if seat == 0 else room.get("guest_account")
    if not acc_id:
        return None
    fresh = await asyncio.to_thread(_db_account_by_id, acc_id)
    if fresh is not None:
        sess.account_id = fresh["account_id"]
        sess.account_row = fresh
    return fresh


async def _room_payload(sess: Session, room: dict, seat: int, moves: list,
                        extra: dict | None = None) -> dict:
    """Xona javobi (room): akkaunt, da'volar va (tayyor bo'lsa) tasdiqlangan natija bilan."""
    code = room["code"]
    host_color = room.get("host_color") or "white"
    opponent = (room.get("guest_name") if seat == 0 else room.get("host_name")) or ""
    out = {
        "type": "room", "code": code, "seat": seat, "token": sess.token,
        "name": room["host_name"] if seat == 0 else (room.get("guest_name") or sess.name),
        "mode": room["mode"], "status": room["status"],
        "color": _seat_color(host_color, seat),
        "time_control": _clean_time_control(room.get("time_control")),
        "quick": bool(room.get("quick")),
        "opponent": opponent,
        "opponent_online": hub.other(code, seat) is not None and bool(opponent),
        "moves": moves,
    }
    acc_row = await _seat_account(sess, room, seat)
    if acc_row is not None:
        out["account"] = _account_public(acc_row)
    claims = await asyncio.to_thread(_db_claims, code)
    out["claims"] = _claims_for_seat(claims, seat, host_color)
    out["settled"] = claims["status"] == "confirmed"
    if out["settled"] and acc_row is not None:
        settled = await asyncio.to_thread(_db_settled_result, code, seat)
        if settled is not None:
            out["result"] = settled
    if extra:
        out.update(extra)
    return out


async def _send_result_events(code: str, events: list[dict]) -> None:
    """Har bir o'yinchiga FAQAT o'zining natija payloadini yuboradi."""
    for ev in events:
        target = hub.rooms.get(code, {}).get(ev["seat"])
        if target is not None:
            await _send(target, ev["payload"])


async def _ws_session(ws: WebSocket, ip: str) -> None:
    sess = Session(ws, ip)
    bucket = Bucket()

    async def detach_current() -> None:
        await _detach_session(sess)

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
                elif mtype == "account":
                    # {"type":"account","token"?,"name"?} -> akkauntni oladi/ochadi (100 Bounty)
                    if not guard.allow(ip, "account", ACCOUNT_LIMIT):
                        await _send(ws, {"type": "error", "code": "rate_limited"})
                        continue
                    row = await asyncio.to_thread(
                        _db_account_get_or_create, str(msg.get("token") or ""), str(msg.get("name") or "")
                    )
                    sess.account_id = row["account_id"]
                    sess.account_row = row
                    await _send(ws, _account_msg(row))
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
                    tc = _clean_time_control(msg.get("time_control"))
                    acc_row = await _bind_account(sess, msg, nm)
                    new_code = await asyncio.to_thread(
                        _db_create_room, nm, tk, mode, host_color,
                        acc_row["account_id"] if acc_row else None,
                        None, None, None, tc, False,
                    )
                    await detach_current()
                    sess.name, sess.token, sess.code, sess.seat = nm, tk, new_code, 0
                    hub.attach(sess.code, sess.seat, ws)
                    reply = {
                        "type": "room", "code": sess.code, "seat": sess.seat, "token": sess.token,
                        "name": sess.name, "mode": mode, "status": "waiting", "color": host_color,
                        "time_control": tc, "quick": False,
                    }
                    if acc_row is not None:
                        reply["account"] = _account_public(acc_row)
                    await _send(ws, reply)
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
                    acc_row = await _bind_account(sess, msg, nm)
                    room_row, st = await asyncio.to_thread(
                        _db_join_room, c, nm, tk, acc_row["account_id"] if acc_row else ""
                    )
                    if room_row is None or st in ("room_not_found", "room_full", "room_closed"):
                        await _send(ws, {"type": "error", "code": st})
                        continue
                    await detach_current()
                    sess.code = c
                    sess.seat = 0 if st == "host" else 1
                    sess.token = tk
                    sess.name = room_row["host_name"] if sess.seat == 0 else (room_row["guest_name"] or nm)
                    hub.attach(sess.code, sess.seat, ws)
                    moves = await asyncio.to_thread(_db_moves, c)
                    reply = await _room_payload(sess, room_row, sess.seat, moves)
                    await _send(ws, reply)
                    other = hub.other(sess.code, sess.seat)
                    if other is not None:
                        await _send(other, {
                            "type": "peer", "online": True, "seat": sess.seat,
                            "name": room_row["host_name"] if sess.seat == 0 else (room_row["guest_name"] or nm),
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
                    room_row, st = await asyncio.to_thread(_db_resume, c, tk)
                    if room_row is None:
                        await _send(ws, {"type": "error", "code": st})
                        continue
                    await detach_current()
                    sess.code = c
                    sess.seat = 0 if st == "host" else 1
                    sess.token = tk
                    sess.name = room_row["host_name"] if sess.seat == 0 else (room_row["guest_name"] or "PLAYER")
                    hub.attach(sess.code, sess.seat, ws)
                    moves = await asyncio.to_thread(_db_moves, c)
                    reply = await _room_payload(sess, room_row, sess.seat, moves)
                    await _send(ws, reply)
                    other = hub.other(sess.code, sess.seat)
                    if other is not None:
                        await _send(other, {"type": "peer", "online": True, "seat": sess.seat, "name": sess.name})
                elif mtype == "relay":
                    data = msg.get("data")
                    if not sess.code or sess.seat < 0 or not isinstance(data, dict):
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
                        await asyncio.to_thread(_db_save_move, sess.code, int(data["ply"]), sess.seat, data)
                    elif dtype == "state":
                        if not _valid_state(data):
                            await _send(ws, {"type": "error", "code": "bad_state"})
                            continue
                        await asyncio.to_thread(
                            _db_save_state, sess.code, data["state"], "finished", str(data["result"])
                        )
                    elif dtype == "action":
                        # Durang taklifi/qabuli/rad etilishi va VS intro profili — faqat raqibga
                        # relay (bazaga yozilmaydi).
                        act = str(data.get("action", ""))
                        ok = act in ("draw_offer", "draw_accept", "draw_decline")
                        if act == "vs_profile" and _valid_vs_profile(data):
                            ok = True
                        if not ok:
                            await _send(ws, {"type": "error", "code": "bad_relay"})
                            continue
                    else:
                        await _send(ws, {"type": "error", "code": "bad_relay"})
                        continue
                    other = hub.other(sess.code, sess.seat)
                    if other is not None:
                        await _send(other, {"type": "relay", "data": data})
                elif mtype == "result":
                    # Rasmiy natija da'vosi: {"type":"result","match_id":<kod>,"outcome":...,"pgn"?}
                    if not guard.allow(ip, "result", RESULT_LIMIT):
                        await _send(ws, {"type": "error", "code": "rate_limited"})
                        continue
                    match_id = _clean_code(msg.get("match_id"))
                    outcome = str(msg.get("outcome") or "")
                    if not sess.code or sess.seat < 0 or match_id != sess.code:
                        await _send(ws, {"type": "error", "code": "bad_match"})
                        continue
                    if outcome not in OUTCOMES:
                        await _send(ws, {"type": "error", "code": "bad_result"})
                        continue
                    pgn_raw = msg.get("pgn")
                    pgn_text = pgn_raw if isinstance(pgn_raw, str) else ""
                    res = await asyncio.to_thread(_db_result_claim, sess.code, sess.seat, outcome, pgn_text)
                    st = res["status"]
                    if st in ("bad_match", "no_account", "already_claimed", "already_other"):
                        await _send(ws, {"type": "error", "code": st})
                        continue
                    if st == "waiting":
                        await _send(ws, {"type": "result_waiting", "match_id": sess.code})
                        # Raqibga ishora: agar uning o'yini ham tugagan bo'lsa — o'z da'vosini yuboradi.
                        other = hub.other(sess.code, sess.seat)
                        if other is not None:
                            await _send(other, {"type": "result_claim", "match_id": sess.code,
                                                "outcome": outcome})
                    elif st in ("confirmed", "duplicate"):
                        # Har bir o'yinchiga faqat o'zining natijasi/hisobi yuboriladi.
                        await _send_result_events(sess.code, res.get("events", []))
                    elif st == "disputed":
                        for s_i in (0, 1):
                            target = hub.rooms.get(sess.code, {}).get(s_i)
                            if target is not None:
                                await _send(target, {"type": "result_disputed", "match_id": sess.code})
                elif mtype == "abandon":
                    # O'yinni tashlab ketish: {"type":"abandon","aborted"?,"moves"?,"account_token"?}
                    # Yurishlar soni BAZADAN hisoblanadi (mijozning `aborted`/`moves` maydonlariga
                    # ishonilmaydi): < ABANDON_ABORT_MOVES -> "abort", aks holda mag'lubiyat.
                    if not guard.allow(ip, "abandon", RESULT_LIMIT):
                        await _send(ws, {"type": "error", "code": "rate_limited"})
                        continue
                    if not sess.code or sess.seat < 0:
                        await _send(ws, {"type": "error", "code": "not_in_room"})
                        continue
                    code = sess.code
                    seat = sess.seat
                    seat_token = sess.token
                    await _bind_account(sess, msg, sess.name)
                    played = len(await asyncio.to_thread(_db_moves, code))
                    aborted = played < ABANDON_ABORT_MOVES
                    res = await asyncio.to_thread(_db_abandon, code, seat, aborted)
                    st = res["status"]
                    if st == "bad_match":
                        await _send(ws, {"type": "error", "code": "bad_match"})
                        continue
                    if st == "confirmed":
                        # Raqibga yakun xabari: natija — RAQIB ko'zi bilan ("1" oq, "-1" qora, "0" durang).
                        other_ws = hub.other(code, seat)
                        if other_ws is not None:
                            room_row, _rst = await asyncio.to_thread(_db_resume, code, seat_token)
                            host_color = (room_row or {}).get("host_color") or "white"
                            other_color = _seat_color(host_color, 1 - seat)
                            res_txt = "0" if aborted else ("1" if other_color == "white" else "-1")
                            await _send(other_ws, {"type": "relay", "data": {
                                "type": "state", "status": "finished", "result": res_txt,
                                "reason": "abort" if aborted else "abandon",
                                "state": {"fen": ""},
                            }})
                        await _send_result_events(code, res.get("events", []))
                    elif st == "duplicate":
                        await _send_result_events(code, res.get("events", []))
                    await _send(ws, {"type": "abandoned", "aborted": aborted, "status": st,
                                     "account": res.get("account")})
                    await detach_current()
                elif mtype == "set_bounty":
                    # Dev/test: {"type":"set_bounty","bounty":N,"account_token"?} — FAQAT "destroyer".
                    if not guard.allow(ip, "account", ACCOUNT_LIMIT):
                        await _send(ws, {"type": "error", "code": "rate_limited"})
                        continue
                    tok = _clean_token(msg.get("account_token"))
                    if tok:
                        row = await asyncio.to_thread(_db_account_get_or_create, tok, "")
                    else:
                        row = sess.account_row
                    if row is None or str(row.get("name") or "").strip().lower() not in DEV_BOUNTY_ACCOUNTS:
                        await _send(ws, {"type": "error", "code": "forbidden"})
                        continue
                    val = msg.get("bounty")
                    if not _is_int(val) or val < BOUNTY_FLOOR or val > DEV_BOUNTY_MAX:
                        await _send(ws, {"type": "error", "code": "bad_bounty"})
                        continue
                    updated = await asyncio.to_thread(_db_set_bounty, row["account_id"], int(val))
                    if updated is None:
                        await _send(ws, {"type": "error", "code": "server_error"})
                        continue
                    sess.account_id = updated["account_id"]
                    sess.account_row = updated
                    await _send(ws, _account_msg(updated))
                elif mtype == "quick":
                    # Tezkor o'yin: eng yaqin Bounty, kutish bilan diapazon kengayadi.
                    if not guard.allow(ip, "quick", QUICK_LIMIT):
                        await _send(ws, {"type": "error", "code": "rate_limited"})
                        continue
                    mode = str(msg.get("mode") or "full")
                    if mode not in VALID_MODES:
                        mode = "full"
                    tc = _clean_time_control(msg.get("time_control"))
                    acc_row = await _bind_account(sess, msg, str(msg.get("name") or sess.name))
                    if acc_row is None:
                        await _send(ws, {"type": "error", "code": "no_account"})
                        continue
                    async with quick_queue.lock:
                        await detach_current()
                        quick_queue.remove_account(acc_row["account_id"])
                        nm = _clean_name(msg.get("name") or acc_row["name"] or sess.name)
                        fresh = await asyncio.to_thread(_db_account_by_id, acc_row["account_id"]) or acc_row
                        now = time.monotonic()
                        entry = {
                            "sess": sess, "account_id": fresh["account_id"], "token": fresh["token"],
                            "name": nm, "mode": mode, "time_control": tc,
                            "bounty": int(fresh["bounty"]), "joined_at": now,
                        }
                        quick_queue.prune()
                        other = quick_queue.best_match(entry, now)
                        if other is None:
                            quick_queue.waiting.append(entry)
                            await _send(ws, _account_msg(fresh))
                            await _send(ws, {
                                "type": "quick_waiting", "mode": mode, "time_control": tc,
                                "bounty": int(fresh["bounty"]),
                                "band": quick_queue.band_for(entry, now),
                            })
                        else:
                            quick_queue.waiting.remove(other)
                            host = other["sess"]
                            host_tok = secrets.token_hex(8)
                            guest_tok = secrets.token_hex(8)
                            host_color = secrets.choice(("white", "black"))
                            await _detach_session(host)
                            new_code = await asyncio.to_thread(
                                _db_create_room, other["name"], host_tok, other["mode"], host_color,
                                other["account_id"], nm, guest_tok, fresh["account_id"],
                                tc, True,
                            )
                            hub.attach(new_code, 0, host.ws)
                            hub.attach(new_code, 1, ws)
                            host.code, host.seat, host.token, host.name = new_code, 0, host_tok, other["name"]
                            sess.code, sess.seat, sess.token, sess.name = new_code, 1, guest_tok, nm
                            hrow = await asyncio.to_thread(_db_account_by_id, other["account_id"]) or fresh
                            host.account_id, host.account_row = hrow["account_id"], hrow
                            sess.account_id, sess.account_row = fresh["account_id"], fresh
                            host_ok = await _send(host.ws, {
                                "type": "room", "code": new_code, "seat": 0, "token": host_tok,
                                "name": other["name"], "mode": other["mode"], "status": "playing",
                                "color": _seat_color(host_color, 0), "opponent": nm,
                                "opponent_online": True, "opponent_bounty": int(fresh["bounty"]),
                                "moves": [], "quick": True, "time_control": tc,
                                "account": _account_public(hrow),
                                "claims": {"mine": "", "opponent": "", "status": ""}, "settled": False,
                            })
                            if not host_ok:
                                # Navbatdagi raqibning ulanishi uzilgan (proksi/uzilish) — xona
                                # ochilmaydi: mezbonni ajratamiz, mehmonni navbatga qaytaramiz.
                                hub.detach(new_code, 0, host.ws)
                                host.code, host.seat, host.token, host.name = "", -1, "", ""
                                sess.code, sess.seat, sess.token, sess.name = "", -1, "", ""
                                quick_queue.waiting.append(entry)
                                await _send(ws, _account_msg(fresh))
                                await _send(ws, {
                                    "type": "quick_waiting", "mode": mode, "time_control": tc,
                                    "bounty": int(fresh["bounty"]),
                                    "band": quick_queue.band_for(entry, now),
                                })
                            else:
                                guest_ok = await _send(ws, {
                                    "type": "room", "code": new_code, "seat": 1, "token": guest_tok,
                                    "name": nm, "mode": other["mode"], "status": "playing",
                                    "color": _seat_color(host_color, 1), "opponent": other["name"],
                                    "opponent_online": True, "opponent_bounty": int(hrow["bounty"]),
                                    "moves": [], "quick": True, "time_control": tc,
                                    "account": _account_public(fresh),
                                    "claims": {"mine": "", "opponent": "", "status": ""}, "settled": False,
                                })
                                await _send(host.ws, {
                                    "type": "peer", "online": bool(guest_ok), "seat": 1, "name": nm,
                                    "bounty": int(fresh["bounty"]),
                                })
                                if guest_ok:
                                    await _send(ws, {
                                        "type": "peer", "online": True, "seat": 0, "name": other["name"],
                                        "bounty": int(hrow["bounty"]),
                                    })
                elif mtype == "quick_cancel":
                    quick_queue.remove_ws(ws)
                    await _send(ws, {"type": "quick_left"})
                elif mtype == "leaderboard":
                    # {"type":"leaderboard","period":"daily|weekly|monthly|yearly","account_token"?}
                    if not guard.allow(ip, "leaderboard", LEADERBOARD_LIMIT):
                        await _send(ws, {"type": "error", "code": "rate_limited"})
                        continue
                    period = str(msg.get("period") or "weekly").strip().lower()
                    if period not in LEADERBOARD_PERIODS:
                        await _send(ws, {"type": "error", "code": "bad_period"})
                        continue
                    tok = str(msg.get("account_token") or "")
                    if not tok and sess.account_row is not None:
                        tok = str(sess.account_row.get("token") or "")
                    board = await asyncio.to_thread(_db_leaderboard, period, tok)
                    await _send(ws, board)
                elif mtype == "history":
                    if not sess.code:
                        await _send(ws, {"type": "error", "code": "not_in_room"})
                        continue
                    moves = await asyncio.to_thread(_db_moves, sess.code)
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
