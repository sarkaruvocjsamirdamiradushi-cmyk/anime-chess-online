"""Anime Chess onlayn serverining WebSocket integratsiya testi.

Server ishlab turishi va PostgreSQL tayyor bo'lishi kerak:
    .venv\\Scripts\\python.exe -m uvicorn app:app --host 127.0.0.1 --port 8765
Keyin:
    .venv\\Scripts\\python.exe test_ws.py [ws://127.0.0.1:8765/ws]

Ogohlantirish: test haqiqiy bazada yangi xonalar yaratadi (ular 24 soatdan keyin
avtomatik yopiladi).
"""
from __future__ import annotations

import asyncio
import json
import os
import sys

import websockets

URL = sys.argv[1] if len(sys.argv) > 1 else os.environ.get("ACH_ONLINE_URL", "ws://127.0.0.1:8765/ws")

passed = 0
failed = 0


def check(label: str, ok: bool, detail: str = "") -> None:
    global passed, failed
    if ok:
        passed += 1
        print(f"  [OK] {label}")
    else:
        failed += 1
        print(f"  [XATO] {label}" + (f" -> {detail}" if detail else ""))


async def recv(ws, timeout: float = 6.0) -> dict:
    raw = await asyncio.wait_for(ws.recv(), timeout)
    return json.loads(raw)


async def send(ws, obj: dict) -> None:
    await ws.send(json.dumps(obj))


async def recv_type(ws, mtype: str, timeout: float = 6.0) -> dict:
    """Kutilgan tur kelguncha boshqa xabarlarni o'tkazib yuboradi."""
    for _ in range(10):
        msg = await recv(ws, timeout)
        if msg.get("type") == mtype:
            return msg
    return {}


async def main() -> None:
    print("=== ONLINE SERVER (WebSocket) TESTI ===", URL)
    async with websockets.connect(URL) as a:
        # 1) ping
        await send(a, {"type": "ping"})
        check("ping -> pong", (await recv_type(a, "pong")).get("type") == "pong")

        # 2) xona yaratish
        await send(a, {"type": "create", "name": "HOST", "token": "tokA", "mode": "full"})
        room_a = await recv_type(a, "room")
        code = room_a.get("code", "")
        check("create -> room (seat 0, 6 belgili kod, full)",
              room_a.get("seat") == 0 and len(code) == 6 and room_a.get("mode") == "full", str(room_a))
        check("token qaytarildi", room_a.get("token") == "tokA")

        # 3) noto'g'ri kod
        async with websockets.connect(URL) as x:
            await send(x, {"type": "join", "code": "ZZZZZZ", "name": "X", "token": "t"})
            err = await recv_type(x, "error")
            check("noto'g'ri kod -> room_not_found", err.get("code") in ("room_not_found", "room_closed"), str(err))
            await send(x, {"type": "join", "code": "!!", "name": "X", "token": "t"})
            err = await recv_type(x, "error")
            check("bo'sh kod -> bad_code", err.get("code") == "bad_code", str(err))
            await send(x, {"type": "relay", "data": {"type": "move"}})
            err = await recv_type(x, "error")
            check("xonasiz relay -> not_in_room", err.get("code") == "not_in_room", str(err))

        # 4) guest qo'shiladi
        async with websockets.connect(URL) as b:
            await send(b, {"type": "join", "code": code.lower(), "name": "GUEST", "token": "tokB"})
            room_b = await recv_type(b, "room")
            check("join -> room (seat 1, raqib HOST, kichik harfli kod qabul qilindi)",
                  room_b.get("seat") == 1 and room_b.get("opponent") == "HOST" and room_b.get("code") == code,
                  str(room_b))
            peer_a = await recv_type(a, "peer")
            check("host 'peer online' xabarini oldi",
                  peer_a.get("online") is True and peer_a.get("name") == "GUEST", str(peer_a))

            # 5) uchinchi o'yinchi — xona to'la
            async with websockets.connect(URL) as c:
                await send(c, {"type": "join", "code": code, "name": "THIRD", "token": "tokC"})
                err = await recv_type(c, "error")
                check("uchinchi o'yinchi -> room_full", err.get("code") == "room_full", str(err))

            # 6) relay: yurish
            move = {"type": "move", "ply": 0, "move": {"from": 52, "to": 36, "piece": 1,
                    "cap_sq": -1, "captured": 0, "promo": 0, "castle": 0, "ep": False, "double": True},
                    "chain_to": -1, "ability": {"energy": {"1": 100, "-1": 100}}, "runtime": {"sleep": {}}}
            await send(a, {"type": "relay", "data": move})
            got = await recv_type(b, "relay")
            check("host yurishi guestga yetib bordi", got.get("data", {}).get("ply") == 0
                  and got["data"]["move"]["to"] == 36, str(got))
            # 7) relay: state finished
            await send(b, {"type": "relay", "data": {"type": "state", "status": "finished",
                                                     "result": "1", "state": {"fen": "test-fen"}}})
            got = await recv_type(a, "relay")
            check("state finished hostga yetib bordi",
                  got.get("data", {}).get("status") == "finished" and got["data"].get("result") == "1", str(got))

            # 8) history: yurish bazaga yozilgan
            await send(b, {"type": "history"})
            hist = await recv_type(b, "history")
            moves = hist.get("moves", [])
            check("history bazadan yurishni qaytardi",
                  len(moves) == 1 and moves[0].get("ply") == 0 and moves[0].get("seat") == 0
                  and moves[0].get("payload", {}).get("move", {}).get("to") == 36, str(hist))

            # 9) resume: tokA bilan qayta ulanish
            async with websockets.connect(URL) as a2:
                await send(a2, {"type": "resume", "code": code, "token": "tokA"})
                room_a2 = await recv_type(a2, "room")
                check("resume -> room + moves", room_a2.get("seat") == 0
                      and len(room_a2.get("moves", [])) == 1 and room_a2.get("opponent") == "GUEST",
                      str(room_a2))
                peer_b = await recv_type(b, "peer")
                check("guest 'peer online' oldi (host qaytdi)", peer_b.get("online") is True, str(peer_b))
            # a2 yopildi -> guest'ga peer offline kelishi kerak.
            # Render proksisi uzilishni serverga ~10 s kechikish bilan yetkazadi (lokalda darhol),
            # shuning uchun kutish vaqti uzunroq.
            peer_b = await recv_type(b, "peer", timeout=25.0)
            check("a2 uzilgach guest 'peer offline' oldi", peer_b.get("online") is False, str(peer_b))

            # 10) noto'g'ri token bilan resume
            async with websockets.connect(URL) as z:
                await send(z, {"type": "resume", "code": code, "token": "wrong"})
                err = await recv_type(z, "error")
                check("noto'g'ri token -> bad_token", err.get("code") == "bad_token", str(err))

            # 10b) asl host (a) qayta resume qiladi -> yana seat 0
            await send(a, {"type": "resume", "code": code, "token": "tokA"})
            room_a = await recv_type(a, "room")
            check("asl host resume -> room (moves bilan)", room_a.get("seat") == 0
                  and len(room_a.get("moves", [])) == 1, str(room_a))
            peer_b = await recv_type(b, "peer")
            check("guest host qaytganini ko'rdi", peer_b.get("online") is True, str(peer_b))

            # 11) leave
            await send(b, {"type": "leave"})
            left = await recv_type(b, "left")
            check("leave -> left", left.get("type") == "left", str(left))
            peer_a = await recv_type(a, "peer")
            check("guest ketgach host 'peer offline' oldi", peer_a.get("online") is False, str(peer_a))

    print(f"=== NATIJA: {passed} o'tdi, {failed} xato ===")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    asyncio.run(main())
