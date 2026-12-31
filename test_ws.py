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
        check("eski uslub create (rangsiz) -> host oq", room_a.get("color") == "white", str(room_a))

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
            check("guest rangi — host oq bo'lsa qora", room_b.get("color") == "black", str(room_b.get("color")))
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

        # ---------------- XAVFSIZLIK TEKSHIRUVLARI ----------------
        # ---------------- RASMIY AKKAUNT + BOUNTY + TEZKOR O'YIN ----------------
        print("--- rasmiy akkaunt / natija / tezkor o'yin ---")

        async def account_of(sock, token: str = "", name: str = "T") -> dict:
            await send(sock, {"type": "account", "token": token, "name": name})
            return await recv_type(sock, "account")

        async with websockets.connect(URL) as a1:
            # A1) yangi akkaunt: 100 Bounty, token, account_id
            acc_a = await account_of(a1, "", "ALPHA")
            tok_a = acc_a.get("token", "")
            check("yangi akkaunt: 100 Bounty, AC- ID, hex token, 0 statistika",
                  acc_a.get("bounty") == 100 and str(acc_a.get("account_id", "")).startswith("AC-")
                  and len(tok_a) >= 16 and acc_a.get("wins") == 0 and acc_a.get("losses") == 0
                  and acc_a.get("draws") == 0 and acc_a.get("title") == "", str(acc_a))
            acc_a2 = await account_of(a1, tok_a, "ALPHA2")
            check("o'sha token -> o'sha akkaunt (ism yangilandi, Bounty o'zgarmadi)",
                  acc_a2.get("account_id") == acc_a.get("account_id") and acc_a2.get("name") == "ALPHA2"
                  and acc_a2.get("bounty") == 100, str(acc_a2))
            acc_bad = await account_of(a1, "not-a-hex-token", "BAD")
            check("noto'g'ri token -> yangi akkaunt beriladi", acc_bad.get("account_id") != acc_a.get("account_id")
                  and len(acc_bad.get("token", "")) >= 16, str(acc_bad))
            other_acc = await account_of(a1, "", "BETA")
            tok_b = other_acc.get("token", "")
            check("ikkinchi yangi akkaunt ham 100 Bounty", other_acc.get("bounty") == 100
                  and other_acc.get("account_id") != acc_a.get("account_id"))

            # B) Xona kodi orqali o'yin (create/join account_token bilan, vaqt rejimi bilan):
            #    natija ikki tomondan tasdiqlanadi, lekin quick=False — reyting YO'Q
            #    (Bounty/statistika o'zgarmaydi; faqat Quick Match o'zgartiradi).
            await send(a1, {"type": "create", "name": "ALPHA2", "token": "tokR1", "mode": "classic",
                            "color": "white", "account_token": tok_a, "time_control": "blitz_3_2"})
            r_a = await recv_type(a1, "room")
            code_r = r_a.get("code", "")
            check("create account_token bilan -> room + account (100 Bounty)",
                  bool(code_r) and r_a.get("account", {}).get("account_id") == acc_a.get("account_id")
                  and r_a.get("account", {}).get("bounty") == 100, str(r_a))
            check("create vaqt rejimi bilan -> quick=False, time_control='blitz_3_2'",
                  r_a.get("quick") is False and r_a.get("time_control") == "blitz_3_2", str(r_a))

            async with websockets.connect(URL) as b1:
                await send(b1, {"type": "join", "code": code_r, "name": "BETA", "token": "tokR2",
                                "account_token": tok_b})
                r_b = await recv_type(b1, "room")
                peer_a1 = await recv_type(a1, "peer")
                check("join account_token bilan -> room (seat 1) + account BETA 100",
                      r_b.get("seat") == 1 and r_b.get("account", {}).get("account_id") == other_acc.get("account_id")
                      and r_b.get("account", {}).get("bounty") == 100 and peer_a1.get("online") is True, str(r_b))
                check("join xona rejimini oladi: quick=False, time_control='blitz_3_2'",
                      r_b.get("quick") is False and r_b.get("time_control") == "blitz_3_2", str(r_b))

                # Faqat bitta tomon da'vo qilsa — Bounty hali o'zgarmaydi
                await send(b1, {"type": "result", "match_id": code_r, "outcome": "loss",
                                "pgn": "[Event \"Anime Chess\"]\n\n1. e4 e5 0-1\n"})
                w_b = await recv_type(b1, "result_waiting")
                hint_a = await recv_type(a1, "result_claim")
                check("birinchi da'vo -> result_waiting (BETA) va raqibga result_claim ishorasi",
                      w_b.get("match_id") == code_r and hint_a.get("outcome") == "loss", str(hint_a))
                still_b = await account_of(b1, tok_b, "BETA")
                check("bitta da'vodan keyin Bounty hali o'zgarmagan (100)", still_b.get("bounty") == 100, str(still_b))

                # Ikkinchi tomon mos da'vo yuboradi -> ikkalasiga result_confirmed.
                # Xona kodi o'yini (quick=False): rated=False — outcome qaytadi, Bounty/statistika o'zgarmaydi.
                await send(a1, {"type": "result", "match_id": code_r, "outcome": "win"})
                c_a = await recv_type(a1, "result_confirmed")
                c_b = await recv_type(b1, "result_confirmed")
                check("A tasdiq (xona kodi): rated=False, delta 0, Bounty 100 o'zgarmadi, outcome win, opponent BETA",
                      c_a.get("rated") is False and c_a.get("outcome") == "win" and c_a.get("delta") == 0
                      and c_a.get("before") == 100 and c_a.get("after") == 100 and c_a.get("bounty") == 100
                      and c_a.get("wins") == 0 and c_a.get("losses") == 0
                      and c_a.get("opponent") == "BETA" and c_a.get("account_id") == acc_a.get("account_id"),
                      str(c_a))
                check("B tasdiq (xona kodi): rated=False, delta 0, Bounty 100, outcome loss, opponent ALPHA2",
                      c_b.get("rated") is False and c_b.get("outcome") == "loss" and c_b.get("delta") == 0
                      and c_b.get("before") == 100 and c_b.get("after") == 100 and c_b.get("bounty") == 100
                      and c_b.get("wins") == 0 and c_b.get("losses") == 0
                      and c_b.get("opponent") == "ALPHA2" and c_b.get("account_id") == other_acc.get("account_id"),
                      str(c_b))

                # Takroriy xabar: baribir o'zgarmaydi (xona kodi — reyting yozilmaydi)
                await send(a1, {"type": "result", "match_id": code_r, "outcome": "win"})
                c_a2 = await recv_type(a1, "result_confirmed")
                check("takroriy result (xona kodi): rated=False, delta 0, Bounty 100, wins 0",
                      c_a2.get("rated") is False and c_a2.get("delta") == 0 and c_a2.get("bounty") == 100
                      and c_a2.get("wins") == 0, str(c_a2))
                await send(a1, {"type": "result", "match_id": code_r, "outcome": "loss"})
                c_a3 = await recv_type(a1, "result_confirmed")
                check("tasdiqlangan o'yindan keyin boshqa natija ham o'zgarmaydi (yana win, 100, rated=False)",
                      c_a3.get("outcome") == "win" and c_a3.get("rated") is False
                      and c_a3.get("bounty") == 100 and c_a3.get("wins") == 0, str(c_a3))
                acc_now_a = await account_of(a1, tok_a, "ALPHA2")
                acc_now_b = await account_of(b1, tok_b, "BETA")
                check("akkauntlar DB da: A 100 (0 win, 0 loss), B 100 (0 loss, 0 win) — xona kodi reyting emas",
                      acc_now_a.get("bounty") == 100 and acc_now_a.get("wins") == 0 and acc_now_a.get("losses") == 0
                      and acc_now_b.get("bounty") == 100 and acc_now_b.get("losses") == 0
                      and acc_now_b.get("wins") == 0, f"{acc_now_a} / {acc_now_b}")
                # Xato match_id / xato outcome
                await send(a1, {"type": "result", "match_id": "ZZZZZZ", "outcome": "win"})
                err = await recv_type(a1, "error")
                check("boshqa o'yin ID uchun natija -> bad_match", err.get("code") == "bad_match", str(err))
                await send(a1, {"type": "result", "match_id": code_r, "outcome": "hack"})
                err = await recv_type(a1, "error")
                check("noma'lum outcome -> bad_result", err.get("code") == "bad_result", str(err))

                # D) Da'volar mos kelmasa -> disputed, Bounty o'zgarmaydi
                await send(a1, {"type": "create", "name": "ALPHA2", "token": "tokD1", "mode": "classic",
                                "color": "white", "account_token": tok_a})
                r_d = await recv_type(a1, "room")
                code_d = r_d.get("code", "")
                await send(b1, {"type": "join", "code": code_d, "name": "BETA", "token": "tokD2",
                                "account_token": tok_b})
                r_d2 = await recv_type(b1, "room")
                check("dispute xonasi tuzildi (yangi kod, seat 1)", r_d2.get("seat") == 1
                      and r_d2.get("code") == code_d and code_d != code_r, str(r_d2))
                await send(a1, {"type": "result", "match_id": code_d, "outcome": "win"})
                await recv_type(a1, "result_waiting")
                await recv_type(b1, "result_claim")
                await send(a1, {"type": "result", "match_id": code_d, "outcome": "loss"})
                err = await recv_type(a1, "error")
                check("kutilayotganda qarama-qarshi da'vo -> already_claimed",
                      err.get("code") == "already_claimed", str(err))
                await send(b1, {"type": "result", "match_id": code_d, "outcome": "win"})
                d_a = await recv_type(a1, "result_disputed")
                d_b = await recv_type(b1, "result_disputed")
                check("mos kelmaydigan da'volar (win/win) -> ikkalasiga result_disputed",
                      d_a.get("match_id") == code_d and d_b.get("match_id") == code_d, f"{d_a} / {d_b}")
                acc_now_b = await account_of(b1, tok_b, "BETA")
                acc_now_a = await account_of(a1, tok_a, "ALPHA2")
                check("disputed o'yin Bounty/statistikani o'zgartirmaydi (A 100, B 100)",
                      acc_now_a.get("bounty") == 100 and acc_now_a.get("wins") == 0
                      and acc_now_b.get("bounty") == 100 and acc_now_b.get("losses") == 0,
                      f"{acc_now_a} / {acc_now_b}")
                await send(a1, {"type": "result", "match_id": code_d, "outcome": "win"})
                d_a2 = await recv_type(a1, "result_disputed")
                check("disputed o'yin yakuniy (qayta da'vo ham disputed)", d_a2.get("type") == "result_disputed",
                      str(d_a2))

                # E) Tezkor o'yin (REYTINGLI): ikkalasi ham 100 Bounty (xona kodi o'yinlari reyting emas edi)
                await send(a1, {"type": "quick", "mode": "classic", "name": "ALPHA2", "account_token": tok_a})
                qw_a = await recv_type(a1, "quick_waiting")
                check("quick (A, 100) -> quick_waiting, band 100, time_control='' (cheksiz)",
                      qw_a.get("type") == "quick_waiting" and qw_a.get("bounty") == 100
                      and qw_a.get("band") == 100.0 and qw_a.get("mode") == "classic"
                      and qw_a.get("time_control") == "", str(qw_a))
                await send(b1, {"type": "quick", "mode": "classic", "name": "BETA", "account_token": tok_b})
                qr_a = await recv_type(a1, "room")
                qr_b = await recv_type(b1, "room")
                check("quick (B, 100) -> A bilan mos: bitta xona, quick=true, seat 0/1",
                      bool(qr_a.get("code")) and qr_a.get("code") == qr_b.get("code") and qr_a.get("quick") is True
                      and qr_b.get("quick") is True and qr_a.get("seat") == 0 and qr_b.get("seat") == 1
                      and qr_a.get("status") == "playing" and qr_b.get("status") == "playing"
                      and qr_a.get("time_control") == "" and qr_b.get("time_control") == "",
                      f"{qr_a} / {qr_b}")
                check("quick mosligi: raqiblar va Bountylar to'g'ri (A 100 -> raqib 100; B 100 -> raqib 100)",
                      qr_a.get("opponent") == "BETA" and qr_a.get("opponent_bounty") == 100
                      and qr_b.get("opponent") == "ALPHA2" and qr_b.get("opponent_bounty") == 100
                      and qr_a.get("account", {}).get("bounty") == 100 and qr_b.get("account", {}).get("bounty") == 100,
                      f"{qr_a} / {qr_b}")
                check("quick: ranglar qarama-qarshi (biriga white, biriga black)",
                      {qr_a.get("color"), qr_b.get("color")} == {"white", "black"})
                qp_a = await recv_type(a1, "peer")
                qp_b = await recv_type(b1, "peer")
                check("quick: ikkalasi 'peer online' oldi", qp_a.get("online") is True and qp_b.get("online") is True,
                      f"{qp_a} / {qp_b}")
                check("quick xonasida da'vo yo'q, yakunlanmagan", qr_a.get("settled") is False
                      and qr_a.get("claims", {}).get("mine") == "", str(qr_a.get("claims")))
                code_q = str(qr_a.get("code", ""))
                # Tezkor o'yin tugagach: natija ikki tomondan -> tasdiq, RATED (A 100 loss -40 -> 60; B 100 timeout_win +40 -> 140)
                await send(b1, {"type": "result", "match_id": code_q, "outcome": "timeout_win"})
                await recv_type(b1, "result_waiting")
                await recv_type(a1, "result_claim")
                await send(a1, {"type": "result", "match_id": code_q, "outcome": "loss"})
                qc_a = await recv_type(a1, "result_confirmed")
                qc_b = await recv_type(b1, "result_confirmed")
                check("quick o'yin natijasi (reytingli): A loss -40 -> 60, B timeout_win +40 -> 140, rated=True",
                      qc_a.get("rated") is True and qc_a.get("outcome") == "loss" and qc_a.get("delta") == -40
                      and qc_a.get("before") == 100 and qc_a.get("bounty") == 60
                      and qc_b.get("rated") is True and qc_b.get("outcome") == "timeout_win"
                      and qc_b.get("delta") == 40 and qc_b.get("before") == 100 and qc_b.get("bounty") == 140,
                      f"{qc_a} / {qc_b}")

                # E2) Boshqa rejim (full) classic navbatdagi bilan moslashmaydi; bekor qilish
                await send(a1, {"type": "quick", "mode": "full", "account_token": tok_a})
                await recv_type(a1, "quick_waiting")
                await send(b1, {"type": "quick", "mode": "classic", "account_token": tok_b})
                qw_b = await recv_type(b1, "quick_waiting")
                check("turli rejim (A full, B classic) moslashmaydi — ikkalasi kutmoqda",
                      qw_b.get("type") == "quick_waiting" and qw_b.get("mode") == "classic", str(qw_b))
                await send(b1, {"type": "quick_cancel"})
                ql_b = await recv_type(b1, "quick_left")
                await send(a1, {"type": "quick_cancel"})
                ql_a = await recv_type(a1, "quick_left")
                check("quick_cancel -> quick_left", ql_a.get("type") == "quick_left"
                      and ql_b.get("type") == "quick_left")
                # E2b) Vaqt rejimi har xil (A blitz_3, B rapid_10) -> moslashmaydi
                await send(b1, {"type": "quick", "mode": "full", "account_token": tok_b, "time_control": "rapid_10"})
                qw_b2 = await recv_type(b1, "quick_waiting")
                await send(a1, {"type": "quick", "mode": "full", "account_token": tok_a, "time_control": "blitz_3"})
                qw_a2 = await recv_type(a1, "quick_waiting")
                check("turli vaqt rejimi (A blitz_3, B rapid_10) moslashmaydi — ikkalasi kutmoqda",
                      qw_b2.get("type") == "quick_waiting" and qw_b2.get("time_control") == "rapid_10"
                      and qw_a2.get("type") == "quick_waiting" and qw_a2.get("time_control") == "blitz_3",
                      f"{qw_a2} / {qw_b2}")
                await send(a1, {"type": "quick_cancel"})
                await recv_type(a1, "quick_left")
                await send(b1, {"type": "quick_cancel"})
                await recv_type(b1, "quick_left")
                # B navbatda full rejimda (rapid_10); A ham full + rapid_10 bilan tursa — yangi xona
                await send(b1, {"type": "quick", "mode": "full", "account_token": tok_b, "time_control": "rapid_10"})
                await recv_type(b1, "quick_waiting")
                await send(a1, {"type": "quick", "mode": "full", "account_token": tok_a, "time_control": "rapid_10"})
                m_a = await recv_type(a1, "room")
                m_b = await recv_type(b1, "room")
                check("full + bir xil vaqt (rapid_10): A va B qayta moslashdi (yangi xona, quick=true, time_control=rapid_10)",
                      bool(m_a.get("code")) and m_a.get("code") == m_b.get("code")
                      and m_a.get("code") != code_q and m_a.get("quick") is True
                      and m_a.get("time_control") == "rapid_10" and m_b.get("time_control") == "rapid_10",
                      str(m_a))
                code_q2 = str(m_a.get("code", ""))

                # E3) Qayta ulanish (resume): tasdiqlangan natija ham qaytadi (result)
                async with websockets.connect(URL) as a3:
                    await send(a3, {"type": "resume", "code": code_q, "token": qr_a.get("token")})
                    rr = await recv_type(a3, "room")
                    check("resume (avvalgi tasdiqlangan xona): account + settled + result payload (bounty 60, delta -40)",
                          rr.get("settled") is True and rr.get("result", {}).get("outcome") == "loss"
                          and rr.get("result", {}).get("bounty") == 60 and rr.get("result", {}).get("delta") == -40
                          and rr.get("result", {}).get("rated") is True
                          and rr.get("account", {}).get("bounty") == 60
                          and rr.get("account", {}).get("account_id") == acc_a.get("account_id"), str(rr))
                    await recv_type(b1, "peer")
                    # A hozirgi xonaga (code_q2) qaytadi
                    await send(a3, {"type": "resume", "code": code_q2, "token": m_a.get("token")})
                    rr2 = await recv_type(a3, "room")
                    check("resume joriy xonaga: seat m_a bilan bir xil (A ikkinchi qo'shilgani uchun 1), claims bo'sh, settled=false",
                          rr2.get("code") == code_q2 and rr2.get("seat") == m_a.get("seat") and rr2.get("settled") is False
                          and rr2.get("claims", {}).get("mine") == "", str(rr2))
                    await recv_type(b1, "peer")
                    # a3 yangi ulanish; A va B o'rtasidagi o'yin natijasi tasdiqlanadi
                    await send(a3, {"type": "result", "match_id": code_q2, "outcome": "win"})
                    await recv_type(a3, "result_waiting")
                    await recv_type(b1, "result_claim")
                    await send(b1, {"type": "result", "match_id": code_q2, "outcome": "loss"})
                    f_a = await recv_type(a3, "result_confirmed")
                    f_b = await recv_type(b1, "result_confirmed")
                    check("resume dan keyin ham natija tasdiqlanadi (quick): A 60 + 50 = 110, B 140 - 40 = 100",
                          f_a.get("rated") is True and f_a.get("outcome") == "win" and f_a.get("delta") == 50
                          and f_a.get("before") == 60 and f_a.get("bounty") == 110
                          and f_b.get("rated") is True and f_b.get("outcome") == "loss"
                          and f_b.get("delta") == -40 and f_b.get("before") == 140 and f_b.get("bounty") == 100,
                          f"{f_a} / {f_b}")

        # E4) Eski (akkauntsiz) xona: natija yuborilsa -> no_account, Bounty o'zgarmaydi
        async with websockets.connect(URL) as lg1:
            await send(lg1, {"type": "create", "name": "LEG1", "token": "tokL1", "mode": "classic"})
            rl = await recv_type(lg1, "room")
            code_l = str(rl.get("code", ""))
            check("akkauntsiz (eski uslub) xona yaratildi, account maydoni yo'q",
                  bool(code_l) and "account" not in rl, str(rl))
            await send(lg1, {"type": "result", "match_id": code_l, "outcome": "win"})
            err = await recv_type(lg1, "error")
            check("akkauntsiz o'yinda natija -> no_account", err.get("code") == "no_account", str(err))

        # ---------------- LEADERBOARD: kunlik / haftalik / oylik / yillik ----------------
        print("--- leaderboard (kunlik/haftalik/oylik/yillik) ---")

        async def board_of(sock, period: str, token=None) -> dict:
            msg = {"type": "leaderboard", "period": period}
            if token is not None:
                msg["account_token"] = token
            await send(sock, msg)
            return await recv_type(sock, "leaderboard")

        async with websockets.connect(URL) as l1, websockets.connect(URL) as l2:
            # Yangi akkauntlar: LBALPHA, LBBETA (bitta tasdiqlangan o'yin o'ynaydi), LBIDLE (o'ynamaydi)
            lb_a = await account_of(l1, "", "LBALPHA")
            lb_b = await account_of(l2, "", "LBBETA")
            lb_c = await account_of(l1, "", "LBIDLE")
            tok_la, tok_lb, tok_lc = lb_a.get("token", ""), lb_b.get("token", ""), lb_c.get("token", "")
            # Xona `quick` orqali ochiladi (create limitini sarflamaydi): ikkalasi ham 100 Bounty.
            await send(l1, {"type": "quick", "mode": "classic", "name": "LBALPHA", "account_token": tok_la})
            await recv_type(l1, "quick_waiting")
            await send(l2, {"type": "quick", "mode": "classic", "name": "LBBETA", "account_token": tok_lb})
            r_l1 = await recv_type(l1, "room")
            r_l2 = await recv_type(l2, "room")
            code_lb = str(r_l1.get("code", ""))
            await recv_type(l1, "peer")
            await recv_type(l2, "peer")
            check("leaderboard o'yini uchun xona tuzildi (quick: A seat 0, B seat 1)",
                  bool(code_lb) and r_l1.get("code") == r_l2.get("code")
                  and r_l1.get("seat") == 0 and r_l2.get("seat") == 1, f"{r_l1} / {r_l2}")
            await send(l2, {"type": "result", "match_id": code_lb, "outcome": "loss"})
            await recv_type(l2, "result_waiting")
            await recv_type(l1, "result_claim")
            await send(l1, {"type": "result", "match_id": code_lb, "outcome": "win"})
            cf_l1 = await recv_type(l1, "result_confirmed")
            cf_l2 = await recv_type(l2, "result_confirmed")
            check("leaderboard o'yini tasdiqlandi: A win +50 (150), B loss -40 (60)",
                  cf_l1.get("delta") == 50 and cf_l1.get("bounty") == 150
                  and cf_l2.get("delta") == -40 and cf_l2.get("bounty") == 60, f"{cf_l1} / {cf_l2}")

            # noto'g'ri davr
            await send(l1, {"type": "leaderboard", "period": "hourly"})
            err = await recv_type(l1, "error")
            check("leaderboard: noto'g'ri davr -> bad_period", err.get("code") == "bad_period", str(err))

            # anonim so'rov (yangi soket, akkaunt yo'q): me=null, barcha is_me=false
            async with websockets.connect(URL) as l_anon:
                day_anon = await board_of(l_anon, "daily")
            anon_entries = day_anon.get("entries", [])
            check("leaderboard (anonim): type=leaderboard, period=daily, me=null, is_me yo'q",
                  day_anon.get("type") == "leaderboard" and day_anon.get("period") == "daily"
                  and isinstance(anon_entries, list) and day_anon.get("me") is None
                  and all(e.get("is_me") is False for e in anon_entries if isinstance(e, dict)),
                  str(day_anon)[:300])

            # A nuqtai nazari: daily
            day_a = await board_of(l1, "daily", tok_la)
            ents_a = day_a.get("entries", [])
            idx_a = next((i for i, e in enumerate(ents_a) if e.get("account_id") == lb_a.get("account_id")), -1)
            idx_b = next((i for i, e in enumerate(ents_a) if e.get("account_id") == lb_b.get("account_id")), -1)
            ea = ents_a[idx_a] if idx_a >= 0 else {}
            eb = ents_a[idx_b] if idx_b >= 0 else {}
            check("daily (A): A va B jadvalda, o'sish +50 / -40, o'yinlar 1, A is_me=true, B is_me=false",
                  idx_a >= 0 and idx_b >= 0 and ea.get("gain") == 50 and eb.get("gain") == -40
                  and ea.get("is_me") is True and eb.get("is_me") is False
                  and ea.get("rank") == idx_a + 1 and eb.get("rank") == idx_b + 1
                  and ea.get("games") == 1 and ea.get("wins") == 1 and ea.get("losses") == 0
                  and eb.get("games") == 1 and eb.get("wins") == 0 and eb.get("losses") == 1
                  and ea.get("bounty") == 150 and eb.get("bounty") == 60
                  and ea.get("title") == "" and len(ents_a) <= 20, f"{ea} / {eb}")
            check("daily tartib: gain kamayish tartibida (A B dan oldin, rank 1..n)",
                  idx_a < idx_b and all(
                      ents_a[i].get("gain") >= ents_a[i + 1].get("gain") for i in range(len(ents_a) - 1))
                  and [e.get("rank") for e in ents_a] == list(range(1, len(ents_a) + 1)),
                  str([(e.get("rank"), e.get("name"), e.get("gain")) for e in ents_a])[:240])
            check("daily (A): me — o'z qatori (rank, gain, is_me)",
                  isinstance(day_a.get("me"), dict) and day_a["me"].get("rank") == idx_a + 1
                  and day_a["me"].get("gain") == 50 and day_a["me"].get("account_id") == lb_a.get("account_id")
                  and day_a["me"].get("is_me") is True and day_a.get("total", 0) >= 2,
                  str(day_a.get("me")))
            raw_day = json.dumps(day_a)
            check("leaderboard javobida token/parol yo'q (na A, na B tokeni, na 'token' maydoni)",
                  tok_la not in raw_day and tok_lb not in raw_day and '"token"' not in raw_day)

            # B nuqtai nazari: is_me faqat B uchun
            day_b = await board_of(l2, "daily", tok_lb)
            eb_b = next((e for e in day_b.get("entries", []) if e.get("account_id") == lb_b.get("account_id")), {})
            ea_b = next((e for e in day_b.get("entries", []) if e.get("account_id") == lb_a.get("account_id")), {})
            check("daily (B): B is_me=true, A is_me=false, me.gain=-40",
                  eb_b.get("is_me") is True and ea_b.get("is_me") is False
                  and day_b.get("me", {}).get("gain") == -40
                  and day_b.get("me", {}).get("account_id") == lb_b.get("account_id"),
                  f"{eb_b} / {ea_b} / {day_b.get('me')}")

            # Davrda o'ynamagan akkaunt: jadvalda yo'q, me.rank=0
            day_c = await board_of(l1, "daily", tok_lc)
            c_ids = [e.get("account_id") for e in day_c.get("entries", [])]
            check("davrda o'ynamagan akkaunt jadvalda yo'q, me.rank=0 (gain 0, games 0)",
                  lb_c.get("account_id") not in c_ids and day_c.get("me", {}).get("rank") == 0
                  and day_c.get("me", {}).get("account_id") == lb_c.get("account_id")
                  and day_c.get("me", {}).get("gain") == 0 and day_c.get("me", {}).get("games") == 0,
                  str(day_c.get("me")))

            # Noto'g'ri token: me=null, lekin jadval baribir qaytadi
            day_bad = await board_of(l1, "daily", "zzzz-not-hex")
            check("noto'g'ri token bilan: me=null, jadval baribir qaytadi",
                  day_bad.get("me") is None and isinstance(day_bad.get("entries"), list)
                  and len(day_bad.get("entries", [])) >= 1, str(day_bad)[:200])

            # To'rt davrning barchasi: A jadvalda, gain=+50, since mavjud
            for per in ("daily", "weekly", "monthly", "yearly"):
                bd = await board_of(l1, per, tok_la)
                ent = next((e for e in bd.get("entries", []) if e.get("account_id") == lb_a.get("account_id")), {})
                check(f"davr '{per}': A jadvalda gain=+50, me.rank == A.rank, since bor",
                      bd.get("type") == "leaderboard" and bd.get("period") == per
                      and ent.get("gain") == 50 and bool(bd.get("since"))
                      and bd.get("me", {}).get("rank") == ent.get("rank")
                      and bd.get("me", {}).get("is_me") is True, str(bd)[:240])

        # ---------------- O'YINNI TASHLAB KETISH (abandon) + DEV set_bounty ----------------
        print("--- abandon (abort / loss) va set_bounty ---")
        async with websockets.connect(URL) as d1, websockets.connect(URL) as d2:
            dn_a = await account_of(d1, "", "ABANDONA")
            dn_b = await account_of(d2, "", "ABANDONB")
            tok_da, tok_db = dn_a.get("token", ""), dn_b.get("token", "")
            # set_bounty: oddiy akkauntga taqiqlangan
            await send(d1, {"type": "set_bounty", "bounty": 500, "account_token": tok_da})
            err = await recv_type(d1, "error")
            check("set_bounty oddiy akkauntga -> forbidden", err.get("code") == "forbidden", str(err))
            # "destroyer" akkaunti: ruxsat (Bounty oshadi, peak yangilanadi; pasaytirilsa peak saqlanadi)
            dst = await account_of(d1, "", "destroyer")
            tok_ds = dst.get("token", "")
            await send(d1, {"type": "set_bounty", "bounty": 1234, "account_token": tok_ds})
            st_acc = await recv_type(d1, "account")
            check("set_bounty destroyer -> account bounty 1234, peak 1234",
                  st_acc.get("name") == "destroyer" and st_acc.get("bounty") == 1234
                  and st_acc.get("peak_bounty") == 1234, str(st_acc))
            await send(d1, {"type": "set_bounty", "bounty": -5, "account_token": tok_ds})
            err = await recv_type(d1, "error")
            check("set_bounty manfiy -> bad_bounty", err.get("code") == "bad_bounty", str(err))
            await send(d1, {"type": "set_bounty", "bounty": 100, "account_token": tok_ds})
            st_acc2 = await recv_type(d1, "account")
            check("set_bounty pasaytirish: bounty 100, peak 1234 saqlanadi",
                  st_acc2.get("bounty") == 100 and st_acc2.get("peak_bounty") == 1234, str(st_acc2))

            # --- 1) 10 yurishdan kam: o'yin bekor ("abort"), chiqqan -40, raqib 0
            await send(d1, {"type": "quick", "mode": "classic", "name": "ABANDONA", "account_token": tok_da})
            await recv_type(d1, "quick_waiting")
            await send(d2, {"type": "quick", "mode": "classic", "name": "ABANDONB", "account_token": tok_db})
            qa = await recv_type(d1, "room")
            qb = await recv_type(d2, "room")
            await recv_type(d1, "peer")
            await recv_type(d2, "peer")
            check("abandon uchun quick xona tuzildi", bool(qa.get("code")) and qa.get("code") == qb.get("code")
                  and qa.get("quick") is True, f"{qa} / {qb}")
            # bazada 2 ta yurish bor
            for ply in (0, 1):
                await send(d1, {"type": "relay", "data": {"type": "move", "ply": ply,
                    "move": {"from": 52, "to": 36, "cap_sq": -1}, "chain_to": -1}})
                await recv_type(d2, "relay")
            # mijoz "aborted": False, moves: 50 desa ham server BAZADAGI 2 yurishga qaraydi -> abort
            await send(d1, {"type": "abandon", "aborted": False, "moves": 50, "account_token": tok_da})
            ab_d1 = await recv_type(d1, "abandoned")
            rl_d2 = await recv_type(d2, "relay")
            rc_d2 = await recv_type(d2, "result_confirmed")
            check("abandon (<10 yurish): chiqqanga 'abandoned', aborted=True, bounty 60, losses 0",
                  ab_d1.get("aborted") is True and ab_d1.get("account", {}).get("bounty") == 60
                  and ab_d1.get("account", {}).get("losses") == 0, str(ab_d1))
            check("abandon (<10): raqibga relay state finished reason=abort result=0",
                  rl_d2.get("data", {}).get("type") == "state"
                  and rl_d2.get("data", {}).get("status") == "finished"
                  and rl_d2.get("data", {}).get("reason") == "abort"
                  and rl_d2.get("data", {}).get("result") == "0", str(rl_d2))
            check("abandon (<10): raqib result_confirmed outcome=abort delta 0, bounty 100, wins 0, losses 0",
                  rc_d2.get("outcome") == "abort" and rc_d2.get("delta") == 0 and rc_d2.get("bounty") == 100
                  and rc_d2.get("wins") == 0 and rc_d2.get("losses") == 0, str(rc_d2))

            # --- 2) 10+ yurish: chiqqan mag'lubiyat (FIXED -40), raqib g'alaba (+50)
            await send(d1, {"type": "quick", "mode": "full", "name": "ABANDONA", "account_token": tok_da})
            await recv_type(d1, "quick_waiting")
            await send(d2, {"type": "quick", "mode": "full", "name": "ABANDONB", "account_token": tok_db})
            qa2 = await recv_type(d1, "room")
            qb2 = await recv_type(d2, "room")
            await recv_type(d1, "peer")
            await recv_type(d2, "peer")
            check("abandon (10+) uchun yangi quick xona", bool(qa2.get("code")) and qa2.get("code") == qb2.get("code")
                  and qa2.get("code") != qa.get("code") and qa2.get("quick") is True, str(qa2))
            for ply in range(10):
                sender, receiver = (d1, d2) if ply % 2 == 0 else (d2, d1)
                await send(sender, {"type": "relay", "data": {"type": "move", "ply": ply,
                    "move": {"from": 52, "to": 36, "cap_sq": -1}, "chain_to": -1}})
                await recv_type(receiver, "relay")
            await send(d2, {"type": "abandon", "account_token": tok_db})
            ab2 = await recv_type(d2, "abandoned")
            rl1 = await recv_type(d1, "relay")
            rc1 = await recv_type(d1, "result_confirmed")
            exp_res = "1" if qa2.get("color") == "white" else "-1"
            check("abandon (10+ yurish): chiqqan B aborted=False, -40 -> 60, losses 1",
                  ab2.get("aborted") is False and ab2.get("account", {}).get("bounty") == 60
                  and ab2.get("account", {}).get("losses") == 1, str(ab2))
            check("abandon (10+): qolgan A g'alaba +50 -> 110, wins 1; relay reason=abandon, result raqib rangi",
                  rc1.get("outcome") == "win" and rc1.get("delta") == 50 and rc1.get("bounty") == 110
                  and rc1.get("wins") == 1 and rc1.get("rated") is True
                  and rl1.get("data", {}).get("reason") == "abandon"
                  and rl1.get("data", {}).get("result") == exp_res, f"{rc1} / {rl1}")

        print("--- xavfsizlik ---")
        # 12) haddan tashqari katta xabar -> too_large va ulanish yopiladi
        async with websockets.connect(URL, max_size=None) as big:
            await big.send(json.dumps({"type": "ping", "pad": "x" * 20000}))
            err = await recv_type(big, "error")
            check("katta xabar (20 KB) -> too_large", err.get("code") == "too_large", str(err))

        # 13) relay mazmuni tekshiriladi: yaroqsiz ma'lumot bazaga yozilmaydi va raqibga ketmaydi
        async with websockets.connect(URL) as h:
            await send(h, {"type": "create", "name": "SEC", "token": "tokH", "mode": "classic", "color": "black"})
            rh = await recv_type(h, "room")
            rcode = rh.get("code", "")
            check("xavfsizlik xonasi yaratildi", rh.get("seat") == 0 and len(rcode) == 6, str(rh))
            check("host qora tanladi + classic rejim -> color black, mode classic",
                  rh.get("color") == "black" and rh.get("mode") == "classic", str(rh))
            async with websockets.connect(URL) as g:
                await send(g, {"type": "join", "code": rcode, "name": "SECG", "token": "tokG"})
                rg = await recv_type(g, "room")
                await recv_type(h, "peer")
                check("xavfsizlik xonasiga guest qo'shildi", rg.get("seat") == 1, str(rg))
                check("host qora bo'lsa mehmon oq oladi + mode classic",
                      rg.get("color") == "white" and rg.get("mode") == "classic", str(rg))

                await send(h, {"type": "relay", "data": {"type": "move", "ply": 0, "move": {"from": 52, "to": 99}}})
                err = await recv_type(h, "error")
                check("noto'g'ri manzil (to=99) -> bad_move", err.get("code") == "bad_move", str(err))

                await send(h, {"type": "relay", "data": {"type": "move", "ply": 100000, "move": {"from": 52, "to": 36}}})
                err = await recv_type(h, "error")
                check("ply=100000 -> bad_move", err.get("code") == "bad_move", str(err))

                await send(h, {"type": "relay", "data": {"type": "move", "ply": True, "move": {"from": 52, "to": 36}}})
                err = await recv_type(h, "error")
                check("ply=True (bool) -> bad_move", err.get("code") == "bad_move", str(err))

                await send(h, {"type": "relay", "data": {"type": "move", "ply": 0, "move": {"from": 52, "to": 36, "cap_sq": 70}}})
                err = await recv_type(h, "error")
                check("cap_sq=70 -> bad_move", err.get("code") == "bad_move", str(err))

                await send(h, {"type": "relay", "data": {"type": "state", "status": "finished", "result": "hack", "state": {"fen": "x"}}})
                err = await recv_type(h, "error")
                check("noto'g'ri natija (result='hack') -> bad_state", err.get("code") == "bad_state", str(err))

                await send(h, {"type": "relay", "data": {"type": "state", "status": "playing", "result": "1", "state": {"fen": "x"}}})
                err = await recv_type(h, "error")
                check("status='playing' -> bad_state", err.get("code") == "bad_state", str(err))

                await send(h, {"type": "relay", "data": {"type": "eval", "cmd": "1+1"}})
                err = await recv_type(h, "error")
                check("notanish relay turi -> bad_relay", err.get("code") == "bad_relay", str(err))

                await send(h, {"type": "relay", "data": {"type": "move", "ply": 0, "move": {"from": 52, "to": 36}, "pad": "y" * 13000}})
                err = await recv_type(h, "error")
                check("relay 13 KB (xabar 16 KB dan kichik) -> too_large", err.get("code") == "too_large", str(err))

                leaked = False
                try:
                    await recv(g, 0.8)
                    leaked = True
                except asyncio.TimeoutError:
                    pass
                check("yaroqsiz relaylarning hech biri raqibga yetmadi", not leaked)

                await send(g, {"type": "history"})
                hist = await recv_type(g, "history")
                check("yaroqsiz yurishlar bazaga yozilmadi", hist.get("moves") == [], str(hist))

                # toza yurish endi ham o'tadi
                await send(h, {"type": "relay", "data": {"type": "move", "ply": 0, "move": {"from": 52, "to": 36}, "chain_to": -1}})
                got = await recv_type(g, "relay")
                check("toza yurish keyin ham o'tadi", got.get("data", {}).get("ply") == 0, str(got))

                # 14) bitta soket boshqa xonaga o'tsa — eskisidan chiqariladi, eski raqib 'peer offline' oladi
                await send(h, {"type": "create", "name": "SEC2", "token": "tokH2", "mode": "full", "color": "random"})
                r2 = await recv_type(h, "room")
                peer_g = await recv_type(g, "peer")
                check("xona almashtirganda eski raqib 'peer offline' oldi",
                      peer_g.get("online") is False and peer_g.get("seat") == 0, str(peer_g))
                check("yangi xona yaratildi (boshqa kod)",
                      r2.get("seat") == 0 and len(r2.get("code", "")) == 6 and r2.get("code") != rcode, str(r2))
                check("random rang -> white yoki black qilib qaytdi",
                      r2.get("color") in ("white", "black"), str(r2.get("color")))

    # ---------------- TEZLIK CHEGARASI (rate limit) ----------------
    print("--- tezlik chegarasi ---")
    # 15) bitta ulanishdan portlash: 60 ta ping -> rate_limited, keyin ulanish yopiladi
    async with websockets.connect(URL) as f:
        for _ in range(60):
            try:
                await f.send(json.dumps({"type": "ping"}))
            except websockets.ConnectionClosed:
                break
        got_rl = False
        closed = False
        for _ in range(150):
            try:
                msg = await recv(f, 5.0)
            except websockets.ConnectionClosed:
                closed = True
                break
            if msg.get("type") == "error" and msg.get("code") == "rate_limited":
                got_rl = True
        check("portlash (60 ta ping) -> rate_limited", got_rl)
        check("portlashdan keyin ulanish yopildi", closed)

    window_active = False
    # 16) join brute-force: noto'g'ri kodlarni ketma-ket ko'p urinish -> rate_limited
    async with websockets.connect(URL) as bf:
        limited_join = False
        not_found = 0
        for i in range(30):
            ch = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"[i % 32]
            await send(bf, {"type": "join", "code": "ZZZZZ" + ch, "name": "BF", "token": "bf" + str(i)})
            msg = await recv_type(bf, "error")
            if msg.get("code") == "rate_limited":
                limited_join = True
                break
            if msg.get("code") in ("room_not_found", "room_closed"):
                not_found += 1
        window_active = window_active or limited_join
        check("join brute-force -> rate_limited", limited_join and not_found > 0, f"not_found={not_found}")

        # 17) create flood: xona yaratishni ketma-ket ko'p marta so'rash -> rate_limited
        limited_create = False
        created = 0
        for i in range(12):
            try:
                await send(bf, {"type": "create", "name": "FL", "token": "fl" + str(i), "mode": "full"})
                msg = await recv(bf, 8.0)
            except websockets.ConnectionClosed:
                break
            if msg.get("type") == "error" and msg.get("code") == "rate_limited":
                limited_create = True
                break
            if msg.get("type") == "room":
                created += 1
        window_active = window_active or limited_create
        check("create flood -> rate_limited", limited_create, f"created={created}")

    if window_active:
        # IP oynasi (30 s) tiklanishini kutamiz — keyingi o'yinlar bloklanmasligi uchun.
        print("  ... IP chegarasi oynasi tiklanishi kutilmoqda (31 s)")
        await asyncio.sleep(31.0)

    print(f"=== NATIJA: {passed} o'tdi, {failed} xato ===")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    asyncio.run(main())
