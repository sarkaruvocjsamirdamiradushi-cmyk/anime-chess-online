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

            # B) Rasmiy o'yin: create/join account_token bilan, natija ikki tomondan tasdiqlanadi
            await send(a1, {"type": "create", "name": "ALPHA2", "token": "tokR1", "mode": "classic",
                            "color": "white", "account_token": tok_a})
            r_a = await recv_type(a1, "room")
            code_r = r_a.get("code", "")
            check("create account_token bilan -> room + account (100 Bounty)",
                  bool(code_r) and r_a.get("account", {}).get("account_id") == acc_a.get("account_id")
                  and r_a.get("account", {}).get("bounty") == 100, str(r_a))

            async with websockets.connect(URL) as b1:
                await send(b1, {"type": "join", "code": code_r, "name": "BETA", "token": "tokR2",
                                "account_token": tok_b})
                r_b = await recv_type(b1, "room")
                peer_a1 = await recv_type(a1, "peer")
                check("join account_token bilan -> room (seat 1) + account BETA 100",
                      r_b.get("seat") == 1 and r_b.get("account", {}).get("account_id") == other_acc.get("account_id")
                      and r_b.get("account", {}).get("bounty") == 100 and peer_a1.get("online") is True, str(r_b))

                # Faqat bitta tomon da'vo qilsa — Bounty hali o'zgarmaydi
                await send(b1, {"type": "result", "match_id": code_r, "outcome": "loss",
                                "pgn": "[Event \"Anime Chess\"]\n\n1. e4 e5 0-1\n"})
                w_b = await recv_type(b1, "result_waiting")
                hint_a = await recv_type(a1, "result_claim")
                check("birinchi da'vo -> result_waiting (BETA) va raqibga result_claim ishorasi",
                      w_b.get("match_id") == code_r and hint_a.get("outcome") == "loss", str(hint_a))
                still_b = await account_of(b1, tok_b, "BETA")
                check("bitta da'vodan keyin Bounty hali o'zgarmagan (100)", still_b.get("bounty") == 100, str(still_b))

                # Ikkinchi tomon mos da'vo yuboradi -> ikkalasiga result_confirmed
                await send(a1, {"type": "result", "match_id": code_r, "outcome": "win"})
                c_a = await recv_type(a1, "result_confirmed")
                c_b = await recv_type(b1, "result_confirmed")
                check("A tasdiq: win +50, 100 -> 150, wins 1, opponent BETA 60",
                      c_a.get("outcome") == "win" and c_a.get("delta") == 50 and c_a.get("before") == 100
                      and c_a.get("after") == 150 and c_a.get("bounty") == 150 and c_a.get("wins") == 1
                      and c_a.get("losses") == 0 and c_a.get("opponent") == "BETA"
                      and c_a.get("opponent_bounty") == 60 and c_a.get("account_id") == acc_a.get("account_id"),
                      str(c_a))
                check("B tasdiq: loss -40, 100 -> 60, losses 1, opponent ALPHA2 150",
                      c_b.get("outcome") == "loss" and c_b.get("delta") == -40 and c_b.get("before") == 100
                      and c_b.get("after") == 60 and c_b.get("bounty") == 60 and c_b.get("losses") == 1
                      and c_b.get("wins") == 0 and c_b.get("opponent") == "ALPHA2"
                      and c_b.get("opponent_bounty") == 150 and c_b.get("account_id") == other_acc.get("account_id"),
                      str(c_b))

                # Takroriy xabar: ikki marta mukofot yo'q
                await send(a1, {"type": "result", "match_id": code_r, "outcome": "win"})
                c_a2 = await recv_type(a1, "result_confirmed")
                check("takroriy result -> yana tasdiq, lekin Bounty 150 va wins 1 (mukofot ikki marta emas)",
                      c_a2.get("delta") == 50 and c_a2.get("before") == 100 and c_a2.get("after") == 150
                      and c_a2.get("bounty") == 150 and c_a2.get("wins") == 1, str(c_a2))
                await send(a1, {"type": "result", "match_id": code_r, "outcome": "loss"})
                c_a3 = await recv_type(a1, "result_confirmed")
                check("tasdiqlangan o'yindan keyin boshqa natija ham natijani o'zgartirmaydi (yana win, 150)",
                      c_a3.get("outcome") == "win" and c_a3.get("bounty") == 150 and c_a3.get("wins") == 1, str(c_a3))
                acc_now_a = await account_of(a1, tok_a, "ALPHA2")
                acc_now_b = await account_of(b1, tok_b, "BETA")
                check("akkauntlar DB da: A 150 (1 win, 0 loss), B 60 (1 loss, 0 win)",
                      acc_now_a.get("bounty") == 150 and acc_now_a.get("wins") == 1 and acc_now_a.get("losses") == 0
                      and acc_now_b.get("bounty") == 60 and acc_now_b.get("losses") == 1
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
                check("disputed o'yin Bounty/statistikani o'zgartirmaydi", acc_now_a.get("bounty") == 150
                      and acc_now_a.get("wins") == 1 and acc_now_b.get("bounty") == 60
                      and acc_now_b.get("losses") == 1, f"{acc_now_a} / {acc_now_b}")
                await send(a1, {"type": "result", "match_id": code_d, "outcome": "win"})
                d_a2 = await recv_type(a1, "result_disputed")
                check("disputed o'yin yakuniy (qayta da'vo ham disputed)", d_a2.get("type") == "result_disputed",
                      str(d_a2))

                # E) Tezkor o'yin: eng yaqin Bounty (150 va 60, farq 90 <= 100)
                await send(a1, {"type": "quick", "mode": "classic", "name": "ALPHA2", "account_token": tok_a})
                qw_a = await recv_type(a1, "quick_waiting")
                check("quick (A, 150) -> quick_waiting, band 100",
                      qw_a.get("type") == "quick_waiting" and qw_a.get("bounty") == 150
                      and qw_a.get("band") == 100.0 and qw_a.get("mode") == "classic", str(qw_a))
                await send(b1, {"type": "quick", "mode": "classic", "name": "BETA", "account_token": tok_b})
                qr_a = await recv_type(a1, "room")
                qr_b = await recv_type(b1, "room")
                check("quick (B, 60) -> A bilan mos: bitta xona, quick=true, seat 0/1",
                      bool(qr_a.get("code")) and qr_a.get("code") == qr_b.get("code") and qr_a.get("quick") is True
                      and qr_b.get("quick") is True and qr_a.get("seat") == 0 and qr_b.get("seat") == 1
                      and qr_a.get("status") == "playing" and qr_b.get("status") == "playing",
                      f"{qr_a} / {qr_b}")
                check("quick mosligi: raqiblar va Bountylar to'g'ri (A 150 -> raqib 60; B 60 -> raqib 150)",
                      qr_a.get("opponent") == "BETA" and qr_a.get("opponent_bounty") == 60
                      and qr_b.get("opponent") == "ALPHA2" and qr_b.get("opponent_bounty") == 150
                      and qr_a.get("account", {}).get("bounty") == 150 and qr_b.get("account", {}).get("bounty") == 60,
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
                # Tezkor o'yin tugagach: natija ikki tomondan -> tasdiq (A 150 loss -40 -> 110; B 60 timeout_win +40 -> 100)
                await send(b1, {"type": "result", "match_id": code_q, "outcome": "timeout_win"})
                await recv_type(b1, "result_waiting")
                await recv_type(a1, "result_claim")
                await send(a1, {"type": "result", "match_id": code_q, "outcome": "loss"})
                qc_a = await recv_type(a1, "result_confirmed")
                qc_b = await recv_type(b1, "result_confirmed")
                check("quick o'yin natijasi: A loss -40 -> 110, B timeout_win +40 -> 100",
                      qc_a.get("outcome") == "loss" and qc_a.get("delta") == -40 and qc_a.get("bounty") == 110
                      and qc_b.get("outcome") == "timeout_win" and qc_b.get("delta") == 40
                      and qc_b.get("bounty") == 100, f"{qc_a} / {qc_b}")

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
                # B navbatda full rejimda; A (full) qayta navbatga tursa — yangi xona
                await send(b1, {"type": "quick", "mode": "full", "account_token": tok_b})
                await recv_type(b1, "quick_waiting")
                await send(a1, {"type": "quick", "mode": "full", "account_token": tok_a})
                m_a = await recv_type(a1, "room")
                m_b = await recv_type(b1, "room")
                check("full rejimda A va B qayta moslashdi (yangi xona)",
                      bool(m_a.get("code")) and m_a.get("code") == m_b.get("code")
                      and m_a.get("code") != code_q, str(m_a))
                code_q2 = str(m_a.get("code", ""))

                # E3) Qayta ulanish (resume): tasdiqlangan natija ham qaytadi (result)
                async with websockets.connect(URL) as a3:
                    await send(a3, {"type": "resume", "code": code_q, "token": qr_a.get("token")})
                    rr = await recv_type(a3, "room")
                    check("resume (avvalgi tasdiqlangan xona): account + settled + result payload",
                          rr.get("settled") is True and rr.get("result", {}).get("outcome") == "loss"
                          and rr.get("result", {}).get("bounty") == 110 and rr.get("result", {}).get("delta") == -40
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
                    check("resume dan keyin ham natija tasdiqlanadi: A 110 + 50 = 160, B 100 - 40 = 60",
                          f_a.get("outcome") == "win" and f_a.get("delta") == 50 and f_a.get("before") == 110
                          and f_a.get("bounty") == 160 and f_b.get("outcome") == "loss"
                          and f_b.get("delta") == -40 and f_b.get("bounty") == 60, f"{f_a} / {f_b}")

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
