"""Anime Chess onlayn serveri — Bounty qoidalari va tezkor o'yin navbati unit testlari.

Ishga tushirish (server kerak emas, DB kerak emas):
    .venv\\Scripts\\python.exe test_quick_queue.py
"""
from __future__ import annotations

import json
import sys

import app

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


class FakeWS:
    pass


def mk(ws, acc: str, bounty: int, mode: str = "full", joined: float = 0.0,
       time_control: str = "") -> dict:
    return {"sess": app.Session(ws, "127.0.0.1"), "account_id": acc, "token": "a" * 16,
            "name": acc, "mode": mode, "time_control": time_control,
            "bounty": bounty, "joined_at": joined}


def test_bounty_rules() -> None:
    print("--- Bounty qoidalari (100-899 / 900+) ---")
    check("yangi akkaunt 100 Bounty", app.START_BOUNTY == 100)
    check("100 + win = +50", app.bounty_delta(100, "win") == 50)
    check("100 + loss = -40", app.bounty_delta(100, "loss") == -40)
    check("100 + draw = +5", app.bounty_delta(100, "draw") == 5)
    check("100 + timeout_win = +40", app.bounty_delta(100, "timeout_win") == 40)
    check("899 (eski diapazon) + win = +50", app.bounty_delta(899, "win") == 50
          and 899 + app.bounty_delta(899, "win") == 949)
    check("890 + win = 940", 890 + app.bounty_delta(890, "win") == 940)
    check("900+ win = +25", app.bounty_delta(900, "win") == 25 and app.bounty_delta(940, "win") == 25)
    check("900+ loss = -15", app.bounty_delta(900, "loss") == -15 and app.bounty_delta(3800, "loss") == -15)
    check("900+ draw = -1", app.bounty_delta(900, "draw") == -1 and app.bounty_delta(5000, "draw") == -1)
    check("900+ timeout_win = +20", app.bounty_delta(900, "timeout_win") == 20)
    check("Bounty manfiy bo'lmaydi: 10 + loss = -10 (0 ga)", app.bounty_delta(10, "loss") == -10)
    check("Bounty manfiy bo'lmaydi: 0 + loss = 0", app.bounty_delta(0, "loss") == 0)
    check("noma'lum natija = 0", app.bounty_delta(500, "hack") == 0)
    check("OUTCOMES: win, loss, draw, timeout_win", tuple(app.OUTCOMES) == ("win", "loss", "draw", "timeout_win"))


def test_titles() -> None:
    print("--- Unvon kodlari ---")
    for b, want in ((0, ""), (2999, ""), (3000, "ss"), (3799, "ss"), (3800, "dp"), (4199, "dp"),
                    (4200, "kf"), (4999, "kf"), (5000, "pk"), (99999, "pk")):
        check(f"title_code({b}) == '{want}'", app.title_code(b) == want, app.title_code(b))


def test_agree_pairs() -> None:
    print("--- Natija da'volari mosligi ---")
    check("win/loss mos", ("win", "loss") in app.AGREE and ("loss", "win") in app.AGREE)
    check("draw/draw mos", ("draw", "draw") in app.AGREE)
    check("timeout_win/loss mos", ("timeout_win", "loss") in app.AGREE and ("loss", "timeout_win") in app.AGREE)
    check("win/win mos emas", ("win", "win") not in app.AGREE)
    check("timeout_win/win mos emas", ("timeout_win", "win") not in app.AGREE)
    check("draw/loss mos emas", ("draw", "loss") not in app.AGREE)


def test_clean_token() -> None:
    print("--- Token tekshiruvi ---")
    check("32 hex token qabul qilinadi (kichik harfga)", app._clean_token("AB" * 16) == "ab" * 16)
    check("juda qisqa token rad etiladi", app._clean_token("abc123") == "")
    check("hex bo'lmagan token rad etiladi", app._clean_token("z" * 32) == "")
    check("bo'sh/None token rad etiladi", app._clean_token("") == "" and app._clean_token(None) == "")


def test_clean_time_control() -> None:
    print("--- Vaqt rejimi tekshiruvi ---")
    check("6 ta vaqt rejimi qabul qilinadi",
          all(app._clean_time_control(x) == x for x in app.VALID_TIME_CONTROLS)
          and len(app.VALID_TIME_CONTROLS) == 6)
    check("notanish/bo'sh vaqt = cheksiz ('')",
          app._clean_time_control("hack") == "" and app._clean_time_control("rapid_10 ")
          == "rapid_10" and app._clean_time_control(None) == "" and app._clean_time_control("") == "")


def test_quick_queue() -> None:
    print("--- Tezkor o'yin navbati ---")
    q = app.QuickQueue()
    w60 = mk(FakeWS(), "A60", 60);
    w300 = mk(FakeWS(), "A300", 300)
    q.waiting = [w60, w300]
    new250 = mk(FakeWS(), "A250", 250)
    check("eng yaqin Bounty tanlanadi (250 -> 300, 60 emas)", q.best_match(new250, 0.0) is w300)
    new100 = mk(FakeWS(), "A100", 100)
    check("100 -> 60 (farq 40), 300 emas", q.best_match(new100, 0.0) is w60)
    new500 = mk(FakeWS(), "A500", 500)
    check("diapazondan tashqarida (500, farq 200 > 100) -> raqib yo'q", q.best_match(new500, 0.0) is None)
    check("bir xil akkaunt o'zi bilan moslashmaydi", q.best_match(mk(FakeWS(), "A60", 60), 0.0) is None)
    check("turli rejim moslashmaydi (full vs classic)",
          q.best_match(mk(FakeWS(), "AX", 300, mode="classic"), 0.0) is None)
    # Vaqt rejimi ham mos bo'lishi shart (bo'sh = cheksiz)
    check("vaqt rejimi mos emas (cheksiz vs rapid_10_5) -> raqib yo'q",
          q.best_match(mk(FakeWS(), "AT1", 300, time_control="rapid_10_5"), 0.0) is None)
    q3 = app.QuickQueue()
    w_blitz = mk(FakeWS(), "AB1", 100, time_control="blitz_3_2")
    w_inf = mk(FakeWS(), "AI1", 100)
    q3.waiting = [w_blitz, w_inf]
    check("vaqt rejimi bir xil bo'lsa moslashadi (blitz_3_2)",
          q3.best_match(mk(FakeWS(), "AB2", 100, time_control="blitz_3_2"), 0.0) is w_blitz)
    check("cheksiz vaqt faqat cheksiz bilan moslashadi",
          q3.best_match(mk(FakeWS(), "AI2", 100), 0.0) is w_inf)
    # Diapazon vaqt bilan kengayadi: 60 sekund kutgan 60-Bounty o'yinchi 200 farqni ham qamraydi
    check("band(0 s) = 100", q.band_for(w60, 0.0) == 100.0)
    check("band(5 s) = 150", q.band_for(w60, 5.0) == 150.0)
    check("band(10 s) = 200", q.band_for(w60, 10.0) == 200.0)
    check("band maksimal chegaradan oshmaydi", q.band_for(w60, 10 ** 9) == float(app.QUICK_BAND_MAX))
    q2 = app.QuickQueue()
    q2.waiting = [mk(FakeWS(), "B60", 60)]
    new400 = mk(FakeWS(), "A400", 400)   # 60 bilan farq 340
    check("340 farq 0 s da mos emas", q2.best_match(new400, 0.0) is None)
    check("kutish bilan (30 s, band 400) 340 farqli raqib topiladi", q2.best_match(new400, 30.0) is q2.waiting[0])
    check("diapazon ichida eng yaqini: 450 -> 300 (150 farq, 5 s da band 150), 60 emas",
          q.best_match(mk(FakeWS(), "A450", 450), 5.0) is w300)
    # Navbatdan chiqarish
    ws_a = w60["sess"].ws
    q.remove_ws(ws_a)
    check("remove_ws ulanishni navbatdan chiqaradi", all(e is not w60 for e in q.waiting) and len(q.waiting) == 1)
    q.remove_account("A300")
    check("remove_account akkauntni navbatdan chiqaradi", len(q.waiting) == 0)
    # Bir o'yinchi ikki marta navbatda turmaydi: remove_account + remove_ws dan keyin yagona yozuv
    w = mk(FakeWS(), "DUP", 100)
    q.waiting = [w]
    q.remove_account("DUP")
    q.waiting.append(w)
    check("qayta navbatga turish eski yozuvni almashtiradi (bitta yozuv)", len(q.waiting) == 1)


def test_proxy_ip_and_prune() -> None:
    print("--- Proksi orqasidagi IP va navbatni tozalash (o'lik sessiyalar) ---")
    from starlette.websockets import WebSocketState

    class Req:
        def __init__(self, headers=None, host="10.0.0.1"):
            self.headers = headers if headers is not None else {}
            self.client = type("C", (), {"host": host})()

    check("X-Forwarded-For: OXIRGI qiymat (proksi qo'shgani) olinadi, birinchisiga ishonilmaydi",
          app._client_ip(Req({"x-forwarded-for": "1.2.3.4, 203.0.113.7"})) == "203.0.113.7")
    check("X-Forwarded-For bo'sh bo'lsa X-Real-IP ishlatiladi",
          app._client_ip(Req({"x-real-ip": "198.51.100.9", "x-forwarded-for": " , "})) == "198.51.100.9")
    check("sarlavhalar bo'lmasa client.host qoladi", app._client_ip(Req(None, "10.0.0.1")) == "10.0.0.1")
    check("headers=None bo'lsa ham xato bermaydi",
          app._client_ip(type("W", (), {"headers": None,
                                        "client": type("C", (), {"host": "10.0.0.2"})()})()) == "10.0.0.2")

    class LiveWS:
        client_state = WebSocketState.CONNECTED
        application_state = WebSocketState.CONNECTED

    class DeadWS:
        client_state = WebSocketState.CONNECTED
        application_state = WebSocketState.DISCONNECTED

    q = app.QuickQueue()
    live, dead, plain = mk(LiveWS(), "LIVE", 100), mk(DeadWS(), "DEAD", 100), mk(FakeWS(), "PLAIN", 100)
    q.waiting = [live, dead, plain]
    q.prune()
    check("prune o'lik (uzilgan) sessiyani navbatdan chiqaradi",
          dead not in q.waiting and [e["account_id"] for e in q.waiting] == ["LIVE", "PLAIN"])
    q.waiting = [dead]
    q.prune()
    check("prune dan keyin o'lik sessiya bilan juftlashmaydi", q.best_match(mk(LiveWS(), "NEW", 100), 0.0) is None)


def test_leaderboard_rules() -> None:
    print("--- Leaderboard qoidalari (davrlar, tartib, token yo'q) ---")
    check("davrlar: daily/weekly/monthly/yearly -> day/week/month/year",
          app.LEADERBOARD_PERIODS == {"daily": "day", "weekly": "week", "monthly": "month", "yearly": "year"})
    check("davr chegarasi Toshkent vaqti (Asia/Tashkent)", app.LEADERBOARD_TZ == "Asia/Tashkent")
    check("jadvalda eng ko'p 20 o'yinchi, limitlar musbat",
          app.LEADERBOARD_TOP == 20 and app.LEADERBOARD_LIMIT > 0)
    rows = [
        {"account_id": "AC-2", "name": "Alpha", "bounty": 500, "peak_bounty": 500, "gain": 50, "games": 2,
         "wins": 1, "losses": 1, "draws": 0, "token": "secret2"},
        {"account_id": "AC-4", "name": "Aardvark", "bounty": 480, "peak_bounty": 480, "gain": 50, "games": 3,
         "wins": 9, "losses": 0, "draws": 0, "token": "secret4"},
        {"account_id": "AC-1", "name": "Beta", "bounty": 500, "peak_bounty": 600, "gain": 50, "games": 4,
         "wins": 2, "losses": 1, "draws": 0, "token": "secret1"},
        {"account_id": "AC-3", "name": "Gamma", "bounty": 900, "peak_bounty": 900, "gain": 25, "games": 1,
         "wins": 5, "losses": 0, "draws": 0, "token": "secret3"},
    ]
    ordered = sorted(rows, key=app._leaderboard_rank_key)
    check("tartib: gain desc, keyin joriy bounty, keyin davr g'alabalari, keyin ism",
          [r["account_id"] for r in ordered] == ["AC-1", "AC-2", "AC-4", "AC-3"],
          str([r["account_id"] for r in ordered]))
    e = app._leaderboard_entry(rows[0], 1, "AC-2")
    check("yozuv maydonlari: rank, account_id, name, bounty, peak_bounty, title, gain, games, wins, losses, draws, is_me",
          set(e.keys()) == {"rank", "account_id", "name", "bounty", "peak_bounty", "title", "gain", "games",
                            "wins", "losses", "draws", "is_me"})
    check("yozuvda token yo'q (token maydoni chiqarib tashlanadi)",
          "token" not in e and "secret2" not in json.dumps(e))
    check("is_me faqat so'rovchi akkaunt uchun",
          e["is_me"] is True and app._leaderboard_entry(rows[0], 1, "AC-1")["is_me"] is False
          and app._leaderboard_entry(rows[0], 1, "")["is_me"] is False)
    check("unvon peak_bounty bo'yicha (600 -> '', 5100 -> pk)",
          e["title"] == "" and app._leaderboard_entry({**rows[0], "peak_bounty": 5100}, 1, "")["title"] == "pk")
    check("gain manfiy bo'lishi mumkin (mag'lubiyatlar) va eng pastda turadi",
          app._leaderboard_rank_key({"account_id": "X", "name": "X", "bounty": 5000, "gain": -15, "wins": 0})
          > app._leaderboard_rank_key({"account_id": "Y", "name": "Y", "bounty": 100, "gain": 0, "wins": 0}))


def main() -> None:
    print("=== SERVER: BOUNTY QOIDALARI + QUICK QUEUE UNIT TESTI ===")
    test_bounty_rules()
    test_titles()
    test_agree_pairs()
    test_clean_token()
    test_clean_time_control()
    test_quick_queue()
    test_proxy_ip_and_prune()
    test_leaderboard_rules()
    print(f"=== NATIJA: {passed} o'tdi, {failed} xato ===")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
