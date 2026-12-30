# Anime Chess Online — server

Onlayn multiplayer uchun server: xona kodi bilan o'yin (WebSocket relay) + PostgreSQL'da
yurishlar tarixi. O'yin qoidalari (qobiliyatlar, navbat, mat) mijozda hisoblanadi; server
yurishlarni saqlaydi va raqibga uzatadi.

## Talablar

- Python 3.12 (`.venv` allaqachon `server/` ichida tayyor: fastapi, uvicorn, psycopg, websockets)
- PostgreSQL 16 (xizmat `postgresql-x64-16`, `127.0.0.1:5432`)

## 1. Parol va baza (allaqachon sozlangan)

O'yin PostgreSQL'ga alohida `ach_online` roli (superuser emas, faqat `anime_chess_online` bazasi egasi)
orqali ulanadi. Parol `pgpass.conf` faylida saqlanadi — u yerda:

```
127.0.0.1:5432:anime_chess_online:ach_online:PAROL
```

Fayl joyi: `C:\Users\PC\AppData\Roaming\postgresql\pgpass.conf`. `postgres` superuser paroli
o'zgartirilmagan (boshqa dasturlar, masalan pgAdmin, avvalgidek ishlaydi). Parolni chatga yozmang.

Yangi mashinada qo'lda sozlash kerak bo'lsa: `postgres` foydalanuvchisi bilan `CREATE ROLE ach_online LOGIN
PASSWORD '...'` va `CREATE DATABASE anime_chess_online OWNER ach_online`. Jadvallar (`rooms`, `moves`)
server birinchi marta ishga tushganda o'zi yaratiladi.

Ulanish satri standart bo'yicha: `postgresql://ach_online@127.0.0.1:5432/anime_chess_online`
(o'zgartirish uchun `DATABASE_URL` muhit o'zgaruvchisi).

## 3. Serverni ishga tushirish

```powershell
cd D:\Projects\chess-uyin\server
.\.venv\Scripts\python.exe -m uvicorn app:app --host 127.0.0.1 --port 8765
```

- Health: `http://127.0.0.1:8765/` -> `{"ok": true, ...}`
- Xona haqida ochiq ma'lumot: `GET http://127.0.0.1:8765/rooms/{KOD}`
- WebSocket: `ws://127.0.0.1:8765/ws`

Bitta kompyuterda sinash uchun o'yinni ikki marta ochish shart emas — bitta o'yinda
xona yaratib, ikkinchi o'yinchini boshqa kompyuter/telefon yoki ikkinchi nusxa orqali ulash mumkin.

## 4. Serverni tekshirish

Server ishlab turganda:

```powershell
cd D:\Projects\chess-uyin\server
.\.venv\Scripts\python.exe test_ws.py
```

Test: xona yaratish (rejim + rang, jumladan random), qo'shilish, uchinchi o'yinchi (room_full), relay (move/state), history,
resume (tokA/tokB), noto'g'ri token, leave — hammasi baza bilan. So'ng xavfsizlik tekshiruvlari:
katta xabar (`too_large`), yaroqsiz yurish/holat (`bad_move`/`bad_state`/`bad_relay`), xona
almashtirish, portlash (`rate_limited`), join brute-force va create flood. Oxirida test IP
chegarasi oynasi (30 s) tiklanishini kutadi — shundan keyin o'yin yana bemalol ulanadi.
Render'ga qarshi: `.venv\Scripts\python.exe test_ws.py wss://anime-chess-online.onrender.com/ws`.

## Xavfsizlik (himoya qatlamlari)

Hozirgi holat: transport `wss://` (Render TLS), baza paroli faqat Render'ning `DATABASE_URL`
muhit o'zgaruvchisida (repo'da yo'q), xona 6 belgili kod (32^6 ≈ 1 mlrd) + 16 belgili token bilan
himoyalangan. Qo'shimcha himoya `app.py` ichida:

| Himoya | Qiymat | Natija |
|---|---|---|
| Bitta ulanishdagi tezlik (token-bucket) | 30 zaxira, 10 xabar/s | `rate_limited`; 8 marta takrorlansa ulanish yopiladi |
| Xabar hajmi | 16 KB | `too_large`, ulanish yopiladi (1009) |
| Relay hajmi | 12 KB | `too_large`, xabar tashlab yuboriladi |
| Yurish tekshiruvi | `ply` 0..9999 (int, bool emas), `from`/`to` 0..63, `cap_sq`, `chain_to` -1..63 | `bad_move`; baza va raqibga yetmaydi |
| Yakun tekshiruvi | `status=="finished"`, `result` 1/-1/0, `state.fen` <= 500 belgi | `bad_state` |
| Faqat `move`/`state` relayi | boshqa tur | `bad_relay` |
| IP bo'yicha ulanishlar | 24 ta bir vaqtda | yangisiga `rate_limited` + yopiladi (1008) |
| IP bo'yicha oyna (30 s) | create 6, join/resume 20, `GET /rooms/{code}` 60 | `rate_limited` |
| Xona almashtirish | bitta soket yangi xonaga o'tsa eskisidan chiqariladi | eski raqib `peer offline` oladi |
| Davriy tozalash (har 30 daq.) | 24 soatdan eski ochiq xonalar yopiladi, 7 kundan eskilari o'chiriladi | baza shishmaydi |

Oddiy o'yinchi bu chegaralarga yetib bormaydi (bir o'yinda ~10-30 xabar, soniyada 1 tadan kam).
Barcha xatolar mijozi uchun umumiy kod bilan qaytadi; ichki xato tafsiloti faqat server logida.

Qo'shimcha tavsiyalar (Render dashboard'ida): API kalit yaratilgan bo'lsa uni o'chirish (revoke),
PostgreSQL'ga tashqi IP kirishini cheklash (Internal only), xona kodini faqat do'stga yuborish.

## Muhit o'zgaruvchilari

| Nomi | Ma'nosi |
|---|---|
| `DATABASE_URL` | PostgreSQL ulanish satri. Standart: `postgresql://ach_online@127.0.0.1:5432/anime_chess_online` (parol `pgpass.conf` dan). Hostingda: `postgresql://USER:PAROL@HOST:5432/DBNAME` |
| `PORT` | Hosting platformalari beradigan port (Render/Railway: `uvicorn app:app --host 0.0.0.0 --port $PORT`) |

## Protokol (qisqacha, `/ws`, JSON matn)

| C -> S | Javob |
|---|---|
| `{"type":"create","name","token","mode":"full","color":"white","time_control":""}` | `room` (code, seat 0, token, mode, color, time_control, quick=false), raqibga `peer online` |
| `{"type":"join","code","name","token"}` | `room` (seat 1, mode, color, opponent, moves), raqibga `peer online` |
| `{"type":"resume","code","token"}` | `room` (mode, color, moves bilan), raqibga `peer online` |

Rejim va rang: `mode` — `"full"` (Anime Chess: qobiliyatlar bilan) yoki `"classic"` (Classic Chess,
oddiy shaxmat); ikkalasi ham `room` xabarida qaytadi, mehmon ham xuddi shu rejimni oladi.
`create` dagi `color` — xona egasining rangi: `"white"` | `"black"` | `"random"` (random ni server
tanlaydi); `room` xabaridagi `color` esa SHU o'yinchining rangi (`"white"` | `"black"`). Eski mijoz
`color` yubormasa — host oq, mehmon qora. `host_color` ustuni `rooms` jadvalida saqlanadi
(mavjud bazalarga `ALTER TABLE ... IF NOT EXISTS` bilan qo'shiladi).

Vaqt rejimi: `time_control` — `""` (cheksiz) | `"rapid_10"` | `"rapid_10_5"` | `"blitz_3"` |
`"blitz_3_2"` | `"bullet_1"` | `"bullet_1_2"` (noma'lum qiymat `""` ga aylanadi). U `room`
xabarida qaytadi; onlayn o'yinda soatlar shu rejimdan hisoblanadi, yurish relayi
`clk` (yurgan tomonning qolgan vaqti, ms) maydonini olib yuradi.
`quick` — `true` faqat Quick Match orqali topilgan xonada. **Bounty/statistika faqat `quick=true`
o'yinlarda o'zgaradi:** xona kodi orqali o'yinda `result_confirmed` `rated:false`, `delta:0`,
`before == after` bilan qaytadi (Bounty o'zgarmaydi). Quick Match navbati `mode` va `time_control`
ikkalasi bir xil bo'lgan raqibni tanlaydi.
| `{"type":"relay","data":{...}}` | raqibga `{"type":"relay","data":{...}}`; `data.type=="move"` -> `moves` jadvaliga, `data.type=="state"` -> `rooms.state/status/result` |
| `{"type":"history"}` | `{"type":"history","moves":[...]}` |
| `{"type":"ping"}` | `{"type":"pong"}` |
| `{"type":"leave"}` | `{"type":"left"}`, raqibga `peer offline` |

Xatolar: `{"type":"error","code": ...}` — `room_not_found`, `room_full`, `room_closed`, `bad_token`,
`bad_code`, `not_in_room`, `bad_json`, `unknown_type`, `server_error`, `rate_limited`, `too_large`,
`bad_move`, `bad_state`, `bad_relay`.

`move` xabari: `{"type":"move","ply":0,"move":{from,to,piece,cap_sq,captured,promo,castle,ep,double,ability?,data?},
"chain_to":-1,"ability":{...},"runtime":{...}}` — `ability`/`runtime` yuboruvchining qobiliyat holati
(energiya, sovutish, uyqu, chaqirilgan fiqra), qabul qiluvchi aynan shu holatga o'tadi.

## Mijoz sozlamasi

O'yin server manzilini shu tartibda oladi: `ACH_ONLINE_URL` muhit o'zgaruvchisi -> `user://online.cfg`
(`[server] url="wss://..."`) -> standart `wss://anime-chess-online.onrender.com/ws` (Render).
Lokal server bilan sinash uchun lobbidagi maydonga `ws://127.0.0.1:8765/ws` yozing.

Onlayn lobbida (PLAY -> ONLINE) yuqorida **Server manzili** maydoni bor: u yerda manzilni o'zgartirib
"Xona yaratish" yoki "Xonaga qo'shilish" bosilsa, u normallashtiriladi (`https://` -> `wss://`,
yo'l bo'lmasa `/ws` qo'shiladi) va `user://online.cfg` ga saqlanadi. Do'stingizga o'yin bilan birga
shu manzilni ham yuboring (masalan `wss://anime-chess-online.onrender.com/ws`) — u maydonga qo'yib
qo'shilsa bo'ldi. Maydon bo'sh qoldirilsa standart manzil ishlatiladi.

## Hostingga chiqarish

**Hozirgi holat (allaqachon ishga tushirilgan):** server Render.com'da (Frankfurt, bepul tarif)
ishlayapti:

- WebSocket manzili (o'yinda standart): `wss://anime-chess-online.onrender.com/ws`
- Health: `https://anime-chess-online.onrender.com/`
- Baza: Render PostgreSQL 16 (Frankfurt, `anime-chess-online-db`), `DATABASE_URL` servisning
  muhit o'zgaruvchisida (Render ichki ulanish satri; repo'da parol yo'q).
- Repo: `https://github.com/sarkaruvocjsamirdamiradushi-cmyk/anime-chess-online` (Render shu repo'dan
  Docker orqali quriladi, `main` ga push bo'lsa avtomatik qayta deploy bo'ladi).
- Tekshirish: `.venv\Scripts\python.exe test_ws.py wss://anime-chess-online.onrender.com/ws`.

Render o'ziga xosliklari: bepul servis 15 daqiqa harakatsizlikdan keyin uxlaydi (keyingi birinchi
ulanish 30-60 soniya kutadi; o'yin mijozi buni kutadi), bepul baza muddati ~30 kun (Render ogohlantiradi
va uzaytirish/yangilash mumkin). Render proksisi mijoz uzilganini serverga ~10 soniyada yetkazadi —
shuning uchun raqib to'satdan chiqib ketsa "uzildi" holati ~10 soniyada ko'rinadi (test shunga mos).

Serverda `Dockerfile`, `render.yaml` (Render Blueprint), `Procfile` va `PORT` qo'llab-quvvatlash bor.
Bitta jarayon (worker) yetarli: ulanishlar xotirada (`Hub`) saqlanadi, shuning uchun bir nechta worker
ishlatilsa relay ishlamaydi.

### A. Render.com (doimiy, bepul tarif)

1. `server/` papkasini alohida GitHub repo qilib yuklang (faqat `app.py`, `requirements.txt`, `Dockerfile`,
   `render.yaml`, `.dockerignore` kerak; `.venv` va loglar `.dockerignore` bilan chiqariladi).
2. Render'da GitHub hisobingiz bilan kiring -> **New > Blueprint** -> shu repo'ni tanlang. Render
   `render.yaml` bo'yicha web-servis va PostgreSQL bazasini yaratadi, `DATABASE_URL` ni o'zi beradi.
3. Servis manzili: `https://<nom>.onrender.com`; o'yin uchun WebSocket manzili:
   `wss://<nom>.onrender.com/ws`. Health: `https://<nom>.onrender.com/`.
4. Tekshirish: `.venv\Scripts\python.exe test_ws.py wss://<nom>.onrender.com/ws` (lokal kompyuterdan).
5. Erkin tarif ogohlantirishlari: 15 daqiqa harakatsizlikdan keyin servis uxlaydi (birinchi ulanish
   30–60 soniya kutadi), bepul PostgreSQL ~30 kundan keyin muddati tugaydi.

### B. Railway / Fly.io

- Dockerfile bo'lgan repo'ni ulang; `PORT` avtomatik beriladi. `DATABASE_URL` uchun platformadagi
  PostgreSQL plaginini qo'shing (Render'dagi kabi ulanish satri beriladi).

### C. Vaqtinchalik tunnel (o'sha kuni o'ynash uchun, hisob talab qilmaydi)

Kompyuterda server ishlab turishi va kompyuter o'chmasligi kerak; manzil har ishga tushirishda o'zgaradi.

- `cloudflared tunnel --url http://127.0.0.1:8765` -> chiqqan `https://<random>.trycloudflare.com`
  manzilini o'yinda `wss://<random>.trycloudflare.com/ws` ko'rinishida kiriting.
- SSH orqali (Windows'da `ssh.exe` o'rnatilgan): `ssh -R 80:127.0.0.1:8765 nokey@localhost.run`
  yoki `ssh -R 80:127.0.0.1:8765 serveo.net` -> chiqqan `https://...` manzilni xuddi shunday
  `wss://.../ws` ga aylantiring.

### Docker bilan lokal sinash

```powershell
cd D:\Projects\chess-uyin\server
docker build -t anime-chess-online .
docker run --rm -p 8765:8765 -e DATABASE_URL="postgresql://ach_online:PAROL@host.docker.internal:5432/anime_chess_online" anime-chess-online
```
