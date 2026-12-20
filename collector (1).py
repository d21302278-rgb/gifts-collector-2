"""
Коллектор внутреннего маркета Telegram-подарков (юзербот, Kurigram).
События: только listing (с пометкой crafted=True, если подарок скрафчен).
Burned убран.

pip install kurigram tgcrypto
Переменные окружения: API_ID, API_HASH, FEED_KEY, (опц.) PORT, HOST
"""
import asyncio, json, os, threading, time
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import urlparse, parse_qs

from pyrogram import Client
from pyrogram.errors import FloodWait
from pyrogram.raw import functions

API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
SECRET = os.environ.get("FEED_KEY", "change_me")
HOST = os.environ.get("HOST", "127.0.0.1")   # за Caddy слушаем только localhost
PORT = int(os.environ.get("PORT", "8080"))
POLL_SEC = 30
PER_GIFT_PAUSE = 0.4

events = []
# seq на основе времени: после рестарта номера не откатываются назад
seq = int(time.time()) * 1000
seen_price = {}          # slug -> последняя виденная цена
ready = False            # первый круг молчим, чтобы не слать всю историю
lock = threading.Lock()


def push(ev):
    global seq
    with lock:
        seq += 1
        ev["seq"] = seq
        events.append(ev)
        del events[:-2000]


def attrs_of(g):
    out = {"model": "", "bg": "", "symbol": ""}
    for a in g.attributes:
        n = type(a).__name__
        if n == "StarGiftAttributeModel":
            out["model"] = a.name
        elif n == "StarGiftAttributeBackdrop":
            out["bg"] = a.name
        elif n == "StarGiftAttributePattern":
            out["symbol"] = a.name
    return out


def price_of(g):
    ra = getattr(g, "resell_amount", None)       # новые слои
    if ra:
        return float(getattr(ra[0], "amount", 0))
    return float(getattr(g, "resell_stars", 0) or 0)  # старые слои


def to_event(g):
    a = attrs_of(g)
    return {
        "type": "listing",
        "crafted": bool(getattr(g, "crafted", False)),
        "collection": g.title,
        "number": g.num,
        "model": a["model"],
        "bg": a["bg"],
        "symbol": a["symbol"],
        "price": price_of(g),
        "link": f"https://t.me/nft/{g.slug}",
    }


async def base_gift_ids(app):
    r = await app.invoke(functions.payments.GetStarGifts(hash=0))
    return [g.id for g in r.gifts
            if getattr(g, "upgrade_stars", None) is not None
            or getattr(g, "availability_issued", 0)]


async def scan_market(app, gift_ids):
    for gid in gift_ids:
        try:
            r = await app.invoke(functions.payments.GetResaleStarGifts(
                gift_id=gid, offset="", limit=20, stars_only=True))
        except FloodWait as e:
            await asyncio.sleep(e.value + 1)
            continue
        except Exception:
            continue
        # без sort_*: сверху те, у кого цена менялась последней -> новые листинги
        for g in r.gifts:
            p = price_of(g)
            if seen_price.get(g.slug) != p:
                seen_price[g.slug] = p
                if ready:
                    push(to_event(g))
        await asyncio.sleep(PER_GIFT_PAUSE)


async def main():
    global ready
    app = Client("gifts_collector", api_id=API_ID, api_hash=API_HASH)
    await app.start()
    ids = await base_gift_ids(app)
    print("базовых подарков:", len(ids), flush=True)
    await scan_market(app, ids)      # первый круг: только запоминаем
    ready = True
    print("старт мониторинга", flush=True)
    while True:
        t = time.time()
        await scan_market(app, ids)
        await asyncio.sleep(max(1, POLL_SEC - (time.time() - t)))


class H(BaseHTTPRequestHandler):
    def do_GET(self):
        u = urlparse(self.path)
        q = parse_qs(u.query)
        if u.path != "/feed" or q.get("key", [""])[0] != SECRET:
            self.send_response(403); self.end_headers(); return
        try:
            since = int(q.get("since", ["0"])[0])
        except ValueError:
            since = 0
        with lock:
            batch = [e for e in events if e["seq"] > since][:200]
            data = {"head": seq, "events": batch}   # head = текущий конец ленты
        body = json.dumps(data).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass


if __name__ == "__main__":
    threading.Thread(target=lambda: HTTPServer((HOST, PORT), H).serve_forever(),
                     daemon=True).start()
    asyncio.run(main())
