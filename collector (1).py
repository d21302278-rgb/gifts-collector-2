import asyncio, builtins, json, os, threading, time
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import urlparse, parse_qs
from pyrogram import Client
from pyrogram.errors import FloodWait
from pyrogram.raw import functions

API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
SECRET = os.environ.get("FEED_KEY", "change_me")
HOST = os.environ.get("HOST", "0.0.0.0")
PORT = int(os.environ.get("PORT", "8080"))
POLL_SEC = 30
PER_GIFT_PAUSE = 0.4

events = []
seq = int(time.time()) * 1000
seen_price = {}
ready = False
logged_in = False
CURRENT_SESSION = None
lock = threading.Lock()

input_queue = []
input_cond = threading.Condition()

def fake_input(prompt=""):
    print("WAIT_INPUT:", prompt, flush=True)
    with input_cond:
        while not input_queue:
            input_cond.wait()
        return input_queue.pop(0)

def push(ev):
    global seq
    with lock:
        seq += 1
        ev["seq"] = seq
        events.append(ev)
        del events[:-2000]

def attrs_of(g):
    out = {"model": "", "bg": "", "symbol": ""}
    for a in (g.attributes or []):
        n = type(a).__name__
        if n == "StarGiftAttributeModel":
            out["model"] = a.name
        elif n == "StarGiftAttributeBackdrop":
            out["bg"] = a.name
        elif n == "StarGiftAttributePattern":
            out["symbol"] = a.name
    return out

def price_of(g):
    ra = getattr(g, "resell_amount", None)
    if ra:
        return float(getattr(ra[0], "amount", 0))
    return float(getattr(g, "resell_stars", 0) or 0)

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
        for g in r.gifts:
            p = price_of(g)
            if seen_price.get(g.slug) != p:
                seen_price[g.slug] = p
                if ready:
                    push(to_event(g))
        await asyncio.sleep(PER_GIFT_PAUSE)

async def main():
    global ready, logged_in, CURRENT_SESSION
    session_string = os.environ.get("SESSION_STRING")
    if session_string:
        app = Client("gifts_collector", api_id=API_ID, api_hash=API_HASH, session_string=session_string)
    else:
        app = Client("gifts_collector", api_id=API_ID, api_hash=API_HASH, in_memory=True)
        builtins.input = fake_input

    await app.start()
    logged_in = True

    if not session_string:
        CURRENT_SESSION = await app.export_session_string()
        print("SESSION_STRING_READY", flush=True)

    ids = await base_gift_ids(app)
    print("базовых подарков:", len(ids), flush=True)
    await scan_market(app, ids)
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
        if q.get("key", [""])[0] != SECRET:
            self.send_response(403); self.end_headers(); return

        res = {"ok": True}
        if u.path == "/feed":
            try:
                since = int(q.get("since", ["0"])[0])
            except ValueError:
                since = 0
            with lock:
                batch = [e for e in events if e["seq"] > since][:200]
                res = {"head": seq, "events": batch, "ready": ready, "logged_in": logged_in}
        elif u.path == "/set_input":
            val = q.get("val", [""])[0]
            with input_cond:
                input_queue.append(val)
                input_cond.notify()
            res = {"ok": True, "queued": val[:3] + "..."}
        elif u.path == "/session":
            res = {"session": CURRENT_SESSION}
        elif u.path == "/status":
            res = {"logged_in": logged_in, "ready": ready, "queue": len(input_queue), "events": len(events)}
        else:
            self.send_response(404); self.end_headers(); return

        body = json.dumps(res).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass

if __name__ == "__main__":
    threading.Thread(target=lambda: HTTPServer((HOST, PORT), H).serve_forever(), daemon=True).start()
    asyncio.run(main())
