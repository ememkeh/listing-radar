"""
listing-radar — early alerts for Upbit / Bithumb KRW listings, sent to Telegram.

Sources watched (all public, no exchange keys needed):
  1. Upbit notice board API         -> the official listing announcement
  2. Bithumb notice board (feed)    -> the official listing announcement
  3. Upbit market list API          -> a new trading pair appearing
  4. Bithumb market list API        -> a new trading pair appearing

For every listing it checks whether you can buy the token on Bitget / Bybit / MEXC,
shows Bitget order-book depth, then logs the price at +5 / +15 / +60 min so you can
measure how often the pump actually pays (/stats).

Alert only. It never trades.
"""

import asyncio
import html
import json
import logging
import os
import random
import re
import sqlite3
import time
from datetime import datetime, timedelta, timezone

import aiohttp

# ---------------------------------------------------------------- config
TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
DATA_DIR = os.environ.get("DATA_DIR", os.path.join(os.path.dirname(os.path.abspath(__file__)), "data"))
POLL_UPBIT_NOTICE = float(os.environ.get("POLL_UPBIT_NOTICE", "1.5"))
POLL_BITHUMB_NOTICE = float(os.environ.get("POLL_BITHUMB_NOTICE", "3"))
POLL_MARKETS = float(os.environ.get("POLL_MARKETS", "3"))
TRACK_MINUTES = int(os.environ.get("TRACK_MINUTES", "60"))

KST = timezone(timedelta(hours=9))
LAGOS = timezone(timedelta(hours=1))

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

UPBIT_NOTICE_URL = "https://api-manager.upbit.com/api/v1/announcements?os=web&page=1&per_page=20&category=trade"
UPBIT_NOTICE_LINK = "https://upbit.com/service_center/notice?id={id}"
# Bithumb's official public notices API (api.bithumb.com/v1/notices redirects here)
BITHUMB_NOTICE_URL = "https://feed-api.bithumb.com/v1/notices"
APP_DIR = os.path.dirname(os.path.abspath(__file__))
UPDATE_EVERY = int(os.environ.get("UPDATE_EVERY", "300"))
UPBIT_MARKETS_URL = "https://api.upbit.com/v1/market/all"
BITHUMB_MARKETS_URL = "https://api.bithumb.com/v1/market/all"

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("radar")

os.makedirs(DATA_DIR, exist_ok=True)
DB = sqlite3.connect(os.path.join(DATA_DIR, "radar.db"))
DB.executescript(
    """
    CREATE TABLE IF NOT EXISTS seen (key TEXT PRIMARY KEY, ts INTEGER);
    CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT);
    CREATE TABLE IF NOT EXISTS signals (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ts INTEGER, exchange TEXT, source TEXT, symbol TEXT, krw INTEGER,
        title TEXT, url TEXT, venue TEXT,
        p0 REAL, p5 REAL, p15 REAL, p60 REAL, high REAL, depth2 REAL
    );
    """
)
DB.commit()
for _col in ("chg5 REAL", "chg15 REAL", "chg60 REAL", "high15 REAL", "pre30 REAL", "status TEXT"):
    try:
        DB.execute(f"ALTER TABLE signals ADD COLUMN {_col}")
    except sqlite3.OperationalError:
        pass  # already there
for _n in (5, 15, 60):  # backfill % for alerts logged before this version
    DB.execute(f"UPDATE signals SET chg{_n} = (p{_n} - p0) / p0 * 100 WHERE chg{_n} IS NULL AND p{_n} IS NOT NULL AND p0 > 0")
DB.execute("UPDATE signals SET status='done' WHERE status IS NULL AND p60 IS NOT NULL")
DB.commit()
PREPUMP_FLAG = float(os.environ.get("PREPUMP_FLAG", "5"))  # % rise in 30 min before alert = "already pumped"


def kv_get(k, default=None):
    row = DB.execute("SELECT v FROM kv WHERE k=?", (k,)).fetchone()
    return row[0] if row else default


def kv_set(k, v):
    DB.execute("INSERT OR REPLACE INTO kv (k, v) VALUES (?, ?)", (k, str(v)))
    DB.commit()


def is_seen(key):
    return DB.execute("SELECT 1 FROM seen WHERE key=?", (key,)).fetchone() is not None


def mark_seen(key):
    DB.execute("INSERT OR IGNORE INTO seen (key, ts) VALUES (?, ?)", (key, int(time.time())))
    DB.commit()


def source_seeded(name):
    return kv_get("seeded:" + name) == "1"


def set_seeded(name):
    kv_set("seeded:" + name, "1")


# ---------------------------------------------------------------- helpers
def now_str():
    n = datetime.now(timezone.utc)
    return f"{n.astimezone(LAGOS):%H:%M:%S} your time ({n.astimezone(KST):%H:%M:%S} KST)"


def pct(a, b):
    if not a or not b:
        return None
    return (b - a) / a * 100


def fmt_pct(x):
    return "n/a" if x is None else f"{x:+.1f}%"


def fmt_price(p):
    if p is None:
        return "n/a"
    if p >= 1:
        return f"${p:,.4f}"
    return f"${p:.6g}"


SYMBOL_RE = re.compile(r"\(([A-Z0-9]{2,15})\)")


def symbols_in(title):
    out = []
    for s in SYMBOL_RE.findall(title):
        if s not in ("KRW", "BTC", "USDT") and s not in out:
            out.append(s)
    return out


def norm_name(n):
    return re.sub(r"[^0-9a-z가-힣]", "", str(n or "").lower())


def LISTED_GONE(exchange, days=3):
    cut = time.time() - days * 86400
    rows = DB.execute("SELECT k, v FROM kv WHERE k LIKE ?", (f"gone:{exchange}:%",)).fetchall()
    return [k.split(":", 2)[2] for k, v in rows if int(v) >= cut]


def is_listing_title(title):
    t = title.replace(" ", "")
    bad = ("종료", "이벤트", "기념", "유의", "에어드랍", "연기", "중단", "점검",
           "변경", "스왑", "리브랜딩", "마이그레이션", "전환", "교체")  # renames / token swaps aren't new listings
    if any(b in t for b in bad):
        return False
    good = ("신규거래지원", "마켓추가", "디지털자산추가", "원화마켓추가", "거래지원안내")
    return any(g in t for g in good)


def is_krw_title(title):
    return "KRW" in title.upper() or "원화" in title


class Source:
    """Tracks health of one watcher so we can warn when it breaks."""

    def __init__(self, name):
        self.name = name
        self.last_ok = None
        self.errors = 0
        self.warned = False
        self.last_error = ""
        self.blocked = False  # site refuses us (403); don't spam warnings

    def ok(self):
        self.last_ok = time.time()
        if self.warned or self.blocked:
            self.warned = False
            self.blocked = False
            asyncio.create_task(send(f"✅ {self.name} watcher is working again."))
        self.errors = 0

    def fail(self, err):
        self.errors += 1
        self.last_error = str(err)[:200]
        if "HTTP 403" in self.last_error:
            self.blocked = True
            return
        if self.errors in (1, 5) or self.errors % 50 == 0:
            log.warning("%s error #%d: %s", self.name, self.errors, self.last_error)
        if self.errors >= 30 and not self.warned:
            self.warned = True
            asyncio.create_task(
                send(f"⚠️ {self.name} watcher keeps failing ({self.errors}x).\nLast error: {self.last_error}")
            )


SOURCES = {
    n: Source(n)
    for n in ("Upbit notices", "Bithumb notices", "Upbit markets", "Bithumb markets", "Bithumb wallets", "Listing feed (cryptolisting)", "Telegram channels")
}

# symbols currently tradable per exchange (filled by the market watchers)
LISTED = {"Upbit": set(), "Bithumb": set()}
LISTED_NAMES = {"Upbit": set(), "Bithumb": set()}  # project names, to catch GAME vs GAME2 style tickers
BITHUMB_ASSETS_URL = "https://api.bithumb.com/public/assetsstatus/multichain/ALL"

SESSION: aiohttp.ClientSession = None
STARTED = time.time()


async def get(url, as_json=True, headers=None, timeout=6):
    h = {"User-Agent": UA, "Accept-Language": "ko-KR,ko;q=0.9,en;q=0.8"}
    if headers:
        h.update(headers)
    async with SESSION.get(url, headers=h, timeout=aiohttp.ClientTimeout(total=timeout)) as r:
        if r.status == 429:
            raise RuntimeError("rate limited (429)")
        if r.status >= 400:
            raise RuntimeError(f"HTTP {r.status}")
        if as_json:
            return await r.json(content_type=None)
        return await r.text()


# ---------------------------------------------------------------- telegram
async def tg(method, **params):
    url = f"https://api.telegram.org/bot{TOKEN}/{method}"
    async with SESSION.post(url, json=params, timeout=aiohttp.ClientTimeout(total=40)) as r:
        return await r.json(content_type=None)


async def send(text, chat_id=None, as_html=False, reply_to=None):
    """Send to Telegram. Returns the message_id of the last chunk sent (or None)."""
    chat_id = chat_id or kv_get("owner_chat_id")
    if not chat_id:
        log.info("no owner yet, message not sent: %s", text[:80])
        return None
    chunks, cur = [], ""
    for line in text.split("\n"):  # Telegram caps messages at 4096 chars
        if len(cur) + len(line) + 1 > 3900 and cur:
            chunks.append(cur)
            cur = ""
        cur += line + "\n"
    chunks.append(cur.rstrip("\n"))
    last_id = None
    for c in chunks:
        try:
            params = {"chat_id": chat_id, "text": c, "disable_web_page_preview": True}
            if as_html:
                params["parse_mode"] = "HTML"
            if reply_to:
                params["reply_to_message_id"] = int(reply_to)
                params["allow_sending_without_reply"] = True
            res = await tg("sendMessage", **params)
            if as_html and not res.get("ok"):  # bad markup? fall back to plain text
                log.warning("telegram html send failed (%s), retrying as plain text", res.get("description"))
                params.pop("parse_mode", None)
                params["text"] = html.unescape(re.sub(r"<[^>]+>", "", c))
                res = await tg("sendMessage", **params)
            last_id = ((res or {}).get("result") or {}).get("message_id") or last_id
        except Exception as e:  # noqa: BLE001
            log.warning("telegram send failed: %s", e)
    return last_id


# ---------------------------------------------------------------- token details (contract / network / markets)
# cryptolisting.ws (Dec 21 2026) sends Upbit token details either inside the announcement
# ("tokens" field) or in a later "listing_details" message. We keep them per exchange+symbol
# so the alert can show them, or a follow-up can be sent if the alert already went out.
DETAILS_MAX_AGE = 6 * 3600   # details older than this belong to some earlier listing
ALERT_MSG_MAX_AGE = 2 * 3600  # only reply to an alert this recent
DETAILS_WAIT = 20             # seconds a follow-up waits for an in-flight alert to go out


def set_details(exchange, sym, tok):
    contracts = []
    for c in tok.get("contracts") or []:
        if isinstance(c, dict) and c.get("address"):
            contracts.append({"chain": str(c.get("chain") or ""), "network": str(c.get("network") or ""),
                              "address": str(c["address"]).strip()})
    d = {"markets": str(tok.get("markets") or ""), "contracts": contracts, "ts": time.time()}
    kv_set(f"details:{exchange}:{sym}", json.dumps(d))
    return d


def get_details(exchange, sym):
    try:
        d = json.loads(kv_get(f"details:{exchange}:{sym}") or "null")
    except ValueError:
        return None
    if not d or time.time() - float(d.get("ts", 0)) > DETAILS_MAX_AGE:
        return None
    return d


def details_lines(d):
    """HTML lines for markets + contracts. Addresses in <code> so a tap copies them."""
    out = []
    if d.get("markets"):
        out.append(f"markets: {html.escape(d['markets'].replace(',', ', '))}")
    if d.get("contracts"):
        for c in d["contracts"]:
            net = c.get("network") or c.get("chain") or "network?"
            out.append(f"📍 {html.escape(net)}: <code>{html.escape(c['address'])}</code>")
    else:
        out.append("📍 contract: none listed (native coin, or not known yet)")
    return out


def _fresh(key, max_age):
    v = kv_get(key)
    try:
        return v and time.time() - float(v.split("|")[0]) <= max_age
    except ValueError:
        return False


async def post_details(exchange, sym):
    """Send contract/network/markets as a reply to the alert, unless the alert already showed them."""
    d = get_details(exchange, sym)
    if not d:
        return
    shown_key, msg_key = f"details_shown:{exchange}:{sym}", f"alertmsg:{exchange}:{sym}"
    deadline = time.time() + DETAILS_WAIT
    while time.time() < deadline:
        if _fresh(shown_key, DETAILS_MAX_AGE):
            return  # the alert already included them
        if _fresh(msg_key, ALERT_MSG_MAX_AGE):
            break   # alert went out without them -> reply to it now
        await asyncio.sleep(0.5)
    if _fresh(shown_key, DETAILS_MAX_AGE):
        return
    kv_set(shown_key, time.time())
    reply_to = None
    if _fresh(msg_key, ALERT_MSG_MAX_AGE):
        reply_to = kv_get(msg_key).split("|")[1]
    lines = [f"📍 ${html.escape(sym)} token details ({html.escape(exchange)})"] + details_lines(d)
    lines.append("always check the contract matches before buying on-chain.")
    await send("\n".join(lines), as_html=True, reply_to=reply_to)


HELP = (
    "listing radar 📡\n\n"
    "/status — are all watchers alive\n"
    "/stats — how past alerts performed (+5m / +15m / +60m)\n"
    "/venues — which exchange price checks work from the server\n"
    "/paper — paper-trading scoreboard (simulated buys on Bitget/MEXC/Gate)\n"
    "/paperset — change paper settings (size, cap, tp, sl, hold)\n"
    "/feedtest — ask the listing feed for a test message (end-to-end check)\n"
    "/feedlog — last listing-feed events (connects, drops, messages received)\n"
    "/results — last 20 alerts with outcomes + summary (+10% hit rate, avg move, pre-pump flags)\n"
    "/test — send a sample alert\n"
    "/update — pull the latest version now (also checks every 5 min)\n"
    "/version — which version is running\n"
    "/help — this message\n\n"
    "alert only. it never trades."
)


async def telegram_loop():
    offset = int(kv_get("tg_offset", "0"))
    while True:
        try:
            res = await tg("getUpdates", offset=offset, timeout=25)
            for upd in res.get("result", []):
                offset = upd["update_id"] + 1
                kv_set("tg_offset", offset)
                msg = upd.get("message") or {}
                chat_id = str((msg.get("chat") or {}).get("id", ""))
                raw = (msg.get("text") or "").strip()
                text = raw.lower()
                if not chat_id or not text:
                    continue
                owner = kv_get("owner_chat_id")
                if text.startswith("/start") and not owner:
                    kv_set("owner_chat_id", chat_id)
                    await send("you're connected ✅ alerts will come here.\n\n" + HELP, chat_id)
                    continue
                if not owner:
                    await send("send /start first to connect this chat.", chat_id)
                    continue
                if chat_id != owner:
                    await send("this is a private bot.", chat_id)
                    continue
                import onchain
                if await onchain.handle_command(text, raw, chat_id, msg.get("message_id")):
                    continue
                if text.startswith("/status"):
                    await send(status_text())
                elif text.startswith("/venues"):
                    await send(await venues_text())
                elif text.startswith("/paper"):
                    import paper
                    await paper.handle_command(text)
                elif text.startswith("/feedtest"):
                    import cl_feed
                    ok = await cl_feed.request_test()
                    await send("asked the feed for a test message — the reply should land here in a second or two."
                               if ok else "feed isn't connected right now — check /status and /feedlog.")
                elif text.startswith("/feedlog"):
                    import cl_feed
                    await send(cl_feed.feedlog_text())
                elif text.lower().lstrip("/").startswith("results"):
                    await send(results_text())
                elif text.startswith("/stats"):
                    await send(stats_text())
                elif text.startswith("/update"):
                    await send("checking GitHub for updates…")
                    await check_update(announce_none=True)
                elif text.startswith("/version"):
                    await send(await version())
                elif text.startswith("/test"):
                    await send(
                        "🧪 TEST ALERT — this is what a real one looks like\n\n"
                        + "🟢 UPBIT LISTING — KRW market\n$NOT\n"
                        + "낫코인(NOT) 신규 거래지원 안내 (KRW, USDT 마켓)\n"
                        + "source: official notice\n"
                        + f"detected {html.escape(now_str())}\n"
                        + "buy on: Bitget ✅ $0.0230 | Bybit ❌ | MEXC ✅\n"
                        + "\n".join(details_lines({"markets": "KRW,USDT", "contracts": [{
                            "network": "The Open Network",
                            "address": "EQAvlWFDxGF2lXm67y4yzC17wYKD9A0guwPkMs1gOsM__NOT"}]})) + "\n"
                        + "bitget ask depth (+2%): ~$8,400\n"
                        + "(tap the address to copy it)",
                        as_html=True,
                    )
                else:
                    import onchain
                    await send(HELP + onchain.HELP)
        except Exception as e:  # noqa: BLE001
            log.warning("telegram poll error: %s", e)
            await asyncio.sleep(5)


def status_text():
    up = int(time.time() - STARTED)
    lines = [f"radar up {up // 3600}h {up % 3600 // 60}m", ""]
    for s in SOURCES.values():
        if s.name == "Telegram channels":
            import tg_listener
            if s.last_ok:
                lines.append(f"✅ Telegram channels: listening to {', '.join('@' + c for c in tg_listener.CHANNELS)}")
            else:
                lines.append(f"➖ Telegram channels: {s.last_error or 'not set up yet'}")
            continue
        if s.name.startswith("Listing feed") and not s.last_ok and "not set up" in s.last_error:
            lines.append(f"➖ {s.name}: {s.last_error}")
            continue
        if s.name.startswith("Listing feed") and s.last_ok and kv_get("cl_key_expires"):
            days = (int(kv_get("cl_key_expires")) - time.time()) / 86400
            ago = int(time.time() - s.last_ok)
            lines.append(f"{'✅' if ago < 60 else '⚠️'} {s.name}: last ok {ago}s ago · key expires in {days:.0f} days")
            continue
        if s.blocked:
            note = " (Upbit pair watcher still covers Upbit)" if s.name.startswith("Upbit") else ""
            lines.append(f"🚫 {s.name}: site blocks servers (403), retrying every 2 min{note}")
        elif s.last_ok:
            ago = int(time.time() - s.last_ok)
            state = "✅" if ago < 60 else "⚠️"
            lines.append(f"{state} {s.name}: last ok {ago}s ago")
        else:
            if not s.last_error and time.time() - STARTED < 300:
                lines.append(f"⏳ {s.name}: first scan running")
            else:
                lines.append(f"❌ {s.name}: not working yet — {s.last_error or 'starting'}")
    try:
        import onchain
        bad = [f"{c} ({v[2]})" for c, v in onchain.CHAIN_HEALTH.items() if v[1] > 0]
        if bad:
            lines.append("   ⚠️ failing chains: " + ", ".join(bad))
    except Exception:  # noqa: BLE001
        pass
    n = DB.execute("SELECT COUNT(*) FROM signals").fetchone()[0]
    lines += ["", f"alerts logged: {n}"]
    return "\n".join(lines)


def stats_text():
    rows = DB.execute(
        "SELECT ts, exchange, symbol, krw, venue, p0, p5, p15, p60, high FROM signals "
        "ORDER BY id DESC LIMIT 15"
    ).fetchall()
    if not rows:
        return "no alerts logged yet."
    lines = ["last alerts — move from alert price (venue)", ""]
    wins15 = done15 = 0
    for ts, ex, sym, krw, venue, p0, p5, p15, p60, high in rows:
        d = datetime.fromtimestamp(ts, LAGOS).strftime("%d %b %H:%M")
        tag = "KRW" if krw else "BTC/USDT"
        lines.append(
            f"{d} {ex} ${sym} ({tag}, {venue or 'not buyable'})\n"
            f"   5m {fmt_pct(pct(p0, p5))} | 15m {fmt_pct(pct(p0, p15))} | "
            f"60m {fmt_pct(pct(p0, p60))} | high {fmt_pct(pct(p0, high))}"
        )
        if p0 and p15:
            done15 += 1
            wins15 += 1 if p15 > p0 * 1.03 else 0
    if done15:
        lines += ["", f"up >3% after 15 min: {wins15}/{done15}"]
    return "\n".join(lines)


# ---------------------------------------------------------------- market checks
async def bitget_price(sym):
    d = await get(f"https://api.bitget.com/api/v2/spot/market/tickers?symbol={sym}USDT", timeout=4)
    rows = d.get("data") or []
    return float(rows[0]["lastPr"]) if rows else None


async def bybit_price(sym):
    d = await get(f"https://api.bybit.com/v5/market/tickers?category=spot&symbol={sym}USDT", timeout=4)
    rows = (d.get("result") or {}).get("list") or []
    return float(rows[0]["lastPrice"]) if rows else None


async def mexc_price(sym):
    d = await get(f"https://api.mexc.com/api/v3/ticker/price?symbol={sym}USDT", timeout=4)
    return float(d["price"]) if isinstance(d, dict) and d.get("price") else None


async def bitget_depth(sym):
    d = await get(
        f"https://api.bitget.com/api/v2/spot/market/orderbook?symbol={sym}USDT&type=step0&limit=150",
        timeout=4,
    )
    asks = ((d.get("data") or {}).get("asks")) or []
    if not asks:
        return None
    best = float(asks[0][0])
    return sum(float(p) * float(q) for p, q in asks if float(p) <= best * 1.02)


async def safe(coro):
    try:
        return await coro
    except Exception:  # noqa: BLE001
        return None


async def binance_price(sym):
    d = await get(f"https://api.binance.com/api/v3/ticker/price?symbol={sym}USDT", timeout=4)
    return float(d["price"]) if isinstance(d, dict) and d.get("price") else None


async def okx_price(sym):
    d = await get(f"https://www.okx.com/api/v5/market/ticker?instId={sym}-USDT", timeout=4)
    rows = d.get("data") or [] if isinstance(d, dict) else []
    return float(rows[0]["last"]) if rows and rows[0].get("last") else None


async def gate_price(sym):
    d = await get(f"https://api.gateio.ws/api/v4/spot/tickers?currency_pair={sym}_USDT", timeout=4)
    return float(d[0]["last"]) if isinstance(d, list) and d and d[0].get("last") else None


# your exchanges first (alerts track price on the first one that has it), then extra places to buy
VENUES = (("Bitget", bitget_price), ("Bybit", bybit_price), ("MEXC", mexc_price),
          ("Binance", binance_price), ("OKX", okx_price), ("Gate", gate_price))


async def venues_text():
    """Which exchange APIs answer from this server (tested with BTC)."""
    res = await asyncio.gather(*(safe(fn("BTC")) for _, fn in VENUES))
    lines = ["🏦 exchange price checks from this server (BTC test)", ""]
    for (n, _), p in zip(VENUES, res):
        lines.append(f"{'✅' if p else '❌'} {n}" + (f": ${p:,.0f}" if p else ": no answer — blocked or down"))
    return "\n".join(lines)


async def check_venues(sym):
    prices = await asyncio.gather(*(safe(fn(sym)) for _, fn in VENUES))
    depth = await safe(bitget_depth(sym))
    return dict(zip((n for n, _ in VENUES), prices)), depth


# ---------------------------------------------------------------- alerting
async def alert(exchange, source, sym, title, url, krw, ref_price=None):
    t_detect = time.time()
    if (source == "wallet" or source.startswith("chain")) and (
            is_seen(f"alert:{exchange}:announce:{sym}") or sym in LISTED.get(exchange, set())):
        log.info("skip %s %s %s: already announced/listed", exchange, source, sym)
        return  # 'early' signals are worthless once the listing is announced
    kind = "announce" if source in ("notice", "telegram") else source
    key = f"alert:{exchange}:{kind}:{sym}"
    if is_seen(key):
        return
    mark_seen(key)

    prices, depth = await check_venues(sym)
    wrong = []
    if ref_price:  # same ticker, different coin? (e.g. MEXC 'GAME' $7 vs GameBuild $0.0007)
        for n, p in list(prices.items()):
            if p and not (ref_price / 3 <= p <= ref_price * 3):
                prices[n] = None
                wrong.append(n)
        if wrong and "Bitget" in wrong:
            depth = None
    buyable = [n for n, p in prices.items() if p]
    det = get_details(exchange, sym)  # contract / network / markets from the listing feed
    if det and det.get("markets"):
        krw = "KRW" in det["markets"].split(",")
    if source.startswith("chain"):
        head = f"⛓ ON-CHAIN — {exchange} wallet activity (not announced yet)"
    elif source == "wallet":
        head = (
            f"⏳ EARLY SIGNAL — {exchange} just set up a wallet for this token\n"
            "not listed yet. could be an upcoming listing (or nothing). small size only."
        )
    elif krw and buyable:
        head = f"🟢 {exchange.upper()} LISTING — KRW market"
    elif buyable:
        head = f"🟡 {exchange.upper()} LISTING — BTC/USDT only (smaller moves)"
    else:
        head = f"⚪ {exchange.upper()} LISTING — not on any tracked exchange"

    venue_line = " | ".join(
        f"{n} ✅ {fmt_price(p)}" if p else (f"{n} ≠ (different coin)" if n in wrong else f"{n} ❌")
        for n, p in prices.items()
    )
    src = {
        "notice": "official notice",
        "api": "new trading pair went live (API)",
        "wallet": "Bithumb deposit/withdraw status list (public API)",
        "telegram": "Telegram channel post",
        "chain_weak": "exchange wallet on-chain", "chain_strong": "exchange wallet on-chain",
        "chain_vstrong": "exchange wallet on-chain + watchlist",
    }.get(source, source)
    lines = [head, f"${sym}", title, f"source: {src}", f"detected {now_str()}", f"buy on: {venue_line}"]
    if depth:
        lines.append(f"bitget ask depth (+2%): ~${depth:,.0f}")
    if url:
        lines.append(url)
    if buyable:
        lines.append(f"\nlogging price for {TRACK_MINUTES} min → /stats")
    lines = [html.escape(x) for x in lines]
    if det:
        lines[6:6] = details_lines(det)  # right under the "buy on" line
        kv_set(f"details_shown:{exchange}:{sym}", time.time())
    msg_id = await send("\n".join(lines), as_html=True)
    if msg_id:
        kv_set(f"alertmsg:{exchange}:{sym}", f"{time.time()}|{msg_id}")

    # ---- result log (never changes the alert itself)
    venue = buyable[0] if buyable else None
    try:
        cur = DB.execute(
            "INSERT INTO signals (ts, exchange, source, symbol, krw, title, url, venue, p0, depth2, status) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (int(time.time()), exchange, source, sym, int(krw), title, url, venue,
             prices[venue] if venue else None, depth, "tracking" if venue else "no price"),
        )
        DB.commit()
        if venue:
            asyncio.create_task(track(cur.lastrowid, sym, venue, prices[venue], exchange))
            asyncio.create_task(log_prepump(cur.lastrowid, sym, venue, prices[venue], time.time()))
    except Exception as e:  # noqa: BLE001
        log.warning("result log failed: %s", e)

    if source == "notice" and krw:  # paper trading: KRW announcements only (simulation, no orders)
        try:
            import paper
            asyncio.create_task(paper.on_listing(exchange, "announcement" if source == "notice" else "pair opened",
                                                 sym, krw, t_detect))
        except Exception as e:  # noqa: BLE001
            log.warning("paper hook: %s", e)


async def track(row_id, sym, venue, p0, exchange):
    fn = dict(VENUES)[venue]
    start = time.time()
    high = high15 = p0
    marks = {5: None, 15: None, 60: None}
    sent15 = False
    while time.time() - start < TRACK_MINUTES * 60 + 30:
        await asyncio.sleep(15)
        p = await safe(fn(sym))
        if not p:
            continue
        mins = (time.time() - start) / 60
        high = max(high, p)
        if mins <= 15.5:
            high15 = max(high15, p)
        for m in marks:
            if marks[m] is None and mins >= m:
                marks[m] = p
        DB.execute(
            "UPDATE signals SET p5=?, p15=?, p60=?, high=?, high15=?, chg5=?, chg15=?, chg60=?, status=? WHERE id=?",
            (marks[5], marks[15], marks[60], high, high15,
             pct(p0, marks[5]), pct(p0, marks[15]), pct(p0, marks[60]),
             "done" if marks[60] else "tracking", row_id),
        )
        DB.commit()
        if marks[60]:
            break
        if marks[15] and not sent15:
            sent15 = True
            await send(
                f"⏱ ${sym} ({exchange}) 15 min after alert on {venue}:\n"
                f"now {fmt_pct(pct(p0, marks[15]))} | high so far {fmt_pct(pct(p0, high))}"
            )
    else:
        DB.execute("UPDATE signals SET status=? WHERE id=? AND status='tracking'", ("incomplete", row_id))
        DB.commit()


async def candles_1m(venue, sym):
    """[(open_time_ms, open, close)] oldest first, last ~40 minutes."""
    if venue == "Bitget":
        d = await get(f"https://api.bitget.com/api/v2/spot/market/candles?symbol={sym}USDT&granularity=1min&limit=40", timeout=6)
        rows = [(int(r[0]), float(r[1]), float(r[4])) for r in (d.get("data") or [])]
    elif venue == "Bybit":
        d = await get(f"https://api.bybit.com/v5/market/kline?category=spot&symbol={sym}USDT&interval=1&limit=40", timeout=6)
        rows = [(int(r[0]), float(r[1]), float(r[4])) for r in ((d.get("result") or {}).get("list") or [])]
    elif venue == "Binance":
        d = await get(f"https://api.binance.com/api/v3/klines?symbol={sym}USDT&interval=1m&limit=40", timeout=6)
        rows = [(int(r[0]), float(r[1]), float(r[4])) for r in (d if isinstance(d, list) else [])]
    elif venue == "OKX":
        d = await get(f"https://www.okx.com/api/v5/market/candles?instId={sym}-USDT&bar=1m&limit=40", timeout=6)
        rows = [(int(r[0]), float(r[1]), float(r[4])) for r in (d.get("data") or [])]
    elif venue == "Gate":  # [t_sec, quote_vol, close, high, low, open, ...]
        d = await get(f"https://api.gateio.ws/api/v4/spot/candlesticks?currency_pair={sym}_USDT&interval=1m&limit=40", timeout=6)
        rows = [(int(r[0]) * 1000, float(r[5]), float(r[2])) for r in (d if isinstance(d, list) else [])]
    else:
        d = await get(f"https://api.mexc.com/api/v3/klines?symbol={sym}USDT&interval=1m&limit=40", timeout=6)
        rows = [(int(r[0]), float(r[1]), float(r[4])) for r in (d if isinstance(d, list) else [])]
    return sorted(rows)


async def log_prepump(row_id, sym, venue, p0, t_alert):
    """How much had it already moved in the 30 min BEFORE the alert? (is the feed too slow?)"""
    try:
        rows = await candles_1m(venue, sym)
        lo, hi = (t_alert - 30 * 60) * 1000, (t_alert - 60) * 1000
        window = [r for r in rows if lo <= r[0] <= hi]
        if not window:
            return
        DB.execute("UPDATE signals SET pre30=? WHERE id=?", (pct(window[0][1], p0), row_id))
        DB.commit()
    except Exception as e:  # noqa: BLE001
        log.info("prepump %s: %s", sym, e)


def results_text(n=20):
    rows = DB.execute(
        "SELECT ts, exchange, source, symbol, venue, p0, chg5, chg15, chg60, high15, pre30, status "
        "FROM signals ORDER BY id DESC LIMIT ?", (n,)
    ).fetchall()
    if not rows:
        return "no alerts logged yet."
    kind = lambda src: ("announce" if src in ("notice", "telegram") else "new pair" if src == "api"  # noqa: E731
                        else "wallet" if src == "wallet" else "on-chain")
    out = [f"📒 last {len(rows)} alerts — move from price at alert", ""]
    for ts, ex, src, sym, venue, p0, c5, c15, c60, h15, pre, st in rows:
        d = datetime.fromtimestamp(ts, LAGOS).strftime("%d %b %H:%M")
        line = f"{d} · {ex} · ${sym} · {kind(src)}"
        if not p0:
            out.append(line + "\n   not buyable at alert — no price")
            continue
        peak = pct(p0, h15)
        line += (f" @ {fmt_price(p0)} ({venue})\n   5m {fmt_pct(c5)} | 15m {fmt_pct(c15)} | 60m {fmt_pct(c60)}"
                 f" | peak15 {fmt_pct(peak)}")
        if peak is not None and peak >= 10:
            line += " 🎯"
        if pre is not None and pre >= PREPUMP_FLAG:
            line += f"\n   ⚠️ already +{pre:.1f}% in the 30 min before the alert"
        if st in ("tracking",):
            line += " (still tracking)"
        out.append(line)

    allr = DB.execute("SELECT source, p0, chg5, chg15, chg60, high15, pre30 FROM signals").fetchall()
    priced = [r for r in allr if r[1]]
    with15 = [r for r in priced if r[3] is not None]
    hits = [r for r in priced if r[5] and pct(r[1], r[5]) >= 10]
    avg = lambda xs: sum(xs) / len(xs) if xs else None  # noqa: E731
    a5 = avg([r[2] for r in priced if r[2] is not None])
    a15 = avg([r[3] for r in with15])
    a60 = avg([r[4] for r in priced if r[4] is not None])
    pre_flags = [r for r in priced if r[6] is not None and r[6] >= PREPUMP_FLAG]
    pre_known = [r for r in priced if r[6] is not None]
    out += ["", "— summary (all time) —",
            f"total alerts: {len(allr)} ({len(priced)} buyable, {len(allr) - len(priced)} no price)",
            f"hit +10% within 15 min: {len(hits)}/{len(with15)}" if with15 else "hit +10% within 15 min: n/a yet",
            f"average move: 5m {fmt_pct(a5)} | 15m {fmt_pct(a15)} | 60m {fmt_pct(a60)}",
            f"already pumped before alert (≥{PREPUMP_FLAG:.0f}%): {len(pre_flags)}/{len(pre_known)}"]
    by = {}
    for r in priced:
        k = kind(r[0])
        b = by.setdefault(k, [0, 0])
        if r[3] is not None:
            b[1] += 1
            b[0] += 1 if (r[5] and pct(r[1], r[5]) >= 10) else 0
    if by:
        out.append("by type (+10% in 15m): " + " · ".join(f"{k} {w}/{t}" for k, (w, t) in by.items()))
    return "\n".join(out)


# ---------------------------------------------------------------- watchers
def find_list(obj):
    """Upbit's JSON shape isn't documented — find the first list of dicts with a title."""
    if isinstance(obj, list) and obj and isinstance(obj[0], dict) and "title" in obj[0]:
        return obj
    if isinstance(obj, dict):
        for v in obj.values():
            found = find_list(v)
            if found:
                return found
    return None


async def watch_upbit_notices():
    src = SOURCES["Upbit notices"]
    name = "upbit_notice"
    while True:
        try:
            data = await get(UPBIT_NOTICE_URL, headers={"Accept": "application/json"})
            items = find_list(data) or []
            if not items:
                raise RuntimeError("no notices in response")
            seeded = source_seeded(name)
            for it in items:
                nid = str(it.get("id") or it.get("notice_id") or it.get("title"))
                title = str(it.get("title", ""))
                key = f"{name}:{nid}"
                if is_seen(key):
                    continue
                mark_seen(key)
                if seeded and is_listing_title(title):
                    for sym in symbols_in(title):
                        await alert("Upbit", "notice", sym, title, UPBIT_NOTICE_LINK.format(id=nid), is_krw_title(title))
            set_seeded(name)
            src.ok()
        except Exception as e:  # noqa: BLE001
            src.fail(e)
        wait = 120 if src.blocked else POLL_UPBIT_NOTICE
        await asyncio.sleep(wait * random.uniform(0.85, 1.15))


def parse_bithumb(data):
    """Bithumb /v1/notices -> [(id, text)], text = categories + title."""
    rows = data if isinstance(data, list) else find_list(data) or []
    out = []
    for it in rows:
        if not isinstance(it, dict):
            continue
        title = str(it.get("title", "")).strip()
        url = str(it.get("pc_url", "") or it.get("url", ""))
        nid = url.rstrip("/").rsplit("/", 1)[-1] or title
        cats = it.get("categories") or []
        if isinstance(cats, str):
            cats = [cats]
        if title:
            out.append((nid, f"[{', '.join(map(str, cats))}] {title}".strip(), url))
    return out


async def watch_bithumb_notices():
    src = SOURCES["Bithumb notices"]
    name = "bithumb_notice"
    while True:
        try:
            data = await get(BITHUMB_NOTICE_URL, headers={"Accept": "application/json"})
            items = parse_bithumb(data)
            if not items:
                raise RuntimeError("no notices in response")
            seeded = source_seeded(name)
            for nid, title, url in items:
                key = f"{name}:{nid}"
                if is_seen(key):
                    continue
                mark_seen(key)
                if seeded and is_listing_title(title):
                    for sym in symbols_in(title):
                        await alert("Bithumb", "notice", sym, title, url, is_krw_title(title))
            set_seeded(name)
            src.ok()
        except Exception as e:  # noqa: BLE001
            src.fail(e)
        wait = 120 if src.blocked else POLL_BITHUMB_NOTICE
        await asyncio.sleep(wait * random.uniform(0.85, 1.15))


async def watch_bithumb_wallets():
    """Bithumb publishes deposit/withdraw status for every coin it supports.
    A brand-new coin can appear here while Bithumb is setting up deposits — sometimes
    before the listing notice. Alert only for coins not already tradable on Bithumb."""
    src = SOURCES["Bithumb wallets"]
    name = "bithumb_wallet"
    while True:
        try:
            if not LISTED["Bithumb"]:
                await asyncio.sleep(2)  # wait until we know what's already listed
                continue
            data = await get(BITHUMB_ASSETS_URL)
            rows = (data or {}).get("data") or []
            if not isinstance(rows, list) or not rows:
                raise RuntimeError("bad asset status list")
            seeded = source_seeded(name)
            for r in rows:
                cur = str(r.get("currency", "")).upper()
                if not cur:
                    continue
                key = f"{name}:{cur}"
                if is_seen(key):
                    continue
                mark_seen(key)
                if seeded and cur not in LISTED["Bithumb"]:
                    nets = sorted({str(x.get("net_type")) for x in rows if str(x.get("currency", "")).upper() == cur})
                    title = f"new coin in Bithumb wallet list: {cur} (network: {', '.join(nets)})"
                    await alert("Bithumb", "wallet", cur, title, "", True)
            set_seeded(name)
            src.ok()
        except Exception as e:  # noqa: BLE001
            src.fail(e)
        wait = 120 if src.blocked else 5
        await asyncio.sleep(wait * random.uniform(0.85, 1.15))


# ---------------------------------------------------------------- self-update
async def sh(*args):
    p = await asyncio.create_subprocess_exec(
        *args, cwd=APP_DIR, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT
    )
    out, _ = await p.communicate()
    return p.returncode, out.decode(errors="replace").strip()


async def version():
    _, v = await sh("git", "log", "-1", "--format=%h %s")
    return v or "unknown"


async def check_update(announce_none=False):
    code, _ = await sh("git", "fetch", "-q", "origin", "main")
    if code != 0:
        if announce_none:
            await send("couldn't reach GitHub to check for updates.")
        return
    _, local = await sh("git", "rev-parse", "HEAD")
    _, remote = await sh("git", "rev-parse", "origin/main")
    if local == remote:
        if announce_none:
            await send(f"already up to date: {await version()}")
        return
    await sh("git", "reset", "-q", "--hard", "origin/main")
    await sh(os.path.join(APP_DIR, "venv", "bin", "pip"), "install", "-q", "-r", "requirements.txt")
    mid = await send(f"🔄 updated to: {await version()}\nrestarting…")
    if mid:
        kv_set("delete_after_restart", mid)  # the new process removes it
    await asyncio.sleep(1)
    os._exit(0)  # systemd restarts us on the new code


async def update_loop():
    while True:
        await asyncio.sleep(UPDATE_EVERY)
        try:
            await check_update()
        except Exception as e:  # noqa: BLE001
            log.warning("update check failed: %s", e)


async def watch_markets(exchange, url):
    src = SOURCES[f"{exchange} markets"]
    name = f"{exchange.lower()}_market"
    while True:
        try:
            data = await get(url)
            if not isinstance(data, list) or not data:
                raise RuntimeError("bad market list")
            seeded = source_seeded(name)
            now_syms = {m.get("market", "").split("-", 1)[-1] for m in data}
            # remember every project name ever seen -> symbol, to spot renames (CPOOL -> CLEAR)
            names = json.loads(kv_get(f"names:{exchange}", "{}"))
            for m in data:
                sym_ = m.get("market", "").split("-", 1)[-1]
                for nm in (m.get("english_name"), m.get("korean_name")):
                    n = norm_name(nm)
                    if n and n not in names:
                        names[n] = sym_
            prev = LISTED[exchange]
            for gone in prev - now_syms if prev else ():
                kv_set(f"gone:{exchange}:{gone}", int(time.time()))
            LISTED[exchange] = now_syms
            LISTED_NAMES[exchange] = {norm_name(m.get(f)) for m in data for f in ("english_name", "korean_name")} - {""}
            new_by_sym = {}
            for m in data:
                market = m.get("market", "")
                key = f"{name}:{market}"
                if is_seen(key):
                    continue
                mark_seen(key)
                if seeded and "-" in market:
                    quote, sym = market.split("-", 1)
                    entry = new_by_sym.setdefault(sym, {"quotes": [], "name": m.get("english_name", ""),
                                                        "kname": m.get("korean_name", "")})
                    entry["quotes"].append(quote)
            for sym, entry in new_by_sym.items():
                quotes = entry["quotes"]
                old_sym = next((names[n] for n in (norm_name(entry["name"]), norm_name(entry["kname"]))
                                if n and names.get(n) and names[n] != sym), None)
                if old_sym is None:  # name changed too: any coin delisted in the last 3 days?
                    recent = [g for g in LISTED_GONE(exchange) if g != sym]
                    hint = f"\n⚠️ note: {', '.join(recent)} left {exchange} in the last 3 days — check it's not a rename" if recent else ""
                else:
                    hint = None
                if hint is None:
                    key = f"rename:{exchange}:{old_sym}:{sym}"
                    if not is_seen(key):
                        mark_seen(key)
                        await send(f"🔁 {exchange}: {old_sym} → {sym} ({entry['name']}) is a RENAME / token swap, "
                                   f"not a new listing. no pump expected — skipped.")
                    continue
                title = f"new pair live: {', '.join(q + '-' + sym for q in quotes)} ({entry['name']}){hint}"
                await alert(exchange, "api", sym, title, "", "KRW" in quotes)
            for sym, entry in new_by_sym.items():  # store new names after the check
                for nm in (entry["name"], entry["kname"]):
                    n = norm_name(nm)
                    if n:
                        names.setdefault(n, sym)
            kv_set(f"names:{exchange}", json.dumps(names))
            set_seeded(name)
            src.ok()
        except Exception as e:  # noqa: BLE001
            src.fail(e)
        await asyncio.sleep(POLL_MARKETS * random.uniform(0.85, 1.15))


async def run_tg_listener():
    import tg_listener
    src = SOURCES["Telegram channels"]
    while True:
        try:
            await tg_listener.run(alert, symbols_in, is_krw_title, src, send)
            if not tg_listener.configured():
                return
        except Exception as e:  # noqa: BLE001
            src.last_ok = None
            src.last_error = f"error: {str(e)[:120]}"
            log.warning("telegram listener error: %s", e)
        await asyncio.sleep(30)


async def delete_later(msg_id, secs):
    await asyncio.sleep(secs)
    try:
        await tg("deleteMessage", chat_id=kv_get("owner_chat_id"), message_id=int(msg_id))
    except Exception:  # noqa: BLE001
        pass


async def startup_report():
    """Short-lived: the 'updated/restarting' note and this report delete themselves after 2 min.
    Real problems still show up as separate warnings, and /status works anytime."""
    await asyncio.sleep(60)  # give every watcher (incl. the first on-chain scan) time to report in
    old = kv_get("delete_after_restart")
    kv_set("delete_after_restart", "")
    mid = await send(f"📡 radar restarted — {await version()}\n\n" + status_text())
    for m in (old, mid):
        if m:
            asyncio.create_task(delete_later(m, 120))


async def main():
    global SESSION
    if not TOKEN:
        raise SystemExit("TELEGRAM_BOT_TOKEN missing — add it to .env")
    SESSION = aiohttp.ClientSession()
    import sys
    sys.modules.setdefault("radar", sys.modules[__name__])
    import onchain
    import cl_feed
    log.info("listing radar starting")
    await asyncio.gather(
        telegram_loop(),
        watch_upbit_notices(),
        watch_bithumb_notices(),
        watch_markets("Upbit", UPBIT_MARKETS_URL),
        watch_markets("Bithumb", BITHUMB_MARKETS_URL),
        watch_bithumb_wallets(),
        run_tg_listener(),
        cl_feed.run(),
        onchain.wallet_loop(),
        onchain.watchlist_loop(),
        startup_report(),
        update_loop(),
    )


if __name__ == "__main__":
    asyncio.run(main())
