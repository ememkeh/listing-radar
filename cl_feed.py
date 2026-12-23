"""cryptolisting.ws WebSocket feed — Upbit + Bithumb announcements pushed in real time.

Set the key from Telegram:  /setkey cryptolisting YOURKEY
Free 'FreeDelayed' key = full ticker, +240 ms. 'SpeedTrial' key hides the ticker.

Upbit spot listings also carry token details (markets, network, contract address), either in the
announcement's "tokens" field or in a later "listing_details" message (changelog 2026-12-21).
"""
import asyncio
import json
import os
import time

import radar as R

URL = os.environ.get("CL_URL", "wss://kr.cryptolisting.ws")  # Seoul endpoint (Upbit + Bithumb)
SRC_NAME = "Listing feed (cryptolisting)"
ALERT_TYPES = {"spot_listing", "cex_listing", "futures_listing"}
EARLY_TYPES = {"wallet_listing"}
EXCH = {"upbit": "Upbit", "bithumb": "Bithumb"}


def note(event):
    """Keep the last 15 feed events (connects, drops, messages) for /feedlog."""
    try:
        log = json.loads(R.kv_get("feedlog", "[]"))
    except ValueError:
        log = []
    log.append([int(time.time()), str(event)[:160]])
    R.kv_set("feedlog", json.dumps(log[-15:]))


def feedlog_text():
    try:
        log = json.loads(R.kv_get("feedlog", "[]"))
    except ValueError:
        log = []
    if not log:
        return "feed log empty (no events since this version started)."
    out = ["📜 listing feed — last events (your time)", ""]
    for ts, ev in reversed(log):
        out.append(f"{R.datetime.fromtimestamp(ts, R.LAGOS).strftime('%d %b %H:%M:%S')} · {ev}")
    return "\n".join(out)


WS = [None]


async def request_test():
    ws = WS[0]
    if ws is None or ws.closed:
        return False
    await ws.send_str(json.dumps({"type": "test"}))
    return True


def key():
    return R.kv_get("key:cryptolisting") or os.environ.get("CL_KEY", "")


def _norm_sym(t):
    t = str(t or "").strip().upper()
    return t if t and t.isalnum() and len(t) <= 15 else ""


def store_tokens(ex, tokens):
    """Save contract / network / markets per symbol. Returns {SYM: details}."""
    out = {}
    for tok in tokens if isinstance(tokens, list) else []:
        if not isinstance(tok, dict):
            continue
        sym = _norm_sym(tok.get("ticker"))
        if sym:
            out[sym] = R.set_details(ex, sym, tok)
    return out


def is_krw(title, sym, details, markets):
    """Feed's market list wins; fall back to reading the title."""
    d = details.get(sym)
    if d and d.get("markets"):
        return "KRW" in d["markets"].split(",")
    if markets:
        return "KRW" in str(markets).split(",")
    return R.is_krw_title(title) or "KRW" in title.upper() or "원화" in title


async def handle(msg, src):
    if not isinstance(msg, dict):
        return
    mtype = msg.get("type")
    if mtype == "heartbeat":
        return  # liveness only (every 30s)
    if mtype == "welcome":
        try:
            exp = time.time() + float(msg.get("expiresInSecs"))
            R.kv_set("cl_key_expires", int(exp))
            left = (exp - time.time()) / 86400
            if left <= 3 and not R.is_seen(f"cl_expiry_warned:{int(exp) // 86400}"):
                R.mark_seen(f"cl_expiry_warned:{int(exp) // 86400}")
                await R.send(f"⏰ listing feed key expires in {left:.1f} days. "
                             "renew with @CLWebsocket (or I switch you to their free channel).")
        except (TypeError, ValueError):
            pass
        note("welcome: " + json.dumps({k: v for k, v in msg.items() if k != "type"})[:150])
        return
    note(f"msg {mtype} {msg.get('publisher', '')} {msg.get('listingType', '')} {msg.get('ticker', '')}")
    if mtype == "test_announcement":
        await R.send("🧪 listing feed test OK — the feed reached your server and the bot read it.\n"
                     f"{msg.get('publisher', '')} · {msg.get('listingType', '')} · {msg.get('ticker', '')}")
        return
    ex = EXCH.get(str(msg.get("publisher", "")).lower())
    if mtype == "listing_details":  # details that arrive after the announcement
        if not ex:
            return
        for sym in store_tokens(ex, msg.get("tokens")):
            asyncio.create_task(R.post_details(ex, sym))
        return
    if mtype != "announcement":
        return
    ltype = str(msg.get("listingType", ""))
    if not ex or (ltype not in ALERT_TYPES and ltype not in EARLY_TYPES):
        return
    title = str(msg.get("title") or "")
    syms = [_norm_sym(t) for t in str(msg.get("ticker") or "").split(",")]
    syms = [s for s in syms if s]
    details = store_tokens(ex, msg.get("tokens"))  # saved first, so the alert can show them
    lag = ""
    try:
        lag = f" · {(time.time() * 1e6 - int(msg['detectedTimestampUs'])) / 1000:.0f} ms after detection"
    except Exception:  # noqa: BLE001
        pass
    if not syms:
        await R.send(f"⚡ {ex} {ltype.replace('_', ' ')} just announced — ticker hidden by your key tier. "
                     f"check {ex} now.{lag}")
        return
    full = f"{title}\n⚡ via cryptolisting feed{lag}"
    for sym in syms:
        if ltype in EARLY_TYPES:
            await R.alert(ex, "wallet", sym, full, "", True)
        else:
            await R.alert(ex, "notice", sym, full, "", is_krw(title, sym, details, msg.get("markets")))
        if sym in details:  # alert was a duplicate (another watcher was first)? reply with the details
            asyncio.create_task(R.post_details(ex, sym))


async def run():
    src = R.SOURCES[SRC_NAME]
    while True:
        k = key()
        if not k:
            src.last_ok = None
            src.last_error = "not set up — /setkey cryptolisting YOURKEY"
            await asyncio.sleep(30)
            continue
        try:
            async with R.SESSION.ws_connect(URL, headers={"X-API-Key": k}, autoping=False,
                                            heartbeat=None, timeout=15) as ws:
                WS[0] = ws
                src.ok()
                R.log.info("cryptolisting: connected")
                note("connected")
                while True:
                    # server PINGs every 15s; no frame for 60s = dead line -> reconnect
                    m = await asyncio.wait_for(ws.receive(), timeout=60)
                    if m.type == R.aiohttp.WSMsgType.PING:
                        await ws.pong(m.data)
                        src.ok()
                    elif m.type == R.aiohttp.WSMsgType.PONG:
                        src.ok()
                    elif m.type in (R.aiohttp.WSMsgType.TEXT, R.aiohttp.WSMsgType.BINARY):
                        # cryptolisting sends BINARY frames holding UTF-8 JSON (docs: websocket-api)
                        src.ok()
                        try:
                            raw = m.data.decode("utf-8") if isinstance(m.data, (bytes, bytearray)) else m.data
                            await handle(json.loads(raw), src)
                        except Exception as e:  # noqa: BLE001
                            note(f"bad frame: {e}")
                            R.log.warning("cryptolisting msg error: %s", e)
                    elif m.type in (R.aiohttp.WSMsgType.CLOSED, R.aiohttp.WSMsgType.CLOSING,
                                    R.aiohttp.WSMsgType.ERROR, R.aiohttp.WSMsgType.CLOSE):
                        raise RuntimeError(f"closed ({ws.close_code} {m.extra or ''})")
        except asyncio.TimeoutError:
            note("silent 60s — reconnecting")
            src.fail("no ping from feed for 60s — reconnecting")
            await asyncio.sleep(2)
            continue
        except Exception as e:  # noqa: BLE001
            note(f"dropped: {e}")
            src.fail(e)
            if key() != k:
                continue  # key changed, reconnect now
        await asyncio.sleep(5)
