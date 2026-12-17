"""cryptolisting.ws WebSocket feed — Upbit + Bithumb announcements pushed in real time.

Set the key from Telegram:  /setkey cryptolisting YOURKEY
Free 'FreeDelayed' key = full ticker, +240 ms. 'SpeedTrial' key hides the ticker.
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


def key():
    return R.kv_get("key:cryptolisting") or os.environ.get("CL_KEY", "")


async def handle(msg, src):
    if not isinstance(msg, dict) or msg.get("type") != "announcement":
        return
    ex = EXCH.get(str(msg.get("publisher", "")).lower())
    ltype = str(msg.get("listingType", ""))
    if not ex or (ltype not in ALERT_TYPES and ltype not in EARLY_TYPES):
        return
    title = str(msg.get("title") or "")
    syms = [t.strip().upper() for t in str(msg.get("ticker") or "").split(",")]
    syms = [s for s in syms if s and s.isalnum() and len(s) <= 15]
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
            await R.alert(ex, "notice", sym, full, "", R.is_krw_title(title) or "KRW" in title.upper() or "원화" in title)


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
            async with R.SESSION.ws_connect(URL, headers={"X-API-Key": k}, heartbeat=30,
                                            timeout=15) as ws:
                src.ok()

                async def tick():  # line is alive while open (server pings every 15s)
                    while not ws.closed:
                        src.ok()
                        await asyncio.sleep(15)

                ticker = asyncio.create_task(tick())
                try:
                    while True:
                        m = await ws.receive()
                        if m.type == R.aiohttp.WSMsgType.TEXT:
                            try:
                                await handle(json.loads(m.data), src)
                            except Exception as e:  # noqa: BLE001
                                R.log.warning("cryptolisting msg error: %s", e)
                        elif m.type in (R.aiohttp.WSMsgType.CLOSED, R.aiohttp.WSMsgType.CLOSING,
                                        R.aiohttp.WSMsgType.ERROR, R.aiohttp.WSMsgType.CLOSE):
                            raise RuntimeError(f"closed ({ws.close_code})")
                finally:
                    ticker.cancel()
        except Exception as e:  # noqa: BLE001
            src.fail(e)
            if key() != k:
                continue  # key changed, reconnect now
        await asyncio.sleep(5)
