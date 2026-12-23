"""Paper trading — simulate buying every Korean listing on Bitget, MEXC and Gate. No real orders.

For each listing alert (announcement or new pair):
  1. identity check per exchange: is that exchange's ticker the SAME coin?
     - contract address must match (listing feed contract for Upbit, else CoinGecko's top coin
       for that ticker); MEXC publishes no contracts, so its price must agree with a verified venue
     - any doubt -> blocked, with the reason
  2. skip if it already ran >= cap% in the 30 min before the alert
  3. simulated limit buy of SIZE USDT, price capped at pre-news price + cap%, filled by walking the
     real order book at that moment
  4. simulated exit: take-profit / stop-loss on the real best bid, or sell after HOLD seconds,
     walking the real bids; fees both sides
Everything goes to the `paper` table; /paper shows the scoreboard.
"""
import asyncio
import json
import time

import radar as R

PAPER_VENUES = ("Bitget", "MEXC", "Gate")
DEFAULTS = {"on": 1, "size": 100.0, "cap": 8.0, "tp": 12.0, "sl": 6.0, "hold": 180.0, "fee": 0.1}

R.DB.execute(
    """CREATE TABLE IF NOT EXISTS paper (
        id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER, exchange TEXT, kind TEXT, sym TEXT, krw INTEGER,
        venue TEXT, status TEXT, reason TEXT, pre REAL, cap REAL, entry REAL, qty REAL,
        exit REAL, exit_reason TEXT, pnl_pct REAL, pnl_usd REAL, held REAL)"""
)
R.DB.commit()


def cfg(k):
    v = R.kv_get(f"paper:{k}")
    try:
        return float(v) if v is not None else DEFAULTS[k]
    except ValueError:
        return DEFAULTS[k]


# ------------------------------------------------------------------ order books
async def book(venue, sym):
    """(asks, bids) as [(price, qty)] best first."""
    if venue == "Bitget":
        d = await R.get(f"https://api.bitget.com/api/v2/spot/market/orderbook?symbol={sym}USDT&type=step0&limit=150", timeout=4)
        d = d.get("data") or {}
    elif venue == "MEXC":
        d = await R.get(f"https://api.mexc.com/api/v3/depth?symbol={sym}USDT&limit=100", timeout=4)
    else:
        d = await R.get(f"https://api.gateio.ws/api/v4/spot/order_book?currency_pair={sym}_USDT&limit=100", timeout=4)
    asks = [(float(p), float(q)) for p, q, *_ in (d.get("asks") or [])]
    bids = [(float(p), float(q)) for p, q, *_ in (d.get("bids") or [])]
    return sorted(asks), sorted(bids, reverse=True)


def fill_buy(asks, usdt, cap_price):
    """Walk asks up to cap_price spending usdt. Returns (qty, avg_price) or (0, None)."""
    qty = spent = 0.0
    for p, q in asks:
        if p > cap_price or spent >= usdt:
            break
        take = min(q, (usdt - spent) / p)
        qty += take
        spent += take * p
    if spent < usdt * 0.5:  # couldn't get at least half the size under the cap -> treat as missed
        return 0.0, None
    return qty, spent / qty


def fill_sell(bids, qty):
    """Walk bids selling qty. Returns avg price (None if book empty)."""
    left, got = qty, 0.0
    for p, q in bids:
        take = min(q, left)
        got += take * p
        left -= take
        if left <= 1e-12:
            break
    sold = qty - left
    return got / sold if sold > 0 else None


# ------------------------------------------------------------------ coin identity
async def venue_contracts(venue, sym):
    """Lowercase contract addresses the exchange lists for this ticker (None = exchange doesn't publish)."""
    try:
        if venue == "Bitget":
            d = await R.get(f"https://api.bitget.com/api/v2/spot/public/coins?coin={sym}", timeout=5)
            rows = d.get("data") or []
            return {str(c.get("contractAddress") or "").lower() for r in rows for c in r.get("chains") or []} - {""}
        if venue == "Gate":
            d = await R.get(f"https://api.gateio.ws/api/v4/wallet/currency_chains?currency={sym}", timeout=5)
            return {str(c.get("contract_address") or "").lower() for c in (d if isinstance(d, list) else [])} - {""}
    except Exception:  # noqa: BLE001
        return set()
    return None  # MEXC: no public contract list


CG_CACHE = {}


async def cg_get(url):
    for i in range(4):  # free CoinGecko rate-limits bursts: back off and retry
        try:
            return await R.get(url, timeout=8)
        except RuntimeError as e:
            if "429" not in str(e) or i == 3:
                raise
            await asyncio.sleep(3 * (i + 1))


async def coingecko_identity(sym):
    """Top-ranked CoinGecko coin with this exact ticker: (id, {contracts}, price, ambiguous). Cached 1h."""
    hit = CG_CACHE.get(sym)
    if hit and time.time() - hit[0] < 3600:
        return hit[1]
    res = await _cg_identity(sym)
    CG_CACHE[sym] = (time.time(), res)
    return res


async def _cg_identity(sym):
    d = await cg_get(f"https://api.coingecko.com/api/v3/search?query={sym}")
    same = [c for c in d.get("coins", []) if str(c.get("symbol", "")).upper() == sym]
    if not same:
        return None
    ranked = sorted([c for c in same if c.get("market_cap_rank")], key=lambda c: c["market_cap_rank"])
    top = (ranked or same)[0]
    ambiguous = len(ranked) >= 2 and ranked[1]["market_cap_rank"] < ranked[0]["market_cap_rank"] * 5
    c = await cg_get(f"https://api.coingecko.com/api/v3/coins/{top['id']}?localization=false&tickers=false"
                     "&community_data=false&developer_data=false")
    contracts = {str(a).lower() for a in (c.get("platforms") or {}).values() if a}
    price = ((c.get("market_data") or {}).get("current_price") or {}).get("usd")
    return top["id"], contracts, price, ambiguous


async def identity(exchange, sym, prices):
    """{venue: (ok, reason)} for each paper venue that trades the ticker."""
    listing = R.get_details(exchange, sym) if hasattr(R, "get_details") else None
    listing_contracts = {c["address"].lower() for c in (listing or {}).get("contracts", []) if c.get("address")}
    cg = None
    if not listing_contracts:
        try:
            cg = await coingecko_identity(sym)
        except Exception as e:  # noqa: BLE001
            R.log.info("paper cg %s: %s", sym, e)
    ref = listing_contracts or (cg[1] if cg else set())
    out, verified_prices = {}, []
    for v in PAPER_VENUES:
        if not prices.get(v):
            continue
        vc = await venue_contracts(v, sym)
        if vc is None:
            continue  # decided below by price
        if not ref:
            out[v] = (False, "no reference contract to compare (CoinGecko/feed)")
        elif vc & ref:
            out[v] = (True, "contract matches")
            verified_prices.append(prices[v])
        elif cg and cg[3] and not listing_contracts:
            out[v] = (False, "ticker shared by several coins — ambiguous")
        else:
            out[v] = (False, "contract differs — different coin")
    for v in PAPER_VENUES:
        if prices.get(v) and v not in out:  # MEXC: compare price with a verified venue (or CoinGecko)
            anchor = verified_prices[0] if verified_prices else (cg[2] if cg and not cg[3] else None)
            if anchor and abs(prices[v] / anchor - 1) <= 0.10:
                out[v] = (True, "price matches a verified exchange")
            else:
                out[v] = (False, "can't confirm it's the same coin")
    return out


# ------------------------------------------------------------------ one simulated trade
async def simulate(row_id, venue, sym, qty, entry):
    tp, sl, hold, fee = cfg("tp"), cfg("sl"), cfg("hold"), cfg("fee") / 100
    start = time.time()
    reason, exit_px = "time", None
    while time.time() - start < hold:
        await asyncio.sleep(2)
        try:
            _, bids = await book(venue, sym)
        except Exception:  # noqa: BLE001
            continue
        if not bids:
            continue
        best = bids[0][0]
        if best >= entry * (1 + tp / 100):
            reason, exit_px = "take-profit", fill_sell(bids, qty)
            break
        if best <= entry * (1 - sl / 100):
            reason, exit_px = "stop-loss", fill_sell(bids, qty)
            break
    if exit_px is None:
        try:
            _, bids = await book(venue, sym)
            exit_px = fill_sell(bids, qty)
        except Exception:  # noqa: BLE001
            exit_px = None
    if exit_px is None:
        R.DB.execute("UPDATE paper SET status='error', reason='no bids to sell into' WHERE id=?", (row_id,))
        R.DB.commit()
        return None
    cost = qty * entry * (1 + fee)
    got = qty * exit_px * (1 - fee)
    pnl = got - cost
    pct = pnl / cost * 100
    R.DB.execute("UPDATE paper SET status='closed', exit=?, exit_reason=?, pnl_pct=?, pnl_usd=?, held=? WHERE id=?",
                 (exit_px, reason, pct, pnl, time.time() - start, row_id))
    R.DB.commit()
    return venue, pct, pnl, reason, time.time() - start


def _ins(**k):
    cols = ",".join(k)
    cur = R.DB.execute(f"INSERT INTO paper ({cols}) VALUES ({','.join('?' * len(k))})", tuple(k.values()))
    R.DB.commit()
    return cur.lastrowid


async def on_listing(exchange, kind, sym, krw, t_detect):
    """Called right after a listing alert goes out."""
    if not cfg("on"):
        return
    try:
        key = f"paper:{exchange}:{sym}:{kind}"
        if R.is_seen(key):
            return
        R.mark_seen(key)
        size, capp = cfg("size"), cfg("cap")
        books = await asyncio.gather(*(R.safe(book(v, sym)) for v in PAPER_VENUES))
        books = dict(zip(PAPER_VENUES, books))
        lag = time.time() - t_detect
        prices = {v: (b[0][0][0] if b and b[0] else None) for v, b in books.items()}
        if not any(prices.values()):
            _ins(ts=int(time.time()), exchange=exchange, kind=kind, sym=sym, krw=int(krw), venue="-",
                 status="blocked", reason="not on Bitget/MEXC/Gate")
            await R.send(f"📝 PAPER · {exchange} ${sym}: not on Bitget/MEXC/Gate — nothing to simulate")
            return
        ids = await identity(exchange, sym, prices)
        lines = [f"📝 PAPER · {exchange} ${sym} ({'KRW' if krw else 'BTC/USDT'}, {kind}) · "
                 f"${size:.0f}/trade · cap +{capp:.0f}% · book read {lag:.1f}s after detection"]
        tasks = []
        for v in PAPER_VENUES:
            b = books[v]
            base = dict(ts=int(time.time()), exchange=exchange, kind=kind, sym=sym, krw=int(krw), venue=v)
            if not prices.get(v):
                lines.append(f"{v}: not listed")
                continue
            ok, why = ids.get(v, (False, "unchecked"))
            if not ok:
                _ins(**base, status="blocked", reason=why)
                lines.append(f"{v}: 🛑 blocked — {why}")
                continue
            rows = await R.safe(R.candles_1m(v, sym)) or []
            before = [r for r in rows if r[0] <= (t_detect - 60) * 1000]
            if not before:
                _ins(**base, status="blocked", reason="no price history before the news")
                lines.append(f"{v}: 🛑 blocked — no price history before the news")
                continue
            pre = before[-1][2]
            window = [r for r in before if r[0] >= (t_detect - 30 * 60) * 1000]
            ran = (pre / window[0][1] - 1) * 100 if window else 0
            if ran >= capp:
                _ins(**base, status="blocked", reason=f"already +{ran:.1f}% in 30 min before news", pre=pre)
                lines.append(f"{v}: 🛑 skipped — already +{ran:.1f}% before the news")
                continue
            cap_price = pre * (1 + capp / 100)
            qty, avg = fill_buy(b[0], size, cap_price)
            if not qty:
                now_pct = (prices[v] / pre - 1) * 100
                _ins(**base, status="missed", reason=f"price already +{now_pct:.1f}% (over cap)", pre=pre, cap=cap_price)
                lines.append(f"{v}: ⏭ missed — already +{now_pct:.1f}% vs pre-news (cap +{capp:.0f}%)")
                continue
            rid = _ins(**base, status="open", reason=ids[v][1], pre=pre, cap=cap_price, entry=avg, qty=qty)
            lines.append(f"{v}: ✅ would buy @ {R.fmt_price(avg)} ({(avg / pre - 1) * 100:+.1f}% vs pre-news) — {ids[v][1]}")
            tasks.append(simulate(rid, v, sym, qty, avg))
        await R.send("\n".join(lines))
        if tasks:
            res = [r for r in await asyncio.gather(*tasks) if r]
            if res:
                out = [f"📝 PAPER result · {exchange} ${sym}"]
                for v, pct, pnl, why, held in res:
                    out.append(f"{v}: {pct:+.1f}% (${pnl:+.2f}) · {why} after {held:.0f}s")
                await R.send("\n".join(out))
    except Exception as e:  # noqa: BLE001
        R.log.warning("paper %s %s: %s", exchange, sym, e)


# ------------------------------------------------------------------ /paper and /paperset
def summary():
    rows = R.DB.execute("SELECT venue, status, reason, pnl_pct, pnl_usd, krw FROM paper").fetchall()
    if not rows:
        return ("📝 paper trading: no listings simulated yet.\n"
                f"settings: ${cfg('size'):.0f}/trade · cap +{cfg('cap'):.0f}% · TP +{cfg('tp'):.0f}% · "
                f"SL -{cfg('sl'):.0f}% · hold {cfg('hold'):.0f}s · fee {cfg('fee')}%/side · {'ON' if cfg('on') else 'OFF'}")
    out = ["📝 paper trading scoreboard (simulated, no real money)", ""]
    for v in PAPER_VENUES:
        vr = [r for r in rows if r[0] == v]
        closed = [r for r in vr if r[1] == "closed"]
        if not vr:
            continue
        wins = sum(1 for r in closed if r[3] > 0)
        tot = sum(r[4] for r in closed)
        avg = sum(r[3] for r in closed) / len(closed) if closed else 0
        out.append(f"{v}: {len(closed)} trades · {wins} wins · avg {avg:+.1f}% · total ${tot:+.2f} · "
                   f"{sum(1 for r in vr if r[1] == 'missed')} missed · {sum(1 for r in vr if r[1] == 'blocked')} blocked")
    krw = [r for r in rows if r[1] == "closed" and r[5]]
    if krw:
        out.append(f"\nKRW listings only: {len(krw)} trades · total ${sum(r[4] for r in krw):+.2f}")
    reasons = {}
    for r in rows:
        if r[1] == "blocked":
            reasons[r[2]] = reasons.get(r[2], 0) + 1
    if reasons:
        out.append("\nblocked because: " + " · ".join(f"{k} ({n})" for k, n in sorted(reasons.items(), key=lambda x: -x[1])[:4]))
    last = R.DB.execute("SELECT ts, exchange, sym, venue, status, pnl_pct, exit_reason FROM paper "
                        "WHERE status IN ('closed','missed') ORDER BY id DESC LIMIT 8").fetchall()
    if last:
        out.append("\nlast:")
        for ts, ex, sym, v, st, pct, why in last:
            d = R.datetime.fromtimestamp(ts, R.LAGOS).strftime("%d %b %H:%M")
            out.append(f"{d} {ex} ${sym} {v}: " + (f"{pct:+.1f}% ({why})" if st == "closed" else "missed (over cap)"))
    out.append(f"\nsettings: ${cfg('size'):.0f} · cap +{cfg('cap'):.0f}% · TP +{cfg('tp'):.0f}% · SL -{cfg('sl'):.0f}% · "
               f"hold {cfg('hold'):.0f}s · /paperset to change")
    return "\n".join(out)


async def handle_command(text):
    parts = text.split()
    if parts[0] == "/paper":
        await R.send(summary())
        return True
    if parts[0] == "/paperset":
        if len(parts) == 3 and parts[1] in DEFAULTS:
            val = {"on": "1", "off": "0"}.get(parts[2], parts[2])
            try:
                float(val)
            except ValueError:
                await R.send("value must be a number (or on/off)")
                return True
            R.kv_set(f"paper:{parts[1]}", val)
            await R.send(f"paper {parts[1]} → {val}")
        else:
            await R.send("usage: /paperset size|cap|tp|sl|hold|fee NUMBER   or   /paperset on on|off\n"
                         "e.g. /paperset tp 15  ·  /paperset hold 120")
        return True
    return False
