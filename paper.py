"""Paper trading — simulate buying every Korean listing on Bitget, MEXC and Gate. No real orders.

For each listing alert (announcement or new pair):
  1. identity check per exchange: is that exchange's ticker the SAME coin?
     - contract address must match (listing feed contract for Upbit, else CoinGecko's top coin
       for that ticker); MEXC publishes no contracts, so its price must agree with a verified venue
     - any doubt -> blocked, with the reason
  2. skip if it already ran >= cap% in the 30 min before the alert
  3. simulated limit buys of SIZE USDT, one per cap (default +8/+12/+15% over pre-news price), filled by walking the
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
DEFAULTS = {"on": 1, "size": 100.0, "preskip": 25.0, "tp": 12.0, "sl": 6.0, "hold": 180.0, "fee": 0.1,
            "grace": 30.0, "hardsl": 15.0}
DEFAULT_CAPS = "10,20"     # max entry price over pre-news, one simulated order per cap
DEFAULT_DELAYS = "0,30,60"  # seconds after the news to enter: instant vs waiting for the bot spike to cool

R.DB.execute(
    """CREATE TABLE IF NOT EXISTS paper (
        id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER, exchange TEXT, kind TEXT, sym TEXT, krw INTEGER,
        venue TEXT, status TEXT, reason TEXT, pre REAL, cap REAL, entry REAL, qty REAL,
        exit REAL, exit_reason TEXT, pnl_pct REAL, pnl_usd REAL, held REAL)"""
)
for _col in ("cap_pct REAL", "delay_s REAL"):
    try:
        R.DB.execute(f"ALTER TABLE paper ADD COLUMN {_col}")
    except Exception:  # noqa: BLE001
        pass  # already there
R.DB.commit()


def caps():
    raw = R.kv_get("paper:caps") or DEFAULT_CAPS
    try:
        out = sorted({float(x) for x in raw.split(",") if x.strip()})
        return out or [8.0]
    except ValueError:
        return [8.0, 12.0, 15.0]


def delays():
    raw = R.kv_get("paper:delays") or DEFAULT_DELAYS
    try:
        return sorted({float(x) for x in raw.split(",") if x.strip()}) or [0.0]
    except ValueError:
        return [0.0, 30.0, 60.0]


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
    grace, hardsl = cfg("grace"), cfg("hardsl")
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
        # first `grace` seconds: only an emergency stop (the bot spike whipsaws), then the normal stop
        stop = hardsl if time.time() - start < grace else sl
        if best <= entry * (1 - stop / 100):
            reason, exit_px = ("emergency stop" if stop == hardsl else "stop-loss"), fill_sell(bids, qty)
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


async def _entries(exchange, kind, sym, krw, v, pre, delay, t_detect, first_book):
    """Place the simulated orders for one exchange at one entry time; return [(label, coroutine|None, note)]."""
    if delay > 0:
        wait = t_detect + delay - time.time()
        if wait > 0:
            await asyncio.sleep(wait)
        b = await R.safe(book(v, sym))
    else:
        b = first_book
    out = []
    if not b or not b[0]:
        for c in caps():
            out.append((f"{delay:g}s/+{c:g}%", None, "no book"))
        return out
    now_pct = (b[0][0][0] / pre - 1) * 100
    base = dict(ts=int(time.time()), exchange=exchange, kind=kind, sym=sym, krw=int(krw), venue=v, delay_s=delay)
    for c in caps():
        qty, avg = fill_buy(b[0], cfg("size"), pre * (1 + c / 100))
        label = f"{delay:g}s/+{c:g}%"
        if not qty:
            _ins(**base, status="missed", reason=f"price +{now_pct:.1f}% at entry (over cap)", pre=pre,
                 cap=pre * (1 + c / 100), cap_pct=c)
            out.append((label, None, f"⏭ (+{now_pct:.0f}%)"))
            continue
        rid = _ins(**base, status="open", reason="", pre=pre, cap=pre * (1 + c / 100), cap_pct=c, entry=avg, qty=qty)
        out.append((label, simulate(rid, v, sym, qty, avg), f"in {(avg / pre - 1) * 100:+.1f}%"))
    return out


async def _run_venue(exchange, kind, sym, krw, v, pre, t_detect, first_book):
    plans = await asyncio.gather(*(_entries(exchange, kind, sym, krw, v, pre, d, t_detect, first_book)
                                   for d in delays()))
    flat = [x for p in plans for x in p]
    results = await asyncio.gather(*(co for _, co, _ in flat if co))
    it = iter(results)
    parts = []
    for label, co, note in flat:
        if co is None:
            parts.append(f"{label} {note}")
        else:
            r = next(it)
            parts.append(f"{label} {note} → {r[1]:+.1f}% ({r[3]})" if r else f"{label} {note} → error")
    return f"{v}:\n  " + "\n  ".join(parts)


async def on_listing(exchange, kind, sym, krw, t_detect):
    """Called right after a listing alert goes out. Only KRW announcements are simulated (data: BTC/USDT-only
    listings and trading-open entries kept losing)."""
    if not cfg("on") or kind != "announcement" or not krw:
        return
    try:
        key = f"paper:{exchange}:{sym}:{kind}"
        if R.is_seen(key):
            return
        R.mark_seen(key)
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
        head = (f"📝 PAPER · {exchange} ${sym} (KRW announcement) · ${cfg('size'):.0f}/order · "
                f"entries {', '.join(f'{d:g}s' for d in delays())} × caps {', '.join(f'+{c:g}%' for c in caps())} · "
                f"book read {lag:.1f}s after news")
        lines, jobs = [head], []
        for v in PAPER_VENUES:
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
            if ran >= cfg("preskip"):
                _ins(**base, status="blocked", reason=f"already +{ran:.1f}% in 30 min before news", pre=pre)
                lines.append(f"{v}: 🛑 skipped — already +{ran:.1f}% before the news")
                continue
            lines.append(f"{v}: ✅ {why} · now {(prices[v] / pre - 1) * 100:+.1f}% vs pre-news"
                         + (f" (ran +{ran:.1f}% in the 30 min before)" if ran >= 5 else ""))
            jobs.append(_run_venue(exchange, kind, sym, krw, v, pre, t_detect, books[v]))
        await R.send("\n".join(lines))
        if jobs:
            res = await asyncio.gather(*jobs)
            await R.send(f"📝 PAPER result · {exchange} ${sym} (entry delay / cap → result)\n" + "\n".join(res))
    except Exception as e:  # noqa: BLE001
        R.log.warning("paper %s %s: %s", exchange, sym, e)


# ------------------------------------------------------------------ /paper and /paperset
def _line(label, rs):
    closed = [r for r in rs if r["status"] == "closed"]
    missed = sum(1 for r in rs if r["status"] == "missed")
    if not closed and not missed:
        return None
    wins = sum(1 for r in closed if r["pnl_pct"] > 0)
    tot = sum(r["pnl_usd"] for r in closed)
    avg = sum(r["pnl_pct"] for r in closed) / len(closed) if closed else 0
    return f"{label}: {len(closed)} trades · {wins} wins · avg {avg:+.1f}% · ${tot:+.2f} · {missed} missed"


def summary():
    cur = R.DB.execute("SELECT venue, status, reason, pnl_pct, pnl_usd, krw, kind, cap_pct, delay_s FROM paper")
    cols = [c[0] for c in cur.description]
    rows = [dict(zip(cols, r)) for r in cur.fetchall()]
    settings = (f"settings: ${cfg('size'):.0f}/order · entries {', '.join(f'{d:g}s' for d in delays())} · "
                f"caps {', '.join(f'+{c:g}%' for c in caps())} · TP +{cfg('tp'):g}% · SL -{cfg('sl'):g}% "
                f"(only -{cfg('hardsl'):g}% in first {cfg('grace'):g}s) · hold {cfg('hold'):g}s · "
                f"skip if pre-ran ≥{cfg('preskip'):g}% · KRW announcements only · {'ON' if cfg('on') else 'OFF'}")
    if not rows:
        return "📝 paper trading: no listings simulated yet.\n" + settings
    out = ["📝 paper trading scoreboard (simulated, no real money)", "", "📣 KRW ANNOUNCEMENTS — by entry delay / cap"]
    new = [r for r in rows if r["kind"] == "announcement" and r["delay_s"] is not None and r["krw"]]
    combos = sorted({(r["delay_s"], r["cap_pct"]) for r in new if r["cap_pct"] is not None})
    best = None
    for d, c in combos:
        for v in PAPER_VENUES:
            rs = [r for r in new if r["delay_s"] == d and r["cap_pct"] == c and r["venue"] == v]
            ln = _line(f"{d:g}s / +{c:g}% · {v}", rs)
            if ln:
                out.append(ln)
                tot = sum(r["pnl_usd"] for r in rs if r["status"] == "closed")
                if best is None or tot > best[0]:
                    best = (tot, f"{d:g}s / +{c:g}% on {v}")
    if best and len(combos) > 1:
        out.append(f"\n🏆 best so far: {best[1]} (${best[0]:+.2f})")
    old = [r for r in rows if r["delay_s"] is None and r["status"] in ("closed", "missed")]
    if old:
        out.append("\nbefore this version (instant entry, BTC/USDT + trading-open included):")
        for kind in ("announcement", "pair opened"):
            ln = _line(f"  {kind}", [r for r in old if r["kind"] == kind])
            if ln:
                out.append(ln)
    reasons = {}
    for r in rows:
        if r["status"] == "blocked":
            reasons[r["reason"]] = reasons.get(r["reason"], 0) + 1
    if reasons:
        out.append("\nblocked because: " + " · ".join(f"{k} ({n})" for k, n in sorted(reasons.items(), key=lambda x: -x[1])[:4]))
    out.append("\n" + settings)
    return "\n".join(out)


async def handle_command(text):
    parts = text.split()
    if parts[0] == "/paper":
        await R.send(summary())
        return True
    if parts[0] == "/paperset":
        if len(parts) == 3 and parts[1] == "delays":
            try:
                vals = sorted({float(x) for x in parts[2].split(",")})
                assert vals and all(0 <= x <= 600 for x in vals)
            except (ValueError, AssertionError):
                await R.send("delays must be seconds like 0,30,60")
                return True
            R.kv_set("paper:delays", ",".join(f"{x:g}" for x in vals))
            await R.send(f"paper entry delays → {', '.join(f'{x:g}s' for x in vals)}")
        elif len(parts) == 3 and parts[1] == "caps":
            try:
                vals = sorted({float(x) for x in parts[2].split(",")})
                assert vals and all(0 < x <= 50 for x in vals)
            except (ValueError, AssertionError):
                await R.send("caps must be numbers like 8,12,15")
                return True
            R.kv_set("paper:caps", ",".join(f"{x:g}" for x in vals))
            await R.send(f"paper caps → {', '.join(f'+{x:g}%' for x in vals)}")
        elif len(parts) == 3 and parts[1] in DEFAULTS:
            val = {"on": "1", "off": "0"}.get(parts[2], parts[2])
            try:
                float(val)
            except ValueError:
                await R.send("value must be a number (or on/off)")
                return True
            R.kv_set(f"paper:{parts[1]}", val)
            await R.send(f"paper {parts[1]} → {val}")
        else:
            await R.send("usage: /paperset caps 10,20 · /paperset delays 0,30,60 · /paperset size|tp|sl|hold|preskip|grace|hardsl|fee NUMBER · "
                         "/paperset on on|off\ne.g. /paperset tp 15  ·  /paperset caps 10,15,20")
        return True
    return False
