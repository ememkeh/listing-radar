"""
On-chain pre-listing watcher + watchlist.

Watches Upbit / Bithumb wallets for tokens they have never held and don't list yet.
Filters (in order):
  1. spammy names dropped (urls, "claim", "visit"...)
  2. token already listed on that exchange -> ignored
  3. must be a real token on CoinGecko (contract match) -> kills fakes/spam
  4. scored: exchange sending it OUT (test withdrawal) or 2+ transfers = STRONG,
     single meaningful deposit = WEAK, dust = ignored
  5. watchlist tokens (yours + automatic) are boosted to VERY STRONG

EVM chains use Blockscout's free public API (no key). Solana needs a free Helius key (/setkey helius ...).
"""

import asyncio
import json
import os
import re
import time

import radar as R

BLOCKSCOUT = {
    "ethereum": ("https://eth.blockscout.com/api", "ethereum"),
    "base": ("https://base.blockscout.com/api", "base"),
    "arbitrum": ("https://arbitrum.blockscout.com/api", "arbitrum-one"),
    "optimism": ("https://optimism.blockscout.com/api", "optimistic-ethereum"),
    "polygon": ("https://polygon.blockscout.com/api", "polygon-pos"),
}
SPAM_RE = re.compile(r"(https?:|www\.|\.com|\.io|\.xyz|\.org|claim|visit|reward|airdrop|voucher|bonus|t\.me|\$)", re.I)
MIN_DEPOSIT_USD = float(os.environ.get("MIN_DEPOSIT_USD", "100"))
MIN_TOKEN_VOL_USD = float(os.environ.get("MIN_TOKEN_VOL_USD", "50000"))  # real tokens trade at least this/day
WALLET_FILE = os.path.join(R.APP_DIR, "wallets.json")

R.DB.executescript(
    """
    CREATE TABLE IF NOT EXISTS wallets (exchange TEXT, chain TEXT, address TEXT, label TEXT,
                                        PRIMARY KEY (chain, address));
    CREATE TABLE IF NOT EXISTS watch (sym TEXT PRIMARY KEY, reason TEXT, ts INTEGER, expires INTEGER);
    CREATE TABLE IF NOT EXISTS chain_hits (exchange TEXT, chain TEXT, contract TEXT, ts INTEGER, direction TEXT, usd REAL);
    """
)
R.DB.commit()

SRC = R.Source("On-chain wallets")
CHAIN_HEALTH = {}  # chain -> (ok_count, err_count, last_error)
ETHERSCAN_IDS = {"ethereum": 1, "arbitrum": 42161, "polygon": 137}  # chains on Etherscan's free tier
R.SOURCES[SRC.name] = SRC
CG_CACHE = {}


# ------------------------------------------------------------------ wallets
def load_default_wallets():
    if not os.path.exists(WALLET_FILE):
        return
    with open(WALLET_FILE) as f:
        data = json.load(f)
    for w in data:
        R.DB.execute(
            "INSERT OR IGNORE INTO wallets (exchange, chain, address, label) VALUES (?,?,?,?)",
            (w["exchange"], w["chain"], w["address"].lower() if w["chain"] != "solana" else w["address"], w.get("label", "")),
        )
    R.DB.commit()


def wallets():
    return R.DB.execute("SELECT exchange, chain, address, label FROM wallets").fetchall()


# ------------------------------------------------------------------ watchlist
def watch_add(sym, reason, days=None):
    exp = int(time.time() + days * 86400) if days else 0
    old = R.DB.execute("SELECT reason, expires FROM watch WHERE sym=?", (sym,)).fetchone()
    if old and old[1] == 0 and days:  # never overwrite a manual pick with an auto one
        return
    R.DB.execute("INSERT OR REPLACE INTO watch (sym, reason, ts, expires) VALUES (?,?,?,?)", (sym, reason, int(time.time()), exp))
    R.DB.commit()


def watch_reason(sym, exchange):
    row = R.DB.execute("SELECT reason, expires FROM watch WHERE sym=?", (sym,)).fetchone()
    if row and (row[1] == 0 or row[1] > time.time()):
        return row[0]
    if exchange == "Upbit" and sym in R.LISTED["Bithumb"] and sym not in R.LISTED["Upbit"]:
        return "already on Bithumb, not on Upbit (bridge pattern)"
    return None


def watchlist_text():
    rows = R.DB.execute(
        "SELECT sym, reason, expires FROM watch WHERE expires=0 OR expires>? ORDER BY expires=0 DESC, ts DESC LIMIT 40",
        (time.time(),),
    ).fetchall()
    bridge = sorted(R.LISTED["Bithumb"] - R.LISTED["Upbit"])
    lines = ["👀 watchlist", ""]
    manual = [r for r in rows if r[2] == 0]
    auto = [r for r in rows if r[2] != 0]
    lines.append("your picks: " + (", ".join(f"${r[0]}" for r in manual) if manual else "none — add with /watch TOKEN"))
    if auto:
        lines += ["", "auto (new big listings / trending):"] + [f"${s} — {why}" for s, why, _ in auto[:20]]
    lines += ["", f"bridge (on Bithumb, not Upbit): {len(bridge)} tokens"]
    return "\n".join(lines)


async def watchlist_loop():
    """Automatic watchlist: fresh Binance / Bitget spot listings + CoinGecko trending."""
    known = {"binance": None, "bitget": None}
    while True:
        try:
            d = await R.get("https://api.binance.com/api/v3/exchangeInfo?permissions=SPOT", timeout=15)
            syms = {s["baseAsset"] for s in d.get("symbols", []) if s.get("status") == "TRADING"}
            if known["binance"] is not None:
                for s in syms - known["binance"]:
                    watch_add(s, "new Binance spot listing", days=30)
            known["binance"] = syms
        except Exception as e:  # noqa: BLE001
            R.log.info("watchlist binance: %s", e)
        try:
            d = await R.get("https://api.bitget.com/api/v2/spot/public/symbols", timeout=15)
            syms = {s["baseCoin"] for s in d.get("data", []) if s.get("status") == "online"}
            if known["bitget"] is not None:
                for s in syms - known["bitget"]:
                    watch_add(s, "new Bitget spot listing", days=21)
            known["bitget"] = syms
        except Exception as e:  # noqa: BLE001
            R.log.info("watchlist bitget: %s", e)
        try:
            d = await R.get("https://api.coingecko.com/api/v3/search/trending", timeout=15)
            for c in d.get("coins", []):
                sym = str(c.get("item", {}).get("symbol", "")).upper()
                if sym:
                    watch_add(sym, "trending on CoinGecko", days=3)
        except Exception as e:  # noqa: BLE001
            R.log.info("watchlist trending: %s", e)
        await asyncio.sleep(900)


# ------------------------------------------------------------------ token checks
async def coingecko_token(platform, contract):
    """Real-token check: CoinGecko knows this exact contract. Returns (symbol, name) or None."""
    k = (platform, contract.lower())
    if k in CG_CACHE:
        return CG_CACHE[k]
    out = None
    for attempt in range(3):
        try:
            d = await R.get(f"https://api.coingecko.com/api/v3/coins/{platform}/contract/{contract}", timeout=10)
            if isinstance(d, dict) and d.get("symbol"):
                md = d.get("market_data") or {}
                price = (md.get("current_price") or {}).get("usd")
                vol = (md.get("total_volume") or {}).get("usd") or 0
                out = (d["symbol"].upper(), d.get("name", ""), price, vol)
            break
        except RuntimeError as e:
            if "429" in str(e):
                await asyncio.sleep(20 * (attempt + 1))
                continue
            if "404" in str(e):
                break
            break
        except Exception:  # noqa: BLE001
            break
    CG_CACHE[k] = out
    return out


def recent_hits(exchange, chain, contract, hours=24):
    since = int(time.time() - hours * 3600)
    return R.DB.execute(
        "SELECT direction, usd FROM chain_hits WHERE exchange=? AND chain=? AND contract=? AND ts>?",
        (exchange, chain, contract, since),
    ).fetchall()


async def evaluate(exchange, chain, platform, wallet_label, contract, raw_symbol, direction, amount, tx_url):
    """One never-seen-before token movement at an exchange wallet."""
    if SPAM_RE.search(raw_symbol or ""):
        return
    if (raw_symbol or "").upper() in R.LISTED.get(exchange, set()):
        return
    real = await coingecko_token(platform, contract)
    if not real:
        R.log.info("chain: %s %s %s not on CoinGecko — dropped", exchange, chain, raw_symbol)
        return
    sym, name, cg_price, cg_vol = real
    if sym in R.LISTED.get(exchange, set()):
        return
    if R.norm_name(name) in R.LISTED_NAMES.get(exchange, set()):
        R.log.info("chain: %s (%s) already listed on %s under another ticker — dropped", sym, name, exchange)
        return
    if SPAM_RE.search(name or "") or SPAM_RE.search(sym):
        R.log.info("chain: %s spam name %r — dropped", sym, name)
        return  # e.g. 'DexData.org' — airdropped phishing ads
    why_early = watch_reason(sym, exchange)
    if not why_early and (cg_vol or 0) < MIN_TOKEN_VOL_USD:
        R.log.info("chain: %s 24h volume $%s < $%s — dropped", sym, cg_vol, MIN_TOKEN_VOL_USD)
        return  # nobody trades it -> not a listing candidate
    price = cg_price  # CoinGecko price is tied to this exact contract; venue tickers can be other coins
    if not price:
        for _, fn in R.VENUES:
            price = await R.safe(fn(sym))
            if price:
                break
    usd = (amount or 0) * price if price else None
    R.DB.execute(
        "INSERT INTO chain_hits (exchange, chain, contract, ts, direction, usd) VALUES (?,?,?,?,?,?)",
        (exchange, chain, contract.lower(), int(time.time()), direction, usd or 0),
    )
    R.DB.commit()
    hits = recent_hits(exchange, chain, contract.lower())
    outs = sum(1 for d, _ in hits if d == "out")
    if direction == "in" and (usd or 0) < MIN_DEPOSIT_USD and len(hits) < 2 and not why_early:
        return  # dust / tiny user deposit
    why = watch_reason(sym, exchange)
    strong = outs > 0 or len(hits) >= 2
    if why and (strong or direction == "in"):
        level, tag = "🔴🔴 VERY STRONG", "chain_vstrong"
    elif strong:
        level, tag = "🔴 STRONG", "chain_strong"
    else:
        level, tag = "🟡 WEAK", "chain_weak"
    what = "exchange SENT it out (test withdrawal)" if direction == "out" else "token arrived in exchange wallet"
    usd_txt = f" (~${usd:,.0f})" if usd else ""
    title = (
        f"{level} pre-listing signal — {name} on {chain}\n"
        f"{what}{usd_txt} · wallet: {wallet_label}\n"
        f"transfers in 24h: {len(hits)} (outgoing: {outs})"
        + (f"\n👀 on watchlist: {why}" if why else "")
    )
    await R.alert(exchange, tag, sym, title, tx_url, True, ref_price=cg_price)


# ------------------------------------------------------------------ Base via public RPC (no explorer needed)
BASE_RPCS = [u for u in os.environ.get("BASE_RPCS", "").split(",") if u] or [
    "https://base-rpc.publicnode.com",
    "https://mainnet.base.org",
    "https://base.llamarpc.com",
    "https://1rpc.io/base",
    "https://base.drpc.org",
]
BASE_EVERY = int(os.environ.get("BASE_EVERY", "120"))  # seconds between Base checks
_rpc_i = [0]
_base_next = [0.0]
TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
TOKEN_META = {}


async def _rpc_once(url, method, params):
    async with R.SESSION.post(url, json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
                              timeout=R.aiohttp.ClientTimeout(total=15)) as r:
        if r.status >= 400:
            raise RuntimeError(f"HTTP {r.status}")
        d = await r.json(content_type=None)
    if d.get("error"):
        raise RuntimeError(str(d["error"])[:80])
    return d["result"]


async def rpc(method, params):
    """Try each public Base node in turn; stick with whichever works."""
    last = ""
    for _ in range(len(BASE_RPCS)):
        url = BASE_RPCS[_rpc_i[0] % len(BASE_RPCS)]
        try:
            return await _rpc_once(url, method, params)
        except Exception as e:  # noqa: BLE001
            last = f"{url.split('//')[1].split('/')[0]}: {e}"
            _rpc_i[0] += 1
            await asyncio.sleep(0.5)
    raise RuntimeError(f"all base nodes failed ({last})")


def _decode_str(hexdata):
    b = bytes.fromhex(hexdata[2:]) if hexdata and len(hexdata) > 2 else b""
    if len(b) >= 64:
        ln = int.from_bytes(b[32:64], "big")
        return b[64:64 + ln].decode(errors="ignore").strip("\x00")
    return b.rstrip(b"\x00").decode(errors="ignore")


async def token_meta(contract):
    if contract in TOKEN_META:
        return TOKEN_META[contract]
    sym, dec = "", 18
    try:
        sym = _decode_str(await rpc("eth_call", [{"to": contract, "data": "0x95d89b41"}, "latest"]))
        dec = int(await rpc("eth_call", [{"to": contract, "data": "0x313ce567"}, "latest"]), 16)
    except Exception:  # noqa: BLE001
        pass
    TOKEN_META[contract] = (sym, dec)
    return sym, dec


async def poll_base(base_wallets):
    """One getLogs call for incoming + one for outgoing transfers across all Base wallets."""
    latest = int(await rpc("eth_blockNumber", []), 16)
    last = int(R.kv_get("base_last_block", "0"))
    if not last:
        R.kv_set("base_seed_until", int(time.time() + 6 * 3600))  # first 6h: just learn what they hold
        last = latest - 30
    frm = max(last + 1, latest - 600)  # never let a backlog grow past ~20 min
    if frm > latest:
        return
    by_addr = {a: (ex, label) for ex, a, label in base_wallets}
    padded = ["0x" + "0" * 24 + a[2:] for a in by_addr]
    groups = [padded[i:i + 5] for i in range(0, len(padded), 5)]  # free nodes dislike long filters
    seeding = time.time() < int(R.kv_get("base_seed_until", "0"))
    STEP = 100  # free nodes reject wide block ranges (-32602)
    for start in range(frm, latest + 1, STEP):
        end = min(start + STEP - 1, latest)
        for grp in groups:
            for direction, topics in (("in", [TRANSFER_TOPIC, None, grp]), ("out", [TRANSFER_TOPIC, grp])):
                logs = await rpc("eth_getLogs", [{"fromBlock": hex(start), "toBlock": hex(end), "topics": topics}])
                for lg in logs or []:
                    if len(lg.get("topics", [])) < 3:
                        continue  # not an ERC-20 transfer
                    contract = lg["address"].lower()
                    wallet = ("0x" + lg["topics"][2 if direction == "in" else 1][-40:]).lower()
                    if wallet not in by_addr:
                        continue
                    exchange, label = by_addr[wallet]
                    key = f"held:{exchange}:base:{contract}"
                    if R.is_seen(key):
                        continue
                    R.mark_seen(key)
                    if seeding:
                        continue
                    sym, dec = await token_meta(contract)
                    try:
                        amount = int(lg.get("data", "0x0"), 16) / (10 ** dec)
                    except ValueError:
                        amount = 0
                    await evaluate(exchange, "base", "base", label, contract, sym, direction, amount,
                                   f"https://basescan.org/tx/{lg.get('transactionHash', '')}")
        R.kv_set("base_last_block", end)  # save progress chunk by chunk


# ------------------------------------------------------------------ chain pollers
async def poll_evm(exchange, chain, address, label):
    api, platform = BLOCKSCOUT[chain]
    q = f"module=account&action=tokentx&address={address}&page=1&offset=50&sort=desc"
    eskey = R.kv_get("key:etherscan")
    if eskey and chain in ETHERSCAN_IDS:
        d = await R.get(f"https://api.etherscan.io/v2/api?chainid={ETHERSCAN_IDS[chain]}&{q}&apikey={eskey}", timeout=15)
    else:
        d = await R.get(f"{api}?{q}", timeout=15)
    rows = d.get("result") if isinstance(d, dict) else None
    if isinstance(rows, str) or (isinstance(d, dict) and d.get("message") == "No transactions found"):
        rows = [] if "No transactions" in str(d.get("message", "")) else rows
    if not isinstance(rows, list):
        raise RuntimeError(f"{chain}: {str(d.get('result') or d)[:80]}")
    name = f"chain:{chain}:{address}"
    seeded = R.source_seeded(name)
    for t in rows:
        contract = str(t.get("contractAddress", "")).lower()
        if not contract:
            continue
        key = f"held:{exchange}:{chain}:{contract}"
        if R.is_seen(key):
            continue
        R.mark_seen(key)
        if not seeded:
            continue
        direction = "out" if str(t.get("from", "")).lower() == address else "in"
        try:
            amount = int(t.get("value", 0)) / (10 ** int(t.get("tokenDecimal") or 18))
        except (ValueError, TypeError):
            amount = 0
        tx = f"{api.replace('/api', '')}/tx/{t.get('hash', '')}"
        await evaluate(exchange, chain, platform, label, contract, t.get("tokenSymbol", ""), direction, amount, tx)
    R.set_seeded(name)


async def poll_solana(exchange, address, label, key):
    d = await R.get(f"https://api.helius.xyz/v0/addresses/{address}/transactions?api-key={key}&limit=25", timeout=15)
    if not isinstance(d, list):
        raise RuntimeError("solana: bad response")
    name = f"chain:solana:{address}"
    seeded = R.source_seeded(name)
    for tx in d:
        for t in tx.get("tokenTransfers") or []:
            mint = t.get("mint")
            if not mint:
                continue
            k = f"held:{exchange}:solana:{mint}"
            if R.is_seen(k):
                continue
            R.mark_seen(k)
            if not seeded:
                continue
            direction = "out" if t.get("fromUserAccount") == address else "in"
            await evaluate(exchange, "solana", "solana", label, mint, "", direction,
                           float(t.get("tokenAmount") or 0), f"https://solscan.io/tx/{tx.get('signature', '')}")
    R.set_seeded(name)


async def wallet_loop():
    load_default_wallets()
    while True:
        ws = wallets()
        if not ws:
            SRC.last_error = "no wallets yet — add with /addwallet"
            await asyncio.sleep(30)
            continue
        helius = R.kv_get("key:helius")
        ok = errors = 0
        start = time.time()
        base_ws = [(e, a, l) for e, c, a, l in ws if c == "base"]
        if base_ws and time.time() >= _base_next[0]:
            _base_next[0] = time.time() + BASE_EVERY
            try:
                await poll_base(base_ws)
                ok += 1
                h = CHAIN_HEALTH.get("base", [0, 0, ""])
                CHAIN_HEALTH["base"] = [h[0] + 1, 0, ""]
            except Exception as e:  # noqa: BLE001
                errors += 1
                h = CHAIN_HEALTH.get("base", [0, 0, ""])
                CHAIN_HEALTH["base"] = [h[0], h[1] + 1, str(e)[:60]]
        for exchange, chain, address, label in ws:
            if chain == "base":
                continue
            try:
                if chain == "solana":
                    if not helius:
                        continue
                    await poll_solana(exchange, address, label, helius)
                elif chain in BLOCKSCOUT:
                    await poll_evm(exchange, chain, address, label)
                ok += 1
                h = CHAIN_HEALTH.get(chain, [0, 0, ""])
                CHAIN_HEALTH[chain] = [h[0] + 1, 0, h[2]]
            except Exception as e:  # noqa: BLE001
                errors += 1
                SRC.last_error = f"{chain} {label}: {str(e)[:100]}"
                h = CHAIN_HEALTH.get(chain, [0, 0, ""])
                CHAIN_HEALTH[chain] = [h[0], h[1] + 1, str(e)[:60]]
            await asyncio.sleep(0.8)  # stay polite with free APIs
        if ok:
            SRC.ok()
        elif errors:
            SRC.fail(RuntimeError(SRC.last_error))
        await asyncio.sleep(max(5, 45 - (time.time() - start)))


# ------------------------------------------------------------------ telegram commands
async def handle_command(text, raw, chat_id, msg_id):
    """Returns True if handled."""
    parts = raw.strip().split()
    cmd = parts[0].lower().split("@")[0] if parts else ""
    if cmd == "/watch" and len(parts) >= 2:
        sym = parts[1].upper().lstrip("$")
        watch_add(sym, "your pick" + (": " + " ".join(parts[2:]) if len(parts) > 2 else ""))
        await R.send(f"👀 watching ${sym}. any deposit of it into Upbit/Bithumb wallets = 🔴🔴 alert.")
        return True
    if cmd == "/unwatch" and len(parts) >= 2:
        sym = parts[1].upper().lstrip("$")
        R.DB.execute("DELETE FROM watch WHERE sym=?", (sym,))
        R.DB.commit()
        await R.send(f"removed ${sym}")
        return True
    if cmd == "/watchlist":
        await R.send(watchlist_text())
        return True
    if cmd == "/wallets":
        ws = wallets()
        lines = [f"{len(ws)} exchange wallets watched", ""] + [f"{e} · {c} · {l or a[:10]}" for e, c, a, l in ws[:40]]
        lines.append("\nhelius (solana): " + ("✅ set" if R.kv_get("key:helius") else "❌ not set — /setkey helius YOURKEY"))
        lines.append("etherscan (eth/arbitrum backup): " + ("✅ set" if R.kv_get("key:etherscan") else "optional — /setkey etherscan YOURKEY"))
        lines.append("")
        for ch, (okc, errc, last) in sorted(CHAIN_HEALTH.items()):
            lines.append(f"{'✅' if errc == 0 else '⚠️'} {ch}: " + ("ok" if errc == 0 else f"failing ({last})"))
        await R.send("\n".join(lines))
        return True
    if cmd == "/addwallet" and len(parts) >= 4:
        ex = parts[1].capitalize()
        chain = parts[2].lower()
        addr = parts[3] if chain == "solana" else parts[3].lower()
        label = " ".join(parts[4:]) or f"{ex} {chain}"
        if ex not in ("Upbit", "Bithumb") or (chain not in BLOCKSCOUT and chain != "solana"):
            await R.send("usage: /addwallet Upbit|Bithumb ethereum|base|arbitrum|optimism|polygon|solana ADDRESS [label]")
            return True
        R.DB.execute("INSERT OR REPLACE INTO wallets VALUES (?,?,?,?)", (ex, chain, addr, label))
        R.DB.commit()
        await R.send(f"added {ex} {chain} wallet: {label}")
        return True
    if cmd == "/setkey" and len(parts) >= 3:
        name = parts[1].lower()
        if name not in ("helius", "etherscan", "cryptolisting"):
            await R.send("usage: /setkey helius|etherscan|cryptolisting YOURKEY")
            return True
        R.kv_set("key:" + name, parts[2].strip())
        try:
            await R.tg("deleteMessage", chat_id=chat_id, message_id=msg_id)
        except Exception:  # noqa: BLE001
            pass
        await R.send(f"🔑 {name} key saved (and your message deleted from this chat).")
        return True
    return False


HELP = (
    "\n\non-chain + watchlist:\n"
    "/watch TOKEN — boost a token you see teasing on X\n"
    "/unwatch TOKEN · /watchlist\n"
    "/wallets — exchange wallets being watched\n"
    "/addwallet Upbit|Bithumb CHAIN ADDRESS [label]\n"
    "/setkey helius KEY — enables Solana watching\n"
    "/setkey etherscan KEY — backup for Ethereum/Arbitrum\n"
    "/setkey cryptolisting KEY — real-time Upbit/Bithumb announcement feed"
)
