"""
Reads public Telegram channels (Upbit's official @upbit_news, @BWEnews) through a
normal Telegram user login, and turns listing posts into radar alerts.

Bots can't read channels they aren't admins of, so this uses a Telegram *user*
session created once with tg_login.py. Use a spare Telegram account if you can.
"""

import os
import re

SESSION_PATH = os.path.join(os.environ.get("DATA_DIR", os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")), "tg_user")
CHANNELS = [c.strip().lstrip("@") for c in os.environ.get("TG_CHANNELS", "upbit_news,BWEnews").split(",") if c.strip()]

LISTING_WORDS = (
    "신규 거래지원", "신규거래지원", "디지털 자산 추가", "마켓 추가", "원화 마켓 추가",
    "upbit listing", "bithumb listing", "market support for", "new listing",
)
SKIP_WORDS = ("종료", "delist", "유의", "caution", "warning", "이벤트", "event", "airdrop", "에어드랍", "연기", "postpone")


def which_exchange(text):
    t = text.lower()
    if "upbit" in t or "업비트" in t:
        return "Upbit"
    if "bithumb" in t or "빗썸" in t:
        return "Bithumb"
    return None


def parse_post(channel, text):
    """-> (exchange, title, url) or None"""
    if not text:
        return None
    low = text.lower()
    if not any(w in low for w in LISTING_WORDS):
        return None
    first = text.strip().splitlines()[0][:200]
    if any(w in first.lower() for w in SKIP_WORDS):
        return None
    ex = which_exchange(text) or ("Upbit" if channel.lower() == "upbit_news" else None)
    if not ex:
        return None
    m = re.search(r"https?://\S+", text)
    return ex, first, (m.group(0) if m else "")


def configured():
    return bool(os.environ.get("TG_API_ID") and os.environ.get("TG_API_HASH") and os.path.exists(SESSION_PATH + ".session"))


async def run(alert, symbols_in, is_krw_title, source, send):
    """Long-running task. `source` is a radar Source for /status health."""
    if not configured():
        source.last_error = "not set up (run tg_login.py once)"
        return
    from telethon import TelegramClient, events  # imported lazily

    client = TelegramClient(SESSION_PATH, int(os.environ["TG_API_ID"]), os.environ["TG_API_HASH"])
    await client.connect()
    if not await client.is_user_authorized():
        source.last_error = "telegram login expired — run tg_login.py again"
        await send("⚠️ Telegram channel reader: login expired. run tg_login.py again on the server.")
        return

    @client.on(events.NewMessage(chats=CHANNELS))
    async def handler(event):  # noqa: ANN001
        source.ok()
        chat = getattr(event.chat, "username", "") or ""
        parsed = parse_post(chat, event.raw_text or "")
        if not parsed:
            return
        ex, title, url = parsed
        for sym in symbols_in(title) or symbols_in(event.raw_text or ""):
            await alert(ex, "telegram", sym, f"{title}\n(via @{chat})", url, is_krw_title(event.raw_text or ""))

    source.ok()
    await client.run_until_disconnected()
