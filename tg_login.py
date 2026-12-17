"""
One-time Telegram login for the channel reader.

Run on the server:
    sudo /opt/listing-radar/venv/bin/python /opt/listing-radar/tg_login.py

You'll be asked for: api_id + api_hash (from my.telegram.org), your phone number,
and the login code Telegram sends you. Everything is typed here on the server only.
"""

import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from tg_listener import SESSION_PATH  # noqa: E402

APP = os.path.dirname(os.path.abspath(__file__))
ENV = os.path.join(APP, ".env")


def save_env(key, value):
    lines = []
    if os.path.exists(ENV):
        with open(ENV) as f:
            lines = [ln for ln in f.read().splitlines() if not ln.startswith(key + "=")]
    lines.append(f"{key}={value}")
    with open(ENV, "w") as f:
        f.write("\n".join(lines) + "\n")
    os.chmod(ENV, 0o600)


async def main():
    from telethon import TelegramClient

    api_id = input("api_id (numbers): ").strip()
    api_hash = input("api_hash: ").strip()
    os.makedirs(os.path.dirname(SESSION_PATH), exist_ok=True)
    client = TelegramClient(SESSION_PATH, int(api_id), api_hash)
    await client.start()  # asks for phone + code (+ 2FA password if you have one)
    me = await client.get_me()
    await client.disconnect()
    save_env("TG_API_ID", api_id)
    save_env("TG_API_HASH", api_hash)
    os.chmod(SESSION_PATH + ".session", 0o600)
    print(f"\n✅ logged in as {me.first_name}. restarting the radar…")
    os.system("systemctl restart listing-radar")


if __name__ == "__main__":
    asyncio.run(main())
