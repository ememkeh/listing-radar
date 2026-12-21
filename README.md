# listing-radar

Telegram alerts for new Upbit / Bithumb listings. Alert only — it never trades.

Watches:
- Upbit notice board + Upbit market list
- Bithumb notice board + Bithumb market list

Each alert shows:
- whether the token is buyable on Bitget / Bybit / MEXC
- Bitget ask depth within +2%
- KRW market or BTC/USDT only
- Upbit listings: the token's markets, network and contract address (tap to copy), from the cryptolisting feed. If those details arrive after the alert, they come as a reply to it.

It then logs the price at +5 / +15 / +60 min. Check the results with `/stats`.

## install (Ubuntu server)

```
curl -fsSL https://raw.githubusercontent.com/ememkeh/listing-radar/main/install.sh | sudo bash
```

Paste the BotFather token when asked, then send `/start` to your bot.

## commands

| command | what it does |
|---|---|
| `/status` | checks that all 4 watchers are alive |
| `/stats` | shows how past alerts performed |
| `/test` | sends a sample alert |
