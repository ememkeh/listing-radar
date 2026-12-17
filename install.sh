#!/usr/bin/env bash
# listing-radar installer for Ubuntu 22.04/24.04
# usage:  curl -fsSL https://raw.githubusercontent.com/ememkeh/listing-radar/main/install.sh | sudo bash
set -euo pipefail

REPO="${REPO:-https://github.com/ememkeh/listing-radar.git}"
APP=/opt/listing-radar

echo "==> installing packages"
apt-get update -y -qq
DEBIAN_FRONTEND=noninteractive apt-get install -y -qq git python3-venv python3-pip >/dev/null

echo "==> fetching code"
if [ -d "$APP/.git" ]; then
  git -C "$APP" pull -q
else
  git clone -q "$REPO" "$APP"
fi

echo "==> python environment"
python3 -m venv "$APP/venv"
"$APP/venv/bin/pip" install -q --upgrade pip
"$APP/venv/bin/pip" install -q -r "$APP/requirements.txt"

if [ -n "${TELEGRAM_BOT_TOKEN:-}" ]; then
  printf 'TELEGRAM_BOT_TOKEN=%s\n' "$TELEGRAM_BOT_TOKEN" > "$APP/.env"
  chmod 600 "$APP/.env"
elif [ ! -s "$APP/.env" ]; then
  echo
  echo "Paste your Telegram bot token from @BotFather, then press Enter."
  echo "(nothing will show while you paste — that's normal)"
  read -rs TOKEN </dev/tty
  echo
  printf 'TELEGRAM_BOT_TOKEN=%s\n' "$TOKEN" > "$APP/.env"
  chmod 600 "$APP/.env"
fi

echo "==> service"
cat > /etc/systemd/system/listing-radar.service <<EOF
[Unit]
Description=listing-radar (Upbit/Bithumb listing alerts)
After=network-online.target
Wants=network-online.target

[Service]
WorkingDirectory=$APP
EnvironmentFile=$APP/.env
ExecStart=$APP/venv/bin/python $APP/radar.py
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
EOF

systemctl daemon-reload
systemctl enable -q listing-radar
systemctl restart listing-radar

echo
echo "✅ done. open your bot in Telegram and send /start"
echo "   logs:    journalctl -u listing-radar -f"
echo "   update:  curl -fsSL https://raw.githubusercontent.com/ememkeh/listing-radar/main/install.sh | sudo bash"
