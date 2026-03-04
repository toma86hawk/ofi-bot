#!/usr/bin/env bash
# VPS initial setup script for OFI bot
# Usage: ssh into VPS, then run:
#   bash setup_vps.sh
set -euo pipefail

BOT_DIR="$HOME/tradeLabo/analyses/20260303_0300_hl_multi_ofi_bot"

echo "=== 1. System packages ==="
sudo apt-get update
sudo apt-get install -y python3 python3-venv python3-pip git

echo "=== 2. Clone repo ==="
if [ ! -d "$HOME/tradeLabo" ]; then
    echo "Clone your repo first:"
    echo "  git clone <your-repo-url> ~/tradeLabo"
    exit 1
fi

echo "=== 3. Python venv ==="
cd "$BOT_DIR"
python3 -m venv .venv
.venv/bin/pip install --upgrade pip
.venv/bin/pip install -r requirements.txt

echo "=== 4. .env check ==="
if [ ! -f .env ]; then
    cp .env.example .env
    echo ">>> Edit .env with your keys:"
    echo "    nano $BOT_DIR/.env"
    echo "    (set HL_PRIVATE_KEY and DISCORD_WEBHOOK_URL)"
fi

echo "=== 5. Test run ==="
echo "Quick test (Ctrl+C to stop):"
echo "  cd $BOT_DIR && .venv/bin/python bot_live.py --testnet"

echo ""
echo "=== 6. systemd (optional, for auto-restart) ==="
echo "  sudo cp ofi-bot.service /etc/systemd/system/"
echo "  sudo systemctl daemon-reload"
echo "  sudo systemctl enable ofi-bot"
echo "  sudo systemctl start ofi-bot"
echo "  sudo journalctl -u ofi-bot -f    # view logs"

echo ""
echo "=== Done ==="
