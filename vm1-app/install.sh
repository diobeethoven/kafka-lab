#!/usr/bin/env bash
# Instal API, consumer, dan PostgreSQL di VM1. Jalankan dari folder ini sebagai user biasa yang punya sudo.
# Kafka di VM2 harus sudah hidup.
set -euo pipefail
cd "$(dirname "$0")"

sudo apt-get update -q
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -q python3-venv postgresql apache2-utils netcat-openbsd curl ufw nano
nc -zvw5 192.168.56.12 9092

sudo -u postgres psql -tAc "SELECT 1 FROM pg_roles WHERE rolname='$USER'" | grep -q 1 || sudo -u postgres createuser "$USER"
sudo -u postgres psql -tAc "SELECT 1 FROM pg_database WHERE datname='orders'" | grep -q 1 || sudo -u postgres createdb -O "$USER" orders

mkdir -p ~/kafka-poc
cp api.py consumer.py order.json requirements.txt ~/kafka-poc/
python3 -m venv ~/kafka-poc/.venv
~/kafka-poc/.venv/bin/pip install -q -r ~/kafka-poc/requirements.txt

for unit in orders-api.service orders-consumer@.service; do
  sed "s|__USER__|$USER|g; s|__HOME__|$HOME|g" "systemd/$unit" | sudo tee "/etc/systemd/system/$unit" >/dev/null
done
sudo systemctl daemon-reload
sudo systemctl enable --now orders-api orders-consumer@1

sudo ufw allow from 192.168.56.0/24 to any port 22 proto tcp
sudo ufw allow from 192.168.56.0/24 to any port 8000 proto tcp
sudo ufw --force enable
