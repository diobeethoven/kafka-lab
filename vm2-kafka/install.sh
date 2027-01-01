#!/usr/bin/env bash
# Instal Kafka 4.4.0 (KRaft, satu broker) di VM2. Jalankan dari folder ini sebagai user biasa yang punya sudo.
set -euo pipefail
cd "$(dirname "$0")"
VER=4.4.0
TGZ=kafka_2.13-$VER.tgz
SHA=f5ceba8a265ab6bb2d68362b1f6859a95e15d60ef92ba83b43fdf065b557dc18e98d6383c15b9977320e25b3a2c8b6f11decb17b0fa6c0f163423793a0eb95cb

sudo apt-get update -q
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -q openjdk-21-jre-headless curl ufw tcpdump nano

if [ ! -x /opt/kafka/bin/kafka-server-start.sh ]; then
  [ -f "/tmp/$TGZ" ] || curl -fL -o "/tmp/$TGZ" "https://archive.apache.org/dist/kafka/$VER/$TGZ"
  echo "$SHA  /tmp/$TGZ" | sha512sum -c
  id kafka >/dev/null 2>&1 || sudo useradd -r -s /usr/sbin/nologin kafka
  sudo mkdir -p /opt/kafka /var/lib/kafka
  sudo tar -xzf "/tmp/$TGZ" -C /opt/kafka --strip-components=1
  rm "/tmp/$TGZ"
fi

sudo cp config/poc.properties /opt/kafka/config/poc.properties
sudo chown -R kafka:kafka /opt/kafka /var/lib/kafka
if ! sudo test -f /var/lib/kafka/data/meta.properties; then
  KAFKA_ID=$(/opt/kafka/bin/kafka-storage.sh random-uuid)
  sudo -u kafka /opt/kafka/bin/kafka-storage.sh format --standalone -t "$KAFKA_ID" -c /opt/kafka/config/poc.properties
fi

sudo cp systemd/kafka.service /etc/systemd/system/kafka.service
sudo systemctl daemon-reload
sudo systemctl enable --now kafka

sudo ufw allow from 192.168.56.0/24 to any port 22 proto tcp
sudo ufw allow from 192.168.56.11 to any port 9092 proto tcp
sudo ufw --force enable

for _ in $(seq 30); do
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server 192.168.56.12:9092 --list >/dev/null 2>&1 && break
  sleep 2
done
/opt/kafka/bin/kafka-topics.sh --bootstrap-server 192.168.56.12:9092 --create --if-not-exists --topic orders --partitions 3 --replication-factor 1
/opt/kafka/bin/kafka-topics.sh --bootstrap-server 192.168.56.12:9092 --describe --topic orders
