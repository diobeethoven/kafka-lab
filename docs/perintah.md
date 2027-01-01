# Perintah dan kode

Perintah lengkap untuk setiap langkah di dokumen. Screenshot terminalnya ada di `docs/terminal/`. Untuk langkah yang memakai `sudo`, screenshot menampilkan catatan perintah yang sudah dijalankan (`journalctl -t sudo`) dan hasilnya. Ganti `usr1` dan `usr2` kalau username Anda berbeda.

## Persiapan: IP statis VM1 (di VM2 pakai 192.168.56.12/24)

Jalankan di VM1.

```bash
sudo tee /etc/netplan/60-hostonly.yaml >/dev/null <<'EOF'
network:
  version: 2
  ethernets:
    ens37:
      dhcp4: false
      addresses: [192.168.56.11/24]
EOF
sudo chmod 600 /etc/netplan/60-hostonly.yaml
sudo netplan apply
```

## VM2: instal Java dan unduh Kafka

Jalankan di VM2.

```bash
sudo apt update
sudo apt install -y openjdk-21-jre-headless curl ufw tcpdump nano
cd /tmp
curl -fLO https://archive.apache.org/dist/kafka/4.4.0/kafka_2.13-4.4.0.tgz
echo "f5ceba8a265ab6bb2d68362b1f6859a95e15d60ef92ba83b43fdf065b557dc18e98d6383c15b9977320e25b3a2c8b6f11decb17b0fa6c0f163423793a0eb95cb  kafka_2.13-4.4.0.tgz" | sha512sum -c
```

## VM2: pasang Kafka dengan user khusus

Jalankan di VM2.

```bash
sudo useradd -r -s /usr/sbin/nologin kafka
sudo mkdir -p /opt/kafka /var/lib/kafka
sudo tar -xzf /tmp/kafka_2.13-4.4.0.tgz -C /opt/kafka --strip-components=1
rm /tmp/kafka_2.13-4.4.0.tgz
```

## VM2: buat konfigurasi

Jalankan di VM2.

```bash
sudo tee /opt/kafka/config/poc.properties >/dev/null <<'EOF'
process.roles=broker,controller
node.id=1
controller.quorum.bootstrap.servers=localhost:9093
listeners=PLAINTEXT://0.0.0.0:9092,CONTROLLER://localhost:9093
advertised.listeners=PLAINTEXT://192.168.56.12:9092,CONTROLLER://localhost:9093
inter.broker.listener.name=PLAINTEXT
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=/var/lib/kafka/data
num.partitions=3
auto.create.topics.enable=false
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
share.coordinator.state.topic.replication.factor=1
share.coordinator.state.topic.min.isr=1
group.initial.rebalance.delay.ms=0
log.retention.hours=24
log.retention.bytes=268435456
log.segment.bytes=67108864
EOF
sudo chown -R kafka:kafka /opt/kafka /var/lib/kafka
```

## VM2: format penyimpanan

Jalankan di VM2.

```bash
KAFKA_ID=$(/opt/kafka/bin/kafka-storage.sh random-uuid)
sudo -u kafka /opt/kafka/bin/kafka-storage.sh format --standalone -t "$KAFKA_ID" -c /opt/kafka/config/poc.properties
```

## VM2: jalankan sebagai service

Jalankan di VM2.

```bash
sudo tee /etc/systemd/system/kafka.service >/dev/null <<'EOF'
[Unit]
Description=Apache Kafka (KRaft)
Wants=network-online.target
After=network-online.target

[Service]
User=kafka
Group=kafka
Environment="KAFKA_HEAP_OPTS=-Xms512m -Xmx1g"
ExecStart=/opt/kafka/bin/kafka-server-start.sh /opt/kafka/config/poc.properties
ExecStop=/opt/kafka/bin/kafka-server-stop.sh
SuccessExitStatus=143
Restart=on-failure
LimitNOFILE=100000

[Install]
WantedBy=multi-user.target
EOF
sudo systemctl daemon-reload
sudo systemctl enable --now kafka
sleep 20
systemctl status kafka --no-pager
```

## VM2: firewall

Jalankan di VM2.

```bash
sudo ufw allow from 192.168.56.0/24 to any port 22 proto tcp
sudo ufw allow from 192.168.56.11 to any port 9092 proto tcp
sudo ufw --force enable
sudo ufw status
```

## VM2: buat topic orders

Jalankan di VM2.

```bash
/opt/kafka/bin/kafka-topics.sh --bootstrap-server 192.168.56.12:9092 --create --topic orders --partitions 3 --replication-factor 1
/opt/kafka/bin/kafka-topics.sh --bootstrap-server 192.168.56.12:9092 --describe --topic orders
```

## VM1: instal paket dan cek koneksi

Jalankan di VM1.

```bash
sudo apt update
sudo apt install -y python3-venv postgresql apache2-utils netcat-openbsd curl ufw nano
nc -zv 192.168.56.12 9092
```

## VM1: siapkan database

Jalankan di VM1.

```bash
sudo -u postgres createuser "$USER"
sudo -u postgres createdb -O "$USER" orders
```

## VM1: siapkan Python

Jalankan di VM1.

```bash
mkdir -p ~/kafka-poc
cd ~/kafka-poc
python3 -m venv .venv
.venv/bin/pip install "aiokafka==0.15.0" "fastapi==0.170.9" "uvicorn==0.58.0" "psycopg[binary]==3.3.11"
echo '{"item":"buku","qty":1}' > order.json
```

## VM1: API (producer)

Jalankan di VM1.

```bash
cat > ~/kafka-poc/api.py <<'EOF'
import json
import os
import uuid
from contextlib import asynccontextmanager

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "192.168.56.12:9092")
TOPIC = "orders"


class Order(BaseModel):
    item: str
    qty: int = Field(gt=0)


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.producer = AIOKafkaProducer(
        bootstrap_servers=BOOTSTRAP, acks="all", request_timeout_ms=10000
    )
    await app.state.producer.start()
    yield
    await app.state.producer.stop()


app = FastAPI(lifespan=lifespan)


@app.post("/orders", status_code=202)
async def create_order(order: Order):
    order_id = str(uuid.uuid4())
    event = {"order_id": order_id, **order.model_dump()}
    try:
        meta = await app.state.producer.send_and_wait(
            TOPIC, json.dumps(event).encode(), key=order_id.encode()
        )
    except KafkaError as exc:
        raise HTTPException(503, "Kafka tidak tersedia") from exc
    return {"order_id": order_id, "partition": meta.partition, "offset": meta.offset}
EOF
```

## VM1: consumer

Jalankan di VM1.

```bash
cat > ~/kafka-poc/consumer.py <<'EOF'
import asyncio
import json
import os
import signal

import psycopg
from aiokafka import AIOKafkaConsumer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "192.168.56.12:9092")
NAME = os.getenv("CONSUMER_NAME", "consumer")
DELAY = float(os.getenv("PROCESS_DELAY", "0.02"))  # simulasi kerja 20 ms per pesan

CREATE = """CREATE TABLE IF NOT EXISTS orders (
    order_id uuid PRIMARY KEY,
    item text NOT NULL,
    qty int NOT NULL,
    consumer text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
)"""
INSERT = """INSERT INTO orders (order_id, item, qty, consumer)
VALUES (%s, %s, %s, %s) ON CONFLICT (order_id) DO NOTHING"""


async def main():
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    db = await psycopg.AsyncConnection.connect("dbname=orders", autocommit=True)
    async with db:
        await db.execute("SELECT pg_advisory_lock(1)")
        await db.execute(CREATE)
        await db.execute("SELECT pg_advisory_unlock(1)")

        consumer = AIOKafkaConsumer(
            "orders",
            bootstrap_servers=BOOTSTRAP,
            group_id="svc-a",
            client_id=NAME,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            max_poll_records=50,
        )
        await consumer.start()
        print(f"{NAME} siap", flush=True)
        try:
            while not stop.is_set():
                batches = await consumer.getmany(timeout_ms=1000, max_records=50)
                for messages in batches.values():
                    for msg in messages:
                        order = json.loads(msg.value)
                        await asyncio.sleep(DELAY)
                        await db.execute(
                            INSERT, (order["order_id"], order["item"], order["qty"], NAME)
                        )
                if batches:
                    await consumer.commit()  # offset disimpan setelah data masuk DB
        finally:
            await consumer.stop()


asyncio.run(main())
EOF
```

## VM1: jalankan sebagai service

Jalankan di VM1.

```bash
sudo tee /etc/systemd/system/orders-api.service >/dev/null <<EOF
[Unit]
Description=Orders API (producer)
Wants=network-online.target
After=network-online.target

[Service]
User=$USER
WorkingDirectory=$HOME/kafka-poc
ExecStart=$HOME/kafka-poc/.venv/bin/uvicorn api:app --host 0.0.0.0 --port 8000 --no-access-log
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
EOF
sudo tee /etc/systemd/system/orders-consumer@.service >/dev/null <<EOF
[Unit]
Description=Orders consumer %i
Wants=network-online.target
After=network-online.target postgresql.service

[Service]
User=$USER
WorkingDirectory=$HOME/kafka-poc
Environment=CONSUMER_NAME=consumer-%i
ExecStart=$HOME/kafka-poc/.venv/bin/python consumer.py
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
EOF
sudo systemctl daemon-reload
sudo systemctl enable --now orders-api orders-consumer@1
```

## VM1: firewall

Jalankan di VM1.

```bash
sudo ufw allow from 192.168.56.0/24 to any port 22 proto tcp
sudo ufw allow from 192.168.56.0/24 to any port 8000 proto tcp
sudo ufw --force enable
```

## VM1: kirim satu pesanan

Jalankan di VM1.

```bash
cd ~/kafka-poc
curl -i -X POST http://192.168.56.11:8000/orders -H 'Content-Type: application/json' -d @order.json
sleep 2
psql -d orders -c 'SELECT * FROM orders'
```

## Uji A: pantau LAG

Jalankan di VM2.

```bash
watch -n 5 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server 192.168.56.12:9092 --describe --group svc-a
```

## Uji A: kirim 2.400 request

Jalankan di VM1.

```bash
cd ~/kafka-poc
ab -l -n 2400 -c 50 -p order.json -T application/json http://192.168.56.11:8000/orders
```

## Uji A: tambah consumer

Jalankan di VM1.

```bash
sudo systemctl start orders-consumer@2 orders-consumer@3
```

## Uji A: pembagian kerja

Jalankan di VM1.

```bash
psql -d orders -c 'SELECT consumer, count(*) FROM orders GROUP BY 1 ORDER BY 1'
```

## Uji B: firewall

Jalankan di PowerShell Windows.

```powershell
Test-NetConnection 192.168.56.12 -Port 9092
Test-NetConnection 192.168.56.11 -Port 8000
```

## Uji C: rekam trafik

Jalankan di VM2.

```bash
sudo tcpdump -i ens37 -nn -w /tmp/kafka.pcap port 9092
```

## Uji D: tambah gangguan

Jalankan di VM1.

```bash
sudo tc qdisc add dev ens37 root netem delay 100ms loss 1%
```

## Uji D: hapus gangguan

Jalankan di VM1.

```bash
sudo tc qdisc del dev ens37 root
```
