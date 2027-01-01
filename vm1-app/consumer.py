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
