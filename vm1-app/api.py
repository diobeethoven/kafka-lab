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
