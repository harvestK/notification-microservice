import asyncio
from fastapi import FastAPI
from pydantic import BaseModel
import json
import aio_pika
import os

RABBIT_URL = os.getenv("RABBIT_URL", "amqp://guest:guest@rabbitmq:5672/")

app = FastAPI()

class Payload(BaseModel):
    user_id: int
    email: str

class NotifyRequest(BaseModel):
    event: str
    payload: Payload

@app.post("/notify")
async def notify(request: NotifyRequest):
    connection = await aio_pika.connect_robust(RABBIT_URL)
    channel = await connection.channel()
    queue = await channel.declare_queue("notifications", durable=True)

    message = {
        "event": request.event,
        "payload": request.payload.dict()
    }

    await channel.default_exchange.publish(
        aio_pika.Message(body=json.dumps(message).encode()),
        routing_key="notifications"
    )

    await connection.close()

    return {"status": "Message sent"}