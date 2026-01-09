import json
import uuid
from datetime import datetime, timezone

import aio_pika
from opentelemetry import trace
from opentelemetry.propagate import inject

tracer = trace.get_tracer(__name__)

def build_envelope(data: dict, event_type: str, version: int = 1) -> dict:
    return {
        "id": str(uuid.uuid4()),
        "type": event_type,
        "version": version,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "data": data,
    }
    
def build_message(payload: dict) -> aio_pika.Message:
    
    body = json.dumps(payload).encode("utf-8")
    headers = {}
    inject(headers)
    return aio_pika.Message(
        body=body,
        headers=headers,
        content_type="application/json",
        content_encoding="utf-8",
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
    )
    
async def publish(exchange: aio_pika.Exchange, exchange_name: str, routing_key: str, envelope: dict):
    
    message = build_message(envelope)
    
    with tracer.start_as_current_span("rabbitmq.publish") as span:
        span.set_attribute("messaging.system", "rabbitmq")
        span.set_attribute("messaging.destination.name", exchange_name)
        span.set_attribute("messaging.operation", "publish")
        span.set_attribute("messaging.rabbitmq.routing_key", routing_key)
    
        await exchange.publish(message, routing_key=routing_key)