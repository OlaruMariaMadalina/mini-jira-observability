import json
import asyncio
from datetime import datetime, timezone
from typing import Optional
import aio_pika
import logging
from opentelemetry import trace
from opentelemetry.propagate import extract

tracer = trace.get_tracer(__name__)
logger = logging.getLogger(__name__)

class RabbitConsumer:
    def __init__(self, settings):
        self._settings = settings
        
        self._connection: Optional[aio_pika.RobustConnection] = None
        self._channel: Optional[aio_pika.Channel] = None
        self._exchange: Optional[aio_pika.Exchange] = None
        self._queue: Optional[aio_pika.abc.AbstractQueue] = None
        self._task: Optional[asyncio.Task] = None
        
    async def start(self) -> None:
        logger.info("Connecting consumer to RabbitMQ")    
        
        url = getattr(self._settings, "RABBITMQ_URL", None)
        self._connection = await aio_pika.connect_robust(url)
        
        self._channel = await self._connection.channel()
        
        prefetch = getattr(self._settings, "RABBIT_PREFETCH_COUNT", 10)
        await self._channel.set_qos(prefetch_count=prefetch)
        
        exchange_type = aio_pika.ExchangeType.TOPIC
        self._exchange = await self._channel.declare_exchange(
            self._settings.RABBIT_QUEUE_NAME,
            exchange_type,
        )
        
        self._queue = await self._channel.declare_queue(
            self._settings.RABBIT_QUEUE_NAME,
            durable=True,
        )
        await self._queue.bind(self._exchange, routing_key=self._settings.RABBIT_BINDING_KEY)
        
        logger.info(
            "Consumer ready: exchange=%s queue=%s binding_key=%s prefetch=%s",
            self._settings.RABBIT_EXCHANGE_NAME,
            self._settings.RABBIT_QUEUE_NAME,
            self._settings.RABBIT_BINDING_KEY,
            prefetch,
        )
        self._task = asyncio.create_task(self._consume_loop())
        
    async def stop(self) -> None:
        logging.info("Stopping consumer")
        
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
            
        if self._connection:
            await self._connection.close()
            
        self._connection = None
        self._channel = None
        self._exchange = None
        self._queue = None
        
        logger.info("Consumer stopped")
        
    async def _consume_loop(self) -> None:
        if self._queue is None:
            raise RuntimeError("RabbitConsumer not started")
        
        async with self._queue.iterator() as queue_iter:
            async for message in queue_iter:
                await self._handle_message(message)
                
    async def _handle_message(self, message: aio_pika.IncomingMessage) -> None:

                ctx = extract(message.headers or {})

                with tracer.start_as_current_span("rabbitmq.consume", context=ctx) as span:
                    async with message.process():
                        body_text = message.body.decode("utf-8", errors="replace")
                        
                        try:
                            envelope = json.loads(body_text)
                        except json.JSONDecodeError:
                            logger.warning("Invalid JSON message body: %s", body_text)
                            return

                        created_at_raw = envelope.get("created_at")
                        queue_latency_ms = None
                        if created_at_raw:
                            created_at = datetime.fromisoformat(created_at_raw)
                            now = datetime.now(timezone.utc)
                            queue_latency_ms = int((now - created_at).total_seconds() * 1000)
                            
                        span.set_attribute("messaging.system", "rabbitmq")
                        span.set_attribute("messaging.operation", "process")
                        span.set_attribute("event.type", envelope.get("type"))
                        span.set_attribute("event.version", envelope.get("version"))

                        if envelope.get("id"):
                            span.set_attribute("event.id", envelope.get("id"))
                        if queue_latency_ms is not None:
                            span.set_attribute("queue.latency_ms", queue_latency_ms)

                        logger.info(
                            "[consumer] id=%s type=%s latency_ms=%s",
                            envelope.get("id"),
                            envelope.get("type"),
                            queue_latency_ms,
                        )