import logging
from typing import Optional

import aio_pika

from .rabbit_publisher import publish, build_envelope

logger = logging.getLogger(__name__)

class RabbitClient:
    def __init__(self, settings):
        self._settings = settings
        self._connection: Optional[aio_pika.RobustConnection] = None
        self._channel: Optional[aio_pika.Channel] = None
        self._exchange: Optional[aio_pika.Exchange] = None
        
    #Connect to RabbitMQ and prepare channel/change    
    async def start(self) -> None:
        logger.info("Connecting to RabbitMQ host=%s port=%s",
                    self._settings.RABBITMQ_HOST, self._settings.RABBITMQ_PORT)
        
        self._connection = await aio_pika.connect_robust(
            self._settings.RABBITMQ_URL,
        )
        
        self._channel = await self._connection.channel()
        
        self._exchange = await self._channel.declare_exchange(
            self._settings.RABBIT_EXCHANGE_NAME,
            aio_pika.ExchangeType.TOPIC,
        )
        logger.info("RabbitMQ ready (exchange=%s)", self._settings.RABBIT_EXCHANGE_NAME)
        
    #Close RabbitMQ connection
    async def stop(self) -> None:
        if self._connection:
            logger.info("Closing RabbitMQ connection")
            await self._connection.close()
            self._connection = None
            self._channel = None
            self._exchange = None
    
    #Publish an event(dict) to the configured exchange
    async def publish_event(self, routing_key: str, data: dict) -> None:
        if not self._exchange:
            raise RuntimeError("RabbitClient is not started. Call await rabbit.start() first")
        
        envelope = build_envelope(data, routing_key)
        
        await publish(
            exchange=self._exchange,
            exchange_name=self._settings.RABBIT_EXCHANGE_NAME,
            routing_key=routing_key,
            envelope=envelope
        )
    