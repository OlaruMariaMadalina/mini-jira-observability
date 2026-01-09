import os
import aio_pika
import asyncio
import logging
from fastapi import FastAPI
from contextlib import asynccontextmanager

from opentelemetry import trace
from .telemetry import configure_tracing
from .rabbitmq_consumer import RabbitConsumer
from .logging_config import configure_logging
from .config import settings

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    configure_logging()
    tracer_provider = configure_tracing()
    
    consumer = RabbitConsumer(settings)
    await consumer.start()
    app.state.consumer = consumer
    
    logger.info("Service started")
    
    try:
        yield
    finally:
        logger.info("Service stopping")
        await consumer.stop()
        
        if tracer_provider:
            tracer_provider.shutdown()
            
    logger.info("Service stopped")
    
app = FastAPI(title="Ticket Processor", lifespan=lifespan)