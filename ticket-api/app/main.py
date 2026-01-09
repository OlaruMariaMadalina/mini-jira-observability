from fastapi import FastAPI, Query, Request, Response
import logging
from contextlib import asynccontextmanager

from .logging_config import configure_logging
from .telemetry import configure_tracing
from .config import settings
from .rabbit_client import RabbitClient
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from prometheus_client import generate_latest, CONTENT_TYPE_LATEST


logger = logging.getLogger(__name__)

@asynccontextmanager
async def lifespan(app: FastAPI):
    configure_logging()
    tracer_provider = configure_tracing()

    rabbit = RabbitClient(settings)
    await rabbit.start()
    
    app.state.rabbit = rabbit
    logger.info("Service started")
    
    try:
        yield
    finally:
        logger.info("Service stopping")
        await rabbit.stop()

        if tracer_provider:
            tracer_provider.shutdown()

        logger.info("Service stopped")


app = FastAPI(title="Mini-Jira Ticket API", lifespan=lifespan)
FastAPIInstrumentor.instrument_app(app)


@app.get("/health")
async def health():
    logger.info("Health called")
    return {"status": "UP", "service": settings.SERVICE_NAME}


@app.post("/send")
async def send(
    request: Request,
    routing_key: str = Query(settings.RABBIT_DEFAULT_ROUTING_KEY)
):
    try:
        payload = await request.json()

    except Exception:
        payload = {}


    await app.state.rabbit.publish_event(routing_key=routing_key, data=payload)
    
    return {"status": "sent", "routing_key": routing_key}

@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
