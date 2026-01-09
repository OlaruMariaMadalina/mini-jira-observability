import logging
import sys
from opentelemetry.trace import get_current_span
from app.config import settings

class TraceContextEnricher(logging.Filter):

    def filter(self, record: logging.LogRecord) -> bool:
        record.service = getattr(settings, "SERVICE_NAME", "unknown-service")

        span = get_current_span()
        ctx = span.get_span_context() if span else None
        if ctx and ctx.trace_id:
            record.trace_id = format(ctx.trace_id, "032x")
        else:
            record.trace_id = "none"

        return True


def configure_logging() -> None:

    level_name = (settings.LOG_LEVEL or "INFO").strip().upper()
    level = getattr(logging, level_name, logging.INFO)

    fmt = "%(asctime)s %(service)s %(trace_id)s %(name)s %(levelname)s - %(message)s"
    datefmt = "%Y-%m-%dT%H:%M:%S%z"

    root = logging.getLogger()
    root.setLevel(level)

    if any(getattr(h, "_is_app_handler", False) for h in root.handlers):
        return

    handler = logging.StreamHandler(sys.stdout)
    handler._is_app_handler = True
    handler.setLevel(level)
    handler.setFormatter(logging.Formatter(fmt=fmt, datefmt=datefmt))
    handler.addFilter(TraceContextEnricher())

    root.addHandler(handler)

    # ---- Noise control (production sane defaults) ----
    logging.getLogger("uvicorn").setLevel(logging.INFO)
    logging.getLogger("uvicorn.error").setLevel(logging.INFO)
    logging.getLogger("uvicorn.access").setLevel(logging.INFO)

    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("urllib3").setLevel(logging.WARNING)

    logging.getLogger("sqlalchemy.engine").setLevel(logging.WARNING)
