"""
Worker entry point — launches the RabbitMQ consumer AND the HTTP server
(FastAPI / Uvicorn) concurrently in the same asyncio event loop.

  RabbitMQ consumer  → app/consumers/notification_consumer.py
  HTTP / metrics API → app/main.py  (GET /health, GET /metrics)
  Infrastructure     → app/infrastructure/
"""
import asyncio
import logging

import uvicorn

from .config.settings import get_settings
from .consumers.notification_consumer import NotificationConsumer

logger = logging.getLogger(__name__)


async def main() -> None:
    """Run the consumer + HTTP server concurrently until shutdown."""
    settings = get_settings()
    logging.basicConfig(
        level=getattr(logging, settings.log_level),
        format=settings.log_format,
    )
    # Silence verbose internal loggers
    logging.getLogger("aio_pika").setLevel(logging.WARNING)
    logging.getLogger("aiormq").setLevel(logging.WARNING)

    # ── HTTP server (health + /metrics) ──────────────────────────────────
    uvicorn_config = uvicorn.Config(
        "app.main:app",
        host="0.0.0.0",
        port=8000,
        log_level=settings.log_level.lower(),
    )
    http_server = uvicorn.Server(uvicorn_config)

    # ── RabbitMQ consumer ────────────────────────────────────────────────
    consumer = NotificationConsumer()

    async def run_consumer() -> None:
        try:
            await consumer.start()
        except Exception as exc:
            logger.exception("Fatal worker error: %s", exc)
        finally:
            await consumer.stop()

    # ── Run both concurrently ────────────────────────────────────────────
    try:
        await asyncio.gather(
            http_server.serve(),
            run_consumer(),
        )
    except KeyboardInterrupt:
        logger.info("KeyboardInterrupt — graceful shutdown")


if __name__ == "__main__":
    asyncio.run(main())
