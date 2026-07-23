"""
Notification consumer — RabbitMQ message consumption.

Responsibilities (transport only):
  - Manage the connection pool lifecycle (via RabbitMQManager).
  - Parse incoming messages and handle JSON errors.
  - Implement manual ACK / NACK with header-based retry counting.
  - Route failed messages to the retry queue (exponential back-off)
    or to the DLQ after max retries are exhausted.
  - Run N concurrent consumer coroutines with individual QoS settings.

Business logic (what to send, to whom) is entirely delegated to
NotificationService; this class knows nothing about CDC events.
"""
import asyncio
import json
import logging
import time
from typing import Any, Dict, List, Optional

import aio_pika

from ..config.settings import get_settings
from ..infrastructure.database import get_db_session
from ..infrastructure.rabbitmq import RabbitMQManager
from ..metrics import (
    active_consumers,
    notification_processing_duration_seconds,
    notifications_processed_total,
)
from ..repositories.event_repository import EventRepository
from ..repositories.message_repository import MessageRepository
from ..repositories.notification_repository import NotificationRepository
from ..services.notification_service import NotificationService

logger = logging.getLogger(__name__)


class NotificationConsumer:
    """
    Reliable RabbitMQ consumer with:
      - Manual ACK / NACK  (no message.process() auto-ack)
      - Header-based retry with exponential back-off  (x-retry-count)
      - Dead Letter Queue after worker_max_retries exhausted
      - Per-channel QoS / prefetch  (worker_prefetch_count)
      - N concurrent consumer coroutines  (worker_concurrent_consumers)
    """

    def __init__(self) -> None:
        self.settings = get_settings()
        self.rabbitmq  = RabbitMQManager(self.settings)
        self._pool     = None
        self.db_session            = None
        self.notification_service: Optional[NotificationService] = None
        self._consumer_tasks: List[asyncio.Task] = []

    # ------------------------------------------------------------------ #
    #  Initialisation                                                      #
    # ------------------------------------------------------------------ #

    async def initialize(self) -> None:
        """Set up the connection pool, topology, and service dependencies."""
        self._pool = await self.rabbitmq.create_pool()
        await self.rabbitmq.setup_topology(self._pool)

        # Single shared DB session (safe: single asyncio event-loop thread)
        self.db_session = get_db_session()

        notification_repo = NotificationRepository(self.db_session)
        message_repo      = MessageRepository(self.db_session)
        event_repo        = EventRepository(self.db_session)

        self.notification_service = NotificationService()
        self.notification_service.set_repositories(
            notification_repo,
            message_repo,
            event_repo=event_repo,
        )
        logger.info("NotificationConsumer initialised")

    # ------------------------------------------------------------------ #
    #  Message handler — manual ACK / retry / DLQ                        #
    # ------------------------------------------------------------------ #

    async def handle_message(self, message: aio_pika.IncomingMessage) -> None:
        """
        Process one RabbitMQ message.

        ⚠️  No `async with message.process()` — we control ACK manually.

        Decision matrix:
          JSON error            → DLQ immediately, ack original
          Success               → ack
          Failure + retries OK  → retry queue (exp. TTL), ack original
          Failure + max retries → DLQ, ack original
        """
        # ── 1. Parse ────────────────────────────────────────────────────
        try:
            data: Dict[str, Any] = json.loads(message.body.decode())
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            logger.error("Non-JSON payload — routing to DLQ: %s", exc)
            notifications_processed_total.labels(
                event_type="unknown", status="invalid_json"
            ).inc()
            await self.rabbitmq.publish(
                self._pool,
                self.rabbitmq.q_dlq,
                message.body,
                headers={"x-reason": "invalid_json", "x-error": str(exc)},
            )
            await message.ack()
            return

        # ── 2. Retry counter ─────────────────────────────────────────────
        retry_count: int = int((message.headers or {}).get("x-retry-count", 0))
        event: str       = data.get("event", "unknown")

        logger.info(
            "Received  event=%s  retry=%d/%d",
            event, retry_count, self.settings.worker_max_retries,
        )

        # ── 3. Delegate to business service ──────────────────────────────
        success = False
        start_time = time.monotonic()
        try:
            if not self.notification_service:
                raise RuntimeError("NotificationService not initialised")
            success = await self.notification_service.process_notification(data)
        except Exception as exc:
            logger.exception("Unhandled exception  event=%s: %s", event, exc)
        finally:
            duration = time.monotonic() - start_time
            notification_processing_duration_seconds.labels(event_type=event).observe(duration)

        # ── 4. ACK / retry / DLQ ─────────────────────────────────────────
        if success:
            notifications_processed_total.labels(event_type=event, status="success").inc()
            await message.ack()
            logger.info("ACK  event=%s", event)

        elif retry_count < self.settings.worker_max_retries:
            next_count = retry_count + 1
            # Exponential back-off: base_delay * 2^retry  (5 s, 10 s, 20 s …)
            delay_ms = self.settings.worker_retry_delay * (2 ** retry_count) * 1000

            notifications_processed_total.labels(event_type=event, status="retry").inc()
            await self.rabbitmq.publish(
                self._pool,
                self.rabbitmq.q_retry,
                message.body,
                headers={"x-retry-count": next_count, "x-original-event": event},
                expiration_ms=delay_ms,
            )
            await message.ack()
            logger.warning(
                "RETRY [%d/%d]  event=%s  next-attempt-in=%.1fs",
                next_count, self.settings.worker_max_retries, event, delay_ms / 1000,
            )

        else:
            notifications_processed_total.labels(event_type=event, status="dlq").inc()
            await self.rabbitmq.publish(
                self._pool,
                self.rabbitmq.q_dlq,
                message.body,
                headers={
                    "x-retry-count":    retry_count,
                    "x-reason":         "max_retries_exceeded",
                    "x-original-event": event,
                },
            )
            await message.ack()
            logger.error(
                "DLQ  event=%s  retries-exhausted=%d/%d",
                event, retry_count, self.settings.worker_max_retries,
            )

    # ------------------------------------------------------------------ #
    #  Single consumer coroutine                                           #
    # ------------------------------------------------------------------ #

    async def _run(self, consumer_id: int) -> None:
        """
        One consumer coroutine: dedicated channel, dedicated QoS.
        Multiple instances run concurrently via asyncio.gather().
        """
        logger.info("Consumer-%d starting", consumer_id)
        active_consumers.inc()
        async with self._pool.acquire() as connection:
            channel = await connection.channel()
            try:
                await channel.set_qos(
                    prefetch_count=self.settings.worker_prefetch_count
                )
                queue = await channel.declare_queue(
                    self.rabbitmq.q_main, passive=True
                )
                consumer_tag = f"notify-consumer-{consumer_id}"
                await queue.consume(self.handle_message, consumer_tag=consumer_tag)

                logger.info(
                    "Consumer-%d active  queue=%s  prefetch=%d",
                    consumer_id,
                    self.rabbitmq.q_main,
                    self.settings.worker_prefetch_count,
                )
                await asyncio.Future()          # run until cancelled

            except asyncio.CancelledError:
                logger.info("Consumer-%d shutting down", consumer_id)
                active_consumers.dec()
                try:
                    await queue.cancel(consumer_tag)
                except Exception:
                    pass
                raise
            finally:
                await channel.close()

    # ------------------------------------------------------------------ #
    #  Lifecycle                                                           #
    # ------------------------------------------------------------------ #

    async def start(self) -> None:
        """Initialise and launch N concurrent consumer coroutines."""
        if not self._pool:
            await self.initialize()

        n = self.settings.worker_concurrent_consumers
        self._consumer_tasks = [
            asyncio.create_task(self._run(i), name=f"consumer-{i}")
            for i in range(n)
        ]
        logger.info(
            "Started %d concurrent consumers on '%s'",
            n, self.rabbitmq.q_main,
        )

        try:
            await asyncio.gather(*self._consumer_tasks)
        except asyncio.CancelledError:
            logger.info("Consumer gather cancelled — tearing down")
        finally:
            for task in self._consumer_tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*self._consumer_tasks, return_exceptions=True)

    async def stop(self) -> None:
        """Graceful shutdown — cancel tasks, close pool and DB session."""
        for task in self._consumer_tasks:
            if not task.done():
                task.cancel()
        if self._consumer_tasks:
            await asyncio.gather(*self._consumer_tasks, return_exceptions=True)
        if self._pool:
            await self.rabbitmq.close_pool(self._pool)
        if self.db_session:
            self.db_session.close()
        logger.info("NotificationConsumer stopped — all resources released")
