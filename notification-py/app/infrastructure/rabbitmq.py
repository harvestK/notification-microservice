"""
Infrastructure — RabbitMQ connection pool and topology management.

Responsibilities (infrastructure only, zero business logic):
  - Build and own the aio-pika connection Pool.
  - Declare exchanges and queues (idempotent topology setup).
  - Provide a generic publish() helper.

The consumer / worker layers use this class for transport; they never
touch aio_pika primitives directly.
"""
import logging
from typing import Any, Dict, Optional

import aio_pika
from aio_pika.abc import AbstractRobustConnection
from aio_pika.pool import Pool

from ..config.settings import Settings, get_settings

logger = logging.getLogger(__name__)


class RabbitMQManager:
    """
    Infrastructure adapter for RabbitMQ.

    Lifecycle:
        manager = RabbitMQManager()
        pool    = await manager.create_pool()
        await   manager.setup_topology(pool)
        await   manager.publish(pool, routing_key, body, headers, expiration_ms)
        await   manager.close_pool(pool)
    """

    def __init__(self, settings: Optional[Settings] = None) -> None:
        self.settings = settings or get_settings()

        # Derived queue / exchange names
        base            = self.settings.rabbit_queue_name   # "notifications"
        self.q_main     = base                              # notifications
        self.q_retry    = f"{base}_retry"                  # notifications_retry
        self.q_dlq      = f"{base}_dlq"                    # notifications_dlq
        self.dlx_name   = self.settings.rabbit_dlx_name    # notifications_dlx

    # ------------------------------------------------------------------ #
    #  Pool                                                               #
    # ------------------------------------------------------------------ #

    async def create_pool(self) -> Pool:
        """
        Create and return a new aio-pika connection Pool.
        The caller owns the pool (and must close it via close_pool()).
        """
        async def _get_connection() -> AbstractRobustConnection:
            return await aio_pika.connect_robust(self.settings.rabbit_url)

        pool = Pool(
            _get_connection,
            max_size=self.settings.rabbit_connection_pool_size,
        )
        logger.info(
            "RabbitMQ connection pool created (max_size=%d url=%s)",
            self.settings.rabbit_connection_pool_size,
            self.settings.rabbit_url,
        )
        return pool

    async def close_pool(self, pool: Pool) -> None:
        """Close the connection pool and release all connections."""
        if pool:
            await pool.close()
            logger.info("RabbitMQ connection pool closed")

    # ------------------------------------------------------------------ #
    #  Topology                                                            #
    # ------------------------------------------------------------------ #

    async def setup_topology(self, pool: Pool) -> None:
        """
        Declare exchanges and queues (idempotent — safe on every restart).

        Topology:
            Exchange : notifications_dlx  (direct, durable)
                Binding rk=notifications_retry → notifications_retry queue
                Binding rk=notifications_dlq  → notifications_dlq queue

            notifications       (main)
                DLX = notifications_dlx / rk = notifications_retry

            notifications_retry (holding)
                DLX = "" (default) / rk = notifications   ← loops back after TTL

            notifications_dlq   (terminal, no DLX)
        """
        async with pool.acquire() as conn:
            channel = await conn.channel()
            try:
                # 1. Dead-letter exchange
                dlx = await channel.declare_exchange(
                    self.dlx_name,
                    aio_pika.ExchangeType.DIRECT,
                    durable=True,
                )

                # 2. Main queue
                await channel.declare_queue(
                    self.q_main,
                    durable=True,
                    arguments={
                        "x-dead-letter-exchange":    self.dlx_name,
                        "x-dead-letter-routing-key": self.q_retry,
                    },
                )

                # 3. Retry queue (no queue-level TTL; per-message expiration used)
                q_retry = await channel.declare_queue(
                    self.q_retry,
                    durable=True,
                    arguments={
                        "x-dead-letter-exchange":    "",           # default exchange
                        "x-dead-letter-routing-key": self.q_main, # loop back
                    },
                )

                # 4. Dead letter queue (terminal — no DLX)
                q_dlq = await channel.declare_queue(self.q_dlq, durable=True)

                # 5. Bind retry & DLQ to the DLX
                await q_retry.bind(dlx, routing_key=self.q_retry)
                await q_dlq.bind(dlx, routing_key=self.q_dlq)

            finally:
                await channel.close()

        logger.info(
            "Topology ready — main=%s  retry=%s  dlq=%s  dlx=%s",
            self.q_main, self.q_retry, self.q_dlq, self.dlx_name,
        )

    # ------------------------------------------------------------------ #
    #  Publishing                                                          #
    # ------------------------------------------------------------------ #

    async def publish(
        self,
        pool: Pool,
        routing_key: str,
        body: bytes,
        headers: Optional[Dict[str, Any]] = None,
        expiration_ms: Optional[int] = None,
    ) -> None:
        """
        Publish a durable message to a queue via the default exchange.

        Args:
            pool        : Active connection pool.
            routing_key : Target queue name (default exchange uses queue name as rk).
            body        : Raw message bytes.
            headers     : Optional AMQP headers (e.g. x-retry-count).
            expiration_ms: Per-message TTL in milliseconds (for retry back-off).
        """
        msg_kwargs: Dict[str, Any] = {
            "delivery_mode": aio_pika.DeliveryMode.PERSISTENT,
        }
        if headers:
            msg_kwargs["headers"] = headers
        if expiration_ms is not None:
            from datetime import timedelta
            msg_kwargs["expiration"] = timedelta(milliseconds=expiration_ms)

        async with pool.acquire() as conn:
            channel = await conn.channel()
            try:
                await channel.default_exchange.publish(
                    aio_pika.Message(body=body, **msg_kwargs),
                    routing_key=routing_key,
                )
            finally:
                await channel.close()

    # ------------------------------------------------------------------ #
    #  Health probe                                                        #
    # ------------------------------------------------------------------ #

    async def is_healthy(self, timeout: float = 3.0) -> bool:
        """Try to open a connection; return True if RabbitMQ is reachable."""
        import asyncio
        try:
            connection = await asyncio.wait_for(
                aio_pika.connect_robust(self.settings.rabbit_url),
                timeout=timeout,
            )
            await connection.close()
            return True
        except Exception as exc:
            logger.warning("RabbitMQ health check failed: %s", exc)
            return False
