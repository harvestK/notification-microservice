"""
ProcessedEvent — idempotency tracking table.

Each successfully processed RabbitMQ event is recorded here.
Before processing a new message the worker checks whether its event_id
already exists; if so the message is acknowledged and discarded.

Column design:
    event_id     — the idempotency key (UUID from producer, or auto-generated).
                   Carries a UNIQUE constraint enforced at DB level so that
                   two concurrent consumers racing on the same event_id can
                   only commit one row; the loser gets an IntegrityError.
    event_type   — e.g. "PAYMENT_SUCCESS", kept for observability / dashboards.
    payload_hash — SHA-256 of the canonical JSON payload.  Lets operators
                   detect whether a resent event_id has a different payload
                   (which would be a producer bug).
    processed_at — timestamp for TTL-based housekeeping / purging.
"""

from sqlalchemy import Column, Integer, String, DateTime, UniqueConstraint, Index
from sqlalchemy.sql import func

from ..database import Base


class ProcessedEvent(Base):
    """Idempotency table — one row per successfully processed event."""

    __tablename__ = "events"

    id           = Column(Integer, primary_key=True, autoincrement=True)
    event_id     = Column(String(255), nullable=False)
    event_type   = Column(String(100), nullable=False)
    payload_hash = Column(String(64),  nullable=False)   # SHA-256 hex digest
    processed_at = Column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )

    __table_args__ = (
        # DB-level uniqueness guard — defeats concurrent duplicate inserts
        UniqueConstraint("event_id", name="uq_events_event_id"),
        # Analytics / TTL purge index
        Index("ix_events_event_type",   "event_type"),
        Index("ix_events_processed_at", "processed_at"),
    )

    def __repr__(self) -> str:
        return (
            f"<ProcessedEvent("
            f"event_id='{self.event_id}', "
            f"event_type='{self.event_type}', "
            f"processed_at='{self.processed_at}')>"
        )

    def to_dict(self) -> dict:
        return {
            "id":           self.id,
            "event_id":     self.event_id,
            "event_type":   self.event_type,
            "payload_hash": self.payload_hash,
            "processed_at": self.processed_at,
        }
