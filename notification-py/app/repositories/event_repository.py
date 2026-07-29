"""
EventRepository — CRUD operations for the idempotency table (events).

Strategy: optimistic "insert-wins" concurrency model.
    1.  check_event_processed()  — fast SELECT before any work is done.
    2.  Processing happens outside this repository.
    3.  mark_event_processed()   — INSERT protected by UNIQUE constraint.
        • First writer commits successfully  → returns True.
        • Any concurrent duplicate hits IntegrityError → returns False
          (the first writer already committed, so the notification was sent).

This gives "at-most-once delivery" at the business layer on top of
RabbitMQ's "at-least-once" guarantees.
"""

import hashlib
import json
import logging
from typing import Optional

from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from ..models.processed_event import ProcessedEvent

logger = logging.getLogger(__name__)


class EventRepository:
    """Repository for idempotency event tracking."""

    def __init__(self, db: Session) -> None:
        self.db = db

    # ------------------------------------------------------------------ #
    #  Read                                                                #
    # ------------------------------------------------------------------ #

    def check_event_processed(self, event_id: str) -> bool:
        """
        Return True if this event_id has already been successfully processed.

        Uses a lightweight existence query (no full row fetch needed).
        On any DB error, returns False so the message is processed normally
        (safer to risk a duplicate than to silently drop a notification).
        """
        try:
            exists = (
                self.db.query(ProcessedEvent.id)
                .filter(ProcessedEvent.event_id == event_id)
                .first()
            ) is not None
            if exists:
                logger.debug("Idempotency hit — event_id=%s already processed", event_id)
            return exists
        except Exception as exc:
            logger.error(
                "Error checking event_id=%s — assuming not processed: %s",
                event_id, exc,
            )
            return False

    def get_processed_event(self, event_id: str) -> Optional[ProcessedEvent]:
        """Return the full ProcessedEvent row, or None if not found."""
        try:
            return (
                self.db.query(ProcessedEvent)
                .filter(ProcessedEvent.event_id == event_id)
                .first()
            )
        except Exception as exc:
            logger.error("Error fetching event_id=%s: %s", event_id, exc)
            return None

    # ------------------------------------------------------------------ #
    #  Write                                                               #
    # ------------------------------------------------------------------ #

    def mark_event_processed(
        self,
        event_id:     str,
        event_type:   str,
        payload_hash: str,
    ) -> bool:
        """
        Insert a new processed-event record.

        Returns:
            True  — row inserted, this worker processed the event first.
            False — IntegrityError (UNIQUE violation), a concurrent consumer
                    already committed the same event_id.  Both cases are safe
                    to ACK at the RabbitMQ level.
        """
        try:
            record = ProcessedEvent(
                event_id=event_id,
                event_type=event_type,
                payload_hash=payload_hash,
            )
            self.db.add(record)
            self.db.commit()
            logger.debug("Marked event_id=%s as processed", event_id)
            return True

        except IntegrityError:
            self.db.rollback()
            logger.warning(
                "Concurrent duplicate detected for event_id=%s — "
                "another consumer already committed; safe to continue.",
                event_id,
            )
            return False

        except Exception as exc:
            self.db.rollback()
            logger.error(
                "Failed to mark event_id=%s as processed: %s",
                event_id, exc,
            )
            return False

    # ------------------------------------------------------------------ #
    #  Helpers                                                             #
    # ------------------------------------------------------------------ #

    @staticmethod
    def compute_payload_hash(payload: dict) -> str:
        """
        Compute a deterministic SHA-256 fingerprint of the event payload.

        Uses sort_keys=True so that key-ordering differences between
        equivalent payloads produce the same hash.  The `default=str`
        fallback serialises dates / custom objects without raising.
        """
        canonical = json.dumps(payload, sort_keys=True, ensure_ascii=True, default=str)
        return hashlib.sha256(canonical.encode()).hexdigest()
