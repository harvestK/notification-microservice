"""
NotificationService — business orchestration layer.

Responsibilities:
  - Idempotency check (via EventRepository).
  - Create a notification record in the DB.
  - Determine delivery channel and priority (from domain/events routing table).
  - Delegate sending to the appropriate channel (EmailChannel / SMSChannel).
  - Update notification status in the DB.
  - Expose send_manual_notification() for the F26.2 CDC requirement.

Decoupled from:
  - Transport (RabbitMQ, HTTP) — handled by consumers / api layers.
  - SMTP / SMS gateway internals — handled by channels layer.
  - SQLAlchemy session management — injected via set_repositories().
"""
import logging
import uuid
import time
from typing import Dict, Any, Optional

from ..config.settings import get_settings
from ..domain.notification import NotificationStatus, NotificationChannel, NotificationPriority
from ..domain.events import get_event_routing, get_template_code
from ..models.notification import Notification
from ..repositories.notification_repository import NotificationRepository
from ..repositories.message_repository import MessageRepository
from ..repositories.event_repository import EventRepository
from ..channels.email_channel import EmailChannel
from ..channels.sms_channel import SMSChannel
from ..utils.logging_config import NotificationLogger, DeliveryLogger, PerformanceLogger
from ..metrics import channel_delivery_total

logger = logging.getLogger(__name__)


class NotificationService:
    """Main orchestrator for the notification delivery pipeline."""

    def __init__(self) -> None:
        self.settings  = get_settings()

        # Repositories (injected via set_repositories)
        self.notification_repo: Optional[NotificationRepository] = None
        self.message_repo:      Optional[MessageRepository]      = None
        self.event_repo:        Optional[EventRepository]        = None

        # Delivery channels
        self.email_channel = EmailChannel()
        self.sms_channel   = SMSChannel()

        # CDC-compliance loggers
        self.notification_logger = NotificationLogger()
        self.delivery_logger     = DeliveryLogger()
        self.performance_logger  = PerformanceLogger()

    def set_repositories(
        self,
        notification_repo: NotificationRepository,
        message_repo:      MessageRepository,
        event_repo:        Optional[EventRepository] = None,
    ) -> None:
        """Inject all repositories and wire them into the delivery channels."""
        self.notification_repo = notification_repo
        self.message_repo      = message_repo
        self.event_repo        = event_repo
        self.email_channel.set_message_repository(message_repo)
        self.sms_channel.set_message_repository(message_repo)

    # ------------------------------------------------------------------ #
    #  Primary entry point (called by NotificationConsumer)               #
    # ------------------------------------------------------------------ #

    async def process_notification(self, message_data: Dict[str, Any]) -> bool:
        """
        Process a notification message from RabbitMQ.

        Idempotency flow:
            1. Extract event_id (or generate UUID surrogate).
            2. check_event_processed() — return True (skip) if already handled.
            3. Create DB record, route, send.
            4. On success mark_event_processed() so redeliveries are no-ops.
        """
        start = time.time()
        try:
            event   = message_data.get("event")
            payload = message_data.get("payload")
            user_id = payload.get("user_id") if payload else None
            phone   = payload.get("phone")   if payload else None

            if not event or not payload:
                logger.error("Invalid message (missing event or payload): %s", message_data)
                return False

            # ── Idempotency guard ──────────────────────────────────────
            event_id: str = message_data.get("event_id") or ""
            if not event_id:
                event_id = str(uuid.uuid4())
                logger.warning("Missing event_id — surrogate generated: %s", event_id)

            if self.event_repo:
                if self.event_repo.check_event_processed(event_id):
                    logger.info(
                        "IDEMPOTENT: event_id=%s (event=%s) already processed — skipping",
                        event_id, event,
                    )
                    return True
                payload_hash = EventRepository.compute_payload_hash(payload)
            else:
                payload_hash = ""
            # ──────────────────────────────────────────────────────────

            # Create DB record
            notification = self._create_record(event, payload, phone=phone)
            if not notification:
                logger.error("Failed to create notification record for event=%s", event)
                return False

            self.notification_logger.log_processing_start(event, user_id, notification.id)

            # Routing: event → (channel, priority) from domain table
            channel, priority = get_event_routing(event)

            # Send via channel(s)
            success = await self._send(notification, channel, priority, phone=phone)

            # Persist outcome
            if success:
                self.notification_repo.update_status(notification.id, NotificationStatus.SENT)
                self.notification_logger.log_processing_success(
                    event, user_id, notification.id, channel.value
                )
                if self.event_repo:
                    self.event_repo.mark_event_processed(event_id, event, payload_hash)
            else:
                self.notification_repo.update_status(
                    notification.id, NotificationStatus.FAILED, "Failed to send notification"
                )
                self.notification_logger.log_processing_failure(
                    event, user_id, notification.id, "Send failed"
                )

            self.performance_logger.log_processing_time(
                event, time.time() - start, notification.id
            )
            return success

        except Exception as exc:
            logger.error("Error processing notification: %s", exc)
            return False

    # ------------------------------------------------------------------ #
    #  F26.2 — Manual notification                                        #
    # ------------------------------------------------------------------ #

    async def send_manual_notification(
        self,
        user_id:    int,
        email:      str,
        message:    str,
        phone:      Optional[str] = None,
        event_type: str = "MANUAL_NOTIFICATION",
    ) -> bool:
        """Send an on-demand notification (CDC requirement F26.2)."""
        try:
            notification = self.notification_repo.create(
                user_id=user_id,
                email=email,
                event_type=event_type,
                message_code="MANUAL_NOTIFICATION",
                message_content=message,
            )

            email_ok = await self.email_channel.send(
                to_email=email,
                subject="Notification GUOT",
                text_content=message,
            )

            sms_ok = True
            if phone:
                sms_ok = await self.sms_channel.send(to_phone=phone, message=message)

            if email_ok and sms_ok:
                self.notification_repo.update_status(notification.id, NotificationStatus.SENT)
            else:
                self.notification_repo.update_status(
                    notification.id, NotificationStatus.FAILED,
                    "Failed to send manual notification",
                )

            return email_ok and sms_ok

        except Exception as exc:
            logger.error("Failed to send manual notification: %s", exc)
            return False

    # ------------------------------------------------------------------ #
    #  Private helpers                                                     #
    # ------------------------------------------------------------------ #

    def _create_record(self, event: str, payload: Dict[str, Any], phone: Optional[str] = None) -> Optional[Notification]:
        """Persist a PENDING notification record and return it."""
        try:
            user_id = payload.get("user_id")
            email   = payload.get("email")
            if not user_id:
                logger.error("Missing user_id in payload")
                return None

            template_code = get_template_code(event)
            tpl = self.message_repo.get_by_code(template_code) if self.message_repo else None
            raw = tpl.message_text if tpl else f"Notification for {event}"
            try:
                from jinja2 import Template
                vars_ = {
                    "user_id": user_id,
                    "email": email or "",
                    "event_type": event,
                    "base_url": self.settings.base_url,
                    "support_phone": self.settings.support_phone,
                }
                vars_.update(payload)   # payload wins for any duplicate key
                content = Template(raw).render(**vars_)
            except Exception:
                content = raw

            return self.notification_repo.create(
                user_id=user_id,
                email=email or "",
                event_type=event,
                message_code=template_code,
                message_content=content,
                phone=phone,
            )
        except Exception as exc:
            logger.error("Failed to create notification record: %s", exc)
            return None

    async def _send(
        self,
        notification: Notification,
        channel:      NotificationChannel,
        priority:     NotificationPriority,
        phone:        Optional[str] = None,
    ) -> bool:
        """Dispatch to the appropriate delivery channel(s)."""
        try:
            template_vars = {
                "user_id":         notification.user_id,
                "notification_id": notification.id,
                "event_type":      notification.event_type,
                "base_url":        self.settings.base_url,
                "support_phone":   self.settings.support_phone,
            }
            success = True

            if channel in (NotificationChannel.EMAIL, NotificationChannel.BOTH):
                try:
                    ok = await self.email_channel.send_for_event(
                        to_email=notification.email,
                        user_id=notification.user_id,
                        event_type=notification.event_type,
                        template_vars=template_vars,
                    )
                    self.delivery_logger.log_email_send(
                        notification.email, notification.event_type, notification.id, ok
                    )
                    self._emit_channel_metric("email", notification.event_type, ok)
                    success = success and ok
                except Exception as exc:
                    self.delivery_logger.log_email_send(
                        notification.email, notification.event_type, notification.id,
                        False, str(exc),
                    )
                    self._emit_channel_metric("email", notification.event_type, False)
                    success = False

            if channel in (NotificationChannel.SMS, NotificationChannel.BOTH):
                if phone:
                    try:
                        ok = await self.sms_channel.send_for_event(
                            to_phone=phone,
                            user_id=notification.user_id,
                            event_type=notification.event_type,
                            template_vars=template_vars,
                        )
                        self.delivery_logger.log_sms_send(
                            phone, notification.event_type, notification.id, ok
                        )
                        self._emit_channel_metric("sms", notification.event_type, ok)
                        success = success and ok
                    except Exception as exc:
                        self.delivery_logger.log_sms_send(
                            phone, notification.event_type, notification.id,
                            False, str(exc),
                        )
                        self._emit_channel_metric("sms", notification.event_type, False)
                        success = False
                else:
                    logger.info(
                        "No phone in payload for user %d — SMS skipped", notification.user_id
                    )

            return success

        except Exception as exc:
            logger.error("Failed to send notification %d: %s", notification.id, exc)
            return False

    def _emit_channel_metric(self, channel: str, event_type: str, ok: bool) -> None:
        """Increment the per-channel delivery counter for Prometheus."""
        channel_delivery_total.labels(
            channel=channel,
            event_type=event_type,
            status="success" if ok else "failure",
        ).inc()
