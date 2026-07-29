"""
Unit tests for NotificationService.
All external I/O (DB, email, SMS) is mocked via fixtures in conftest.py.
"""
import pytest
from unittest.mock import AsyncMock, MagicMock, patch, call

from app.domain.notification import NotificationStatus
from tests.conftest import make_notification


class TestProcessNotification:

    async def test_happy_path_email_only(self, notification_service, mock_notification_repo):
        """ACCOUNT_CREATED (email-only) — record created, email sent, status → SENT."""
        msg = {
            "event_id": "evt-001",
            "event": "ACCOUNT_CREATED",
            "payload": {"user_id": 42, "email": "user@example.com"},
        }
        result = await notification_service.process_notification(msg)

        assert result is True
        notification_service._mock_email.send_for_event.assert_awaited_once()
        notification_service._mock_sms.send_for_event.assert_not_awaited()
        mock_notification_repo.update_status.assert_called_once_with(
            mock_notification_repo.create.return_value.id,
            NotificationStatus.SENT,
        )

    async def test_both_channels_when_phone_provided(self, notification_service):
        """PAYMENT_SUCCESS with phone → email AND SMS both called."""
        msg = {
            "event_id": "evt-002",
            "event": "PAYMENT_SUCCESS",
            "payload": {
                "user_id": 42,
                "email": "user@example.com",
                "phone": "+242060000000",
            },
        }
        result = await notification_service.process_notification(msg)

        assert result is True
        notification_service._mock_email.send_for_event.assert_awaited_once()
        notification_service._mock_sms.send_for_event.assert_awaited_once()

    async def test_sms_skipped_without_phone(self, notification_service):
        """PAYMENT_SUCCESS without phone → SMS skipped, email still sent."""
        msg = {
            "event_id": "evt-003",
            "event": "PAYMENT_SUCCESS",
            "payload": {"user_id": 42, "email": "user@example.com"},
        }
        result = await notification_service.process_notification(msg)

        assert result is True
        notification_service._mock_email.send_for_event.assert_awaited_once()
        notification_service._mock_sms.send_for_event.assert_not_awaited()

    async def test_missing_event_field_returns_false(self, notification_service):
        """Message without 'event' key is invalid → return False."""
        msg = {"payload": {"user_id": 42, "email": "user@example.com"}}
        result = await notification_service.process_notification(msg)
        assert result is False

    async def test_missing_payload_returns_false(self, notification_service):
        """Message without 'payload' key is invalid → return False."""
        msg = {"event": "ACCOUNT_CREATED"}
        result = await notification_service.process_notification(msg)
        assert result is False

    async def test_idempotent_duplicate_is_skipped(
        self, notification_service, mock_event_repo
    ):
        """Duplicate event_id → early return True, no notification sent."""
        mock_event_repo.check_event_processed.return_value = True

        msg = {
            "event_id": "already-processed",
            "event": "ACCOUNT_CREATED",
            "payload": {"user_id": 42, "email": "user@example.com"},
        }
        result = await notification_service.process_notification(msg)

        assert result is True
        notification_service._mock_email.send_for_event.assert_not_awaited()
        notification_service._mock_sms.send_for_event.assert_not_awaited()

    async def test_surrogate_event_id_generated_when_missing(
        self, notification_service
    ):
        """Missing event_id → surrogate UUID generated, processing continues."""
        msg = {
            "event": "ACCOUNT_CREATED",
            "payload": {"user_id": 42, "email": "user@example.com"},
        }
        result = await notification_service.process_notification(msg)
        assert result is True

    async def test_email_failure_marks_record_failed(
        self, notification_service, mock_notification_repo
    ):
        """Email channel failure → status set to FAILED."""
        notification_service._mock_email.send_for_event = AsyncMock(return_value=False)

        msg = {
            "event_id": "evt-fail",
            "event": "ACCOUNT_CREATED",
            "payload": {"user_id": 42, "email": "user@example.com"},
        }
        result = await notification_service.process_notification(msg)

        assert result is False
        mock_notification_repo.update_status.assert_called_once_with(
            mock_notification_repo.create.return_value.id,
            NotificationStatus.FAILED,
            "Failed to send notification",
        )

    async def test_event_marked_processed_on_success(
        self, notification_service, mock_event_repo
    ):
        """Successful delivery → event_id recorded in events table."""
        msg = {
            "event_id": "evt-mark",
            "event": "ACCOUNT_CREATED",
            "payload": {"user_id": 42, "email": "user@example.com"},
        }
        await notification_service.process_notification(msg)
        mock_event_repo.mark_event_processed.assert_called_once()

    async def test_event_not_marked_processed_on_failure(
        self, notification_service, mock_event_repo
    ):
        """Failed delivery → event_id NOT recorded (retry should be possible)."""
        notification_service._mock_email.send_for_event = AsyncMock(return_value=False)
        msg = {
            "event_id": "evt-fail-no-mark",
            "event": "ACCOUNT_CREATED",
            "payload": {"user_id": 42, "email": "user@example.com"},
        }
        await notification_service.process_notification(msg)
        mock_event_repo.mark_event_processed.assert_not_called()


class TestSendManualNotification:

    async def test_email_only_manual(self, notification_service, mock_notification_repo):
        """Manual notification without phone → email only, status SENT."""
        result = await notification_service.send_manual_notification(
            user_id=1, email="ops@example.com", message="Test message"
        )
        assert result is True
        notification_service._mock_email.send.assert_awaited_once()
        notification_service._mock_sms.send.assert_not_awaited()
        mock_notification_repo.update_status.assert_called_once_with(
            mock_notification_repo.create.return_value.id,
            NotificationStatus.SENT,
        )

    async def test_email_and_sms_manual_with_phone(self, notification_service):
        """Manual notification with phone → email + SMS both sent."""
        result = await notification_service.send_manual_notification(
            user_id=1,
            email="ops@example.com",
            message="Test message",
            phone="+242060000000",
        )
        assert result is True
        notification_service._mock_email.send.assert_awaited_once()
        notification_service._mock_sms.send.assert_awaited_once()

    async def test_manual_returns_false_on_email_failure(self, notification_service):
        """Email failure → returns False."""
        notification_service._mock_email.send = AsyncMock(return_value=False)
        result = await notification_service.send_manual_notification(
            user_id=1, email="ops@example.com", message="Test"
        )
        assert result is False
