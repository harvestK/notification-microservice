"""
Shared pytest fixtures for the notification microservice test suite.
All external dependencies (DB, RabbitMQ, SMTP, SMS gateway) are mocked.
"""
import pytest
from unittest.mock import AsyncMock, MagicMock, patch

from app.domain.notification import NotificationStatus, NotificationChannel, NotificationPriority
from app.models.notification import Notification
from app.services.notification_service import NotificationService


# ---------------------------------------------------------------------------
# Fake domain objects
# ---------------------------------------------------------------------------

def make_notification(
    id=1,
    user_id=42,
    email="user@example.com",
    phone=None,
    event_type="ACCOUNT_CREATED",
    status=NotificationStatus.PENDING,
):
    n = MagicMock(spec=Notification)
    n.id = id
    n.user_id = user_id
    n.email = email
    n.phone = phone
    n.event_type = event_type
    n.status = status
    return n


def make_template(code="ACCOUNT_CREATED", text="Bonjour {{ user_id }}"):
    tpl = MagicMock()
    tpl.code = code
    tpl.message_text = text
    return tpl


# ---------------------------------------------------------------------------
# Repository fixtures
# ---------------------------------------------------------------------------

@pytest.fixture
def mock_notification_repo():
    repo = MagicMock()
    repo.create.return_value = make_notification()
    repo.update_status.return_value = None
    return repo


@pytest.fixture
def mock_message_repo():
    repo = MagicMock()
    repo.get_by_code.return_value = make_template()
    return repo


@pytest.fixture
def mock_event_repo():
    repo = MagicMock()
    repo.check_event_processed.return_value = False
    repo.mark_event_processed.return_value = None
    repo.compute_payload_hash = MagicMock(return_value="hash123")
    return repo


# ---------------------------------------------------------------------------
# Service fixture — wired with mock repos and mock channels
# ---------------------------------------------------------------------------

@pytest.fixture
def notification_service(mock_notification_repo, mock_message_repo, mock_event_repo):
    with patch("app.services.notification_service.EmailChannel") as MockEmail, \
         patch("app.services.notification_service.SMSChannel") as MockSMS:

        mock_email = MockEmail.return_value
        mock_email.send_for_event = AsyncMock(return_value=True)
        mock_email.send = AsyncMock(return_value=True)
        mock_email.set_message_repository = MagicMock()

        mock_sms = MockSMS.return_value
        mock_sms.send_for_event = AsyncMock(return_value=True)
        mock_sms.send = AsyncMock(return_value=True)
        mock_sms.set_message_repository = MagicMock()

        svc = NotificationService()
        svc.set_repositories(mock_notification_repo, mock_message_repo, mock_event_repo)

        # Expose mocks for assertions
        svc._mock_email = mock_email
        svc._mock_sms = mock_sms

        yield svc
