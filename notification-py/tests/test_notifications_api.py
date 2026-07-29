"""
Unit tests for the notification history API.
The DB session is mocked — no real database required.
"""
import pytest
from datetime import datetime
from unittest.mock import MagicMock, patch

from fastapi.testclient import TestClient

from app.main import app
from app.api.auth import require_api_key
from app.domain.notification import NotificationStatus


def make_db_notification(**kwargs):
    defaults = dict(
        id=1,
        user_id=42,
        email="user@example.com",
        phone=None,
        event_type="ACCOUNT_CREATED",
        message_code="ACCOUNT_CREATED",
        status=NotificationStatus.SENT,
        message_content="Bienvenue",
        error_message=None,
        retry_count=0,
        created_at=datetime(2026, 3, 27, 12, 0, 0),
        sent_at=datetime(2026, 3, 27, 12, 0, 1),
    )
    defaults.update(kwargs)
    n = MagicMock()
    for k, v in defaults.items():
        setattr(n, k, v)
    return n


@pytest.fixture
def client():
    """TestClient with API key auth bypassed (tests business logic, not auth)."""
    app.dependency_overrides[require_api_key] = lambda: None
    yield TestClient(app)
    app.dependency_overrides.clear()


@pytest.fixture
def mock_repo():
    with patch("app.api.notifications.get_db_session") as mock_db, \
         patch("app.api.notifications.NotificationRepository") as MockRepo:
        mock_db.return_value = MagicMock()
        repo_instance = MockRepo.return_value
        yield repo_instance


class TestListNotifications:

    def test_returns_empty_list(self, client, mock_repo):
        mock_repo.list_all.return_value = []
        resp = client.get("/notifications")
        assert resp.status_code == 200
        assert resp.json() == []

    def test_returns_serialized_notifications(self, client, mock_repo):
        mock_repo.list_all.return_value = [make_db_notification()]
        resp = client.get("/notifications")
        assert resp.status_code == 200
        data = resp.json()
        assert len(data) == 1
        assert data[0]["id"] == 1
        assert data[0]["user_id"] == 42
        assert data[0]["status"] == "sent"
        assert data[0]["event_type"] == "ACCOUNT_CREATED"

    def test_user_id_filter_passed_to_repo(self, client, mock_repo):
        mock_repo.list_all.return_value = []
        client.get("/notifications?user_id=99")
        mock_repo.list_all.assert_called_once()
        kwargs = mock_repo.list_all.call_args.kwargs
        assert kwargs["user_id"] == 99

    def test_status_filter_passed_to_repo(self, client, mock_repo):
        mock_repo.list_all.return_value = []
        client.get("/notifications?status=failed")
        kwargs = mock_repo.list_all.call_args.kwargs
        assert kwargs["status"] == "failed"

    def test_event_type_filter_passed_to_repo(self, client, mock_repo):
        mock_repo.list_all.return_value = []
        client.get("/notifications?event_type=PAYMENT_SUCCESS")
        kwargs = mock_repo.list_all.call_args.kwargs
        assert kwargs["event_type"] == "PAYMENT_SUCCESS"

    def test_pagination_params_passed_to_repo(self, client, mock_repo):
        mock_repo.list_all.return_value = []
        client.get("/notifications?limit=10&offset=20")
        kwargs = mock_repo.list_all.call_args.kwargs
        assert kwargs["limit"] == 10
        assert kwargs["offset"] == 20

    def test_limit_above_200_rejected(self, client, mock_repo):
        mock_repo.list_all.return_value = []
        resp = client.get("/notifications?limit=999")
        assert resp.status_code == 422  # validation error

    def test_phone_field_included_when_set(self, client, mock_repo):
        mock_repo.list_all.return_value = [
            make_db_notification(phone="+242060000000")
        ]
        resp = client.get("/notifications")
        assert resp.json()[0]["phone"] == "+242060000000"

    def test_timestamps_serialized_as_iso(self, client, mock_repo):
        mock_repo.list_all.return_value = [make_db_notification()]
        resp = client.get("/notifications")
        data = resp.json()[0]
        assert "2026-03-27" in data["created_at"]
        assert "2026-03-27" in data["sent_at"]


class TestGetNotification:

    def test_returns_notification_by_id(self, client, mock_repo):
        mock_repo.get_by_id.return_value = make_db_notification(id=5)
        resp = client.get("/notifications/5")
        assert resp.status_code == 200
        assert resp.json()["id"] == 5

    def test_returns_404_when_not_found(self, client, mock_repo):
        mock_repo.get_by_id.return_value = None
        resp = client.get("/notifications/9999")
        assert resp.status_code == 404
        assert "introuvable" in resp.json()["detail"]

    def test_error_message_included_for_failed(self, client, mock_repo):
        mock_repo.get_by_id.return_value = make_db_notification(
            status=NotificationStatus.FAILED,
            error_message="SMTP timeout",
        )
        resp = client.get("/notifications/1")
        assert resp.json()["error_message"] == "SMTP timeout"
        assert resp.json()["status"] == "failed"


class TestApiKeyAuth:
    """Verify that /notifications enforces API key authentication."""

    def test_returns_503_when_api_key_not_configured(self):
        """No API_KEY env var → 503 (auth disabled by default)."""
        raw_client = TestClient(app)
        resp = raw_client.get("/notifications")
        assert resp.status_code == 503

    def test_returns_401_when_header_missing_but_key_is_set(self, monkeypatch):
        """API_KEY set but no header → 401."""
        monkeypatch.setenv("API_KEY", "secret-key")
        from app.config import settings as settings_module
        settings_module._settings = None  # force reload
        raw_client = TestClient(app)
        resp = raw_client.get("/notifications")
        assert resp.status_code == 401
        settings_module._settings = None  # cleanup

    def test_returns_403_on_wrong_key(self, monkeypatch):
        """Wrong key value → 403."""
        monkeypatch.setenv("API_KEY", "secret-key")
        from app.config import settings as settings_module
        settings_module._settings = None
        raw_client = TestClient(app)
        resp = raw_client.get("/notifications", headers={"X-API-Key": "wrong-key"})
        assert resp.status_code == 403
        settings_module._settings = None

    def test_returns_200_with_correct_key(self, monkeypatch):
        """Correct key → access granted."""
        monkeypatch.setenv("API_KEY", "secret-key")
        from app.config import settings as settings_module
        settings_module._settings = None
        with patch("app.api.notifications.get_db_session") as mock_db, \
             patch("app.api.notifications.NotificationRepository") as MockRepo:
            mock_db.return_value = MagicMock()
            MockRepo.return_value.list_all.return_value = []
            raw_client = TestClient(app)
            resp = raw_client.get("/notifications", headers={"X-API-Key": "secret-key"})
        assert resp.status_code == 200
        settings_module._settings = None
