"""
Unit tests for the template management API.
DB session and auth are mocked.
"""
import pytest
from datetime import datetime
from unittest.mock import MagicMock, patch

from fastapi.testclient import TestClient

from app.main import app
from app.api.admin import _require_auth


def make_message(id=1, code="ACCOUNT_CREATED_SMS", text="Bonjour {{ user_id }}"):
    m = MagicMock()
    m.id = id
    m.code = code
    m.message_text = text
    m.created_at = datetime(2026, 3, 27, 10, 0, 0)
    m.updated_at = None
    return m


@pytest.fixture(autouse=True)
def mock_auth():
    """Bypass auth for all tests using FastAPI dependency_overrides."""
    app.dependency_overrides[_require_auth] = lambda: None
    yield
    app.dependency_overrides.clear()


@pytest.fixture
def mock_repo():
    with patch("app.api.templates.get_db_session") as mock_db, \
         patch("app.api.templates.MessageRepository") as MockRepo:
        mock_db.return_value = MagicMock()
        yield MockRepo.return_value


@pytest.fixture
def client():
    return TestClient(app)


class TestListTemplates:
    def test_returns_all_templates(self, client, mock_repo):
        mock_repo.get_all.return_value = [
            make_message(1, "ACCOUNT_CREATED_SMS", "SMS créé"),
            make_message(2, "PAYMENT_SUCCESS_SMS", "Paiement ok"),
        ]
        resp = client.get("/admin/templates")
        assert resp.status_code == 200
        data = resp.json()
        assert len(data) == 2
        assert data[0]["code"] == "ACCOUNT_CREATED_SMS"
        assert data[1]["code"] == "PAYMENT_SUCCESS_SMS"

    def test_returns_empty_list(self, client, mock_repo):
        mock_repo.get_all.return_value = []
        resp = client.get("/admin/templates")
        assert resp.status_code == 200
        assert resp.json() == []


class TestGetTemplate:
    def test_returns_template_by_code(self, client, mock_repo):
        mock_repo.get_by_code.return_value = make_message(code="SYSTEM_ALERT_SMS")
        resp = client.get("/admin/templates/SYSTEM_ALERT_SMS")
        assert resp.status_code == 200
        assert resp.json()["code"] == "SYSTEM_ALERT_SMS"

    def test_returns_404_for_unknown_code(self, client, mock_repo):
        mock_repo.get_by_code.return_value = None
        resp = client.get("/admin/templates/UNKNOWN")
        assert resp.status_code == 404
        assert "introuvable" in resp.json()["detail"]


class TestCreateTemplate:
    def test_creates_new_template(self, client, mock_repo):
        mock_repo.get_by_code.return_value = None  # doesn't exist yet
        mock_repo.create.return_value = make_message(code="MY_NEW_CODE", text="Hello {{ user_id }}")
        resp = client.post("/admin/templates", json={
            "code": "MY_NEW_CODE",
            "message_text": "Hello {{ user_id }}",
        })
        assert resp.status_code == 201
        assert resp.json()["code"] == "MY_NEW_CODE"

    def test_returns_409_if_code_already_exists(self, client, mock_repo):
        mock_repo.get_by_code.return_value = make_message()  # already exists
        resp = client.post("/admin/templates", json={
            "code": "ACCOUNT_CREATED_SMS",
            "message_text": "duplicate",
        })
        assert resp.status_code == 409
        assert "existe déjà" in resp.json()["detail"]

    def test_returns_422_if_fields_missing(self, client, mock_repo):
        resp = client.post("/admin/templates", json={"code": "MISSING_TEXT"})
        assert resp.status_code == 422


class TestUpdateTemplate:
    def test_updates_existing_template(self, client, mock_repo):
        existing = make_message(code="ACCOUNT_CREATED_SMS", text="old text")
        updated = make_message(code="ACCOUNT_CREATED_SMS", text="new text")
        mock_repo.get_by_code.return_value = existing
        mock_repo.update.return_value = updated

        resp = client.patch("/admin/templates/ACCOUNT_CREATED_SMS", json={
            "message_text": "new text",
        })
        assert resp.status_code == 200
        assert resp.json()["message_text"] == "new text"

    def test_returns_404_if_not_found(self, client, mock_repo):
        mock_repo.get_by_code.return_value = None
        resp = client.patch("/admin/templates/GHOST", json={"message_text": "x"})
        assert resp.status_code == 404

    def test_calls_repo_update_with_correct_args(self, client, mock_repo):
        existing = make_message(id=5, code="PAYMENT_SUCCESS_SMS")
        mock_repo.get_by_code.return_value = existing
        mock_repo.update.return_value = make_message(id=5, text="updated")
        client.patch("/admin/templates/PAYMENT_SUCCESS_SMS", json={"message_text": "updated"})
        mock_repo.update.assert_called_once_with(5, message_text="updated")


class TestDeleteTemplate:
    def test_deletes_existing_template(self, client, mock_repo):
        mock_repo.get_by_code.return_value = make_message()
        resp = client.delete("/admin/templates/ACCOUNT_CREATED_SMS")
        assert resp.status_code == 204

    def test_returns_404_if_not_found(self, client, mock_repo):
        mock_repo.get_by_code.return_value = None
        resp = client.delete("/admin/templates/GHOST")
        assert resp.status_code == 404


class TestPreviewTemplate:
    def test_renders_template_with_variables(self, client, mock_repo):
        mock_repo.get_by_code.return_value = make_message(text="Bonjour {{ user_id }}, montant: {{ amount }}")
        resp = client.post("/admin/templates/PAYMENT_SUCCESS_SMS/preview", json={
            "variables": {"user_id": 42, "amount": "15 000 FCFA"},
        })
        assert resp.status_code == 200
        data = resp.json()
        assert data["rendered"] == "Bonjour 42, montant: 15 000 FCFA"
        assert data["code"] == "PAYMENT_SUCCESS_SMS"
        assert data["variables_used"]["user_id"] == 42

    def test_renders_with_no_variables(self, client, mock_repo):
        mock_repo.get_by_code.return_value = make_message(text="Message fixe")
        resp = client.post("/admin/templates/ACCOUNT_CREATED_SMS/preview", json={"variables": {}})
        assert resp.status_code == 200
        assert resp.json()["rendered"] == "Message fixe"

    def test_returns_404_for_unknown_template(self, client, mock_repo):
        mock_repo.get_by_code.return_value = None
        resp = client.post("/admin/templates/UNKNOWN/preview", json={"variables": {}})
        assert resp.status_code == 404

    def test_returns_422_for_invalid_jinja2_syntax(self, client, mock_repo):
        mock_repo.get_by_code.return_value = make_message(text="{% broken %}")
        resp = client.post("/admin/templates/BAD/preview", json={"variables": {}})
        assert resp.status_code == 422
        assert "Jinja2" in resp.json()["detail"]
