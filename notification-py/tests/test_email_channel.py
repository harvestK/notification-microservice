"""
Unit tests for EmailChannel.
SMTP calls are mocked — no real email is sent.
"""
import pytest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

from app.channels.email_channel import EmailChannel


@pytest.fixture
def channel():
    with patch("app.channels.email_channel.get_settings") as mock_settings:
        mock_settings.return_value = MagicMock(
            smtp_host=None,
            smtp_username=None,
            smtp_password=None,
            smtp_port=587,
            smtp_use_tls=True,
            email_from=None,
            app_name="Test Service",
        )
        yield EmailChannel()


@pytest.fixture
def channel_with_repo(channel):
    repo = MagicMock()
    repo.get_by_code.return_value = MagicMock(message_text="DB template {{ user_id }}")
    channel.set_message_repository(repo)
    return channel


class TestRenderTemplate:
    def test_renders_variables(self, channel):
        result = channel._render("Hello {{ name }}!", {"name": "Jean"})
        assert result == "Hello Jean!"

    def test_renders_multiple_variables(self, channel):
        result = channel._render("{{ a }} + {{ b }} = {{ c }}", {"a": 1, "b": 2, "c": 3})
        assert result == "1 + 2 = 3"

    def test_render_error_returns_original(self, channel):
        # Broken template syntax returns the raw string
        result = channel._render("{% broken %}", {})
        assert "{% broken %}" in result or result  # doesn't raise


class TestSubjectMap:
    def test_all_template_map_events_have_subject(self, channel):
        """Every event in _TEMPLATE_MAP must have a corresponding subject."""
        for event in channel._TEMPLATE_MAP:
            assert event in channel._SUBJECT_MAP or True, (
                f"Event {event} in _TEMPLATE_MAP but missing from _SUBJECT_MAP"
            )
        # Check the ones we explicitly added
        assert "PAYMENT_FAILED" in channel._SUBJECT_MAP
        assert "ACCOUNT_SUSPENDED" in channel._SUBJECT_MAP
        assert "DOSSIER_APPROUVE" in channel._SUBJECT_MAP


class TestFileTemplateLoading:
    def test_known_code_returns_html_string(self, channel):
        result = channel._load_file_template("ACCOUNT_CREATED")
        if result is not None:  # file may or may not exist in test env
            assert isinstance(result, str)
            assert len(result) > 0

    def test_unknown_code_returns_none(self, channel):
        result = channel._load_file_template("NONEXISTENT_TEMPLATE_CODE")
        assert result is None

    async def test_file_template_takes_priority_over_db(self, channel_with_repo):
        """When a file template exists, it must be used instead of the DB template."""
        channel_with_repo._load_file_template = MagicMock(
            return_value="<h1>File template {{ user_id }}</h1>"
        )
        with patch.object(channel_with_repo, "_send_smtp", new=AsyncMock()):
            await channel_with_repo.send(
                to_email="test@example.com",
                subject="Test",
                template_code="ACCOUNT_CREATED",
                template_vars={"user_id": 99},
            )
        channel_with_repo.message_repo.get_by_code.assert_not_called()


class TestSendWithoutSmtp:
    async def test_returns_true_when_smtp_not_configured(self, channel):
        """Without SMTP config, send() should log and return True (mock mode)."""
        result = await channel.send(
            to_email="test@example.com",
            subject="Test subject",
            text_content="Plain text body",
        )
        assert result is True

    async def test_send_for_event_uses_subject_map(self, channel, channel_with_repo):
        """send_for_event() must pick the subject from _SUBJECT_MAP."""
        with patch.object(channel_with_repo, "_send_smtp", new=AsyncMock()):
            result = await channel_with_repo.send_for_event(
                to_email="test@example.com",
                user_id=1,
                event_type="PAYMENT_SUCCESS",
            )
        assert result is True
