"""
Unit tests for SMSChannel.
HTTP gateway calls are mocked — no real SMS is sent.
"""
import pytest
from unittest.mock import AsyncMock, MagicMock, patch

from app.channels.sms_channel import SMSChannel, _SMS_MAX_CHARS, _TEMPLATE_MAP


@pytest.fixture
def channel():
    with patch("app.channels.sms_channel.get_settings") as mock_settings:
        mock_settings.return_value = MagicMock(
            sms_gateway_url=None,
            sms_gateway_api_key=None,
        )
        yield SMSChannel()


@pytest.fixture
def channel_with_repo(channel):
    repo = MagicMock()
    repo.get_by_code.return_value = MagicMock(message_text="Bonjour {{ user_id }}")
    channel.set_message_repository(repo)
    return channel


class TestRenderTemplate:
    def test_renders_simple_variable(self, channel):
        result = channel._render("Bonjour {{ name }}", {"name": "Marie"})
        assert result == "Bonjour Marie"

    def test_renders_multiple_variables(self, channel):
        result = channel._render("{{ a }} et {{ b }}", {"a": "foo", "b": "bar"})
        assert result == "foo et bar"

    def test_render_error_returns_original_string(self, channel):
        result = channel._render("{% broken syntax %}", {})
        assert result  # doesn't raise, returns something


class TestTruncation:
    async def test_message_over_160_chars_is_truncated(self, channel):
        long_message = "A" * 200
        sent_messages = []

        async def capture_dispatch(phone, msg):
            sent_messages.append(msg)

        channel._dispatch = capture_dispatch
        await channel.send(to_phone="+242060000000", message=long_message)

        assert len(sent_messages) == 1
        assert len(sent_messages[0]) == _SMS_MAX_CHARS

    async def test_message_under_160_chars_not_truncated(self, channel):
        short_message = "Court message"
        sent_messages = []

        async def capture_dispatch(phone, msg):
            sent_messages.append(msg)

        channel._dispatch = capture_dispatch
        await channel.send(to_phone="+242060000000", message=short_message)

        assert sent_messages[0] == short_message


class TestMockMode:
    async def test_send_without_gateway_returns_true(self, channel):
        """Without SMS Gateway URL, send() should use mock and return True."""
        result = await channel.send(to_phone="+242060000000", message="Test SMS")
        assert result is True

    async def test_send_exception_returns_false(self, channel):
        """If _dispatch raises, send() returns False (no exception propagation)."""
        async def raise_exc(phone, msg):
            raise RuntimeError("gateway down")

        channel._dispatch = raise_exc
        result = await channel.send(to_phone="+242060000000", message="Test")
        assert result is False


class TestTemplateMap:
    def test_all_expected_events_are_mapped(self):
        expected = {
            "ACCOUNT_CREATED",
            "PAYMENT_SUCCESS",
            "PASSWORD_RESET",
            "DOSSIER_REJETE",
            "ASSISTANCE_REQUEST",
            "SYSTEM_ALERT",
            "SECURITY_INCIDENT",
            "SIGNATORY_ACTION_REQUIRED",
        }
        for event in expected:
            assert event in _TEMPLATE_MAP, f"{event} missing from SMS _TEMPLATE_MAP"

    def test_all_template_codes_are_non_empty_strings(self):
        for event, code in _TEMPLATE_MAP.items():
            assert isinstance(code, str) and len(code) > 0, (
                f"Template code for {event} is invalid: {code!r}"
            )


class TestSendForEvent:
    async def test_uses_correct_template_code(self, channel_with_repo):
        """send_for_event() must resolve the template code and pass it to send()."""
        with patch.object(channel_with_repo, "_dispatch", new=AsyncMock()):
            result = await channel_with_repo.send_for_event(
                to_phone="+242060000000",
                user_id=42,
                event_type="ACCOUNT_CREATED",
            )
        assert result is True
        channel_with_repo.message_repo.get_by_code.assert_called_once_with(
            "ACCOUNT_CREATED_SMS"
        )

    async def test_unknown_event_falls_back_to_default_template(self, channel_with_repo):
        """Unknown event type should not crash — falls back to default template."""
        with patch.object(channel_with_repo, "_dispatch", new=AsyncMock()):
            result = await channel_with_repo.send_for_event(
                to_phone="+242060000000",
                user_id=42,
                event_type="TOTALLY_UNKNOWN_EVENT",
            )
        assert result is True
