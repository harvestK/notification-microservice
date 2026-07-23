"""
Tests for the event routing domain table.
These are pure unit tests — no mocks, no I/O.
"""
import pytest

from app.domain.events import get_event_routing, get_template_code, EVENT_ROUTING, EVENT_TEMPLATE_CODES
from app.domain.notification import NotificationChannel, NotificationPriority


class TestGetEventRouting:
    def test_account_created_routes_to_email(self):
        channel, priority = get_event_routing("ACCOUNT_CREATED")
        assert channel == NotificationChannel.EMAIL
        assert priority == NotificationPriority.MEDIUM

    def test_payment_success_routes_to_both(self):
        channel, priority = get_event_routing("PAYMENT_SUCCESS")
        assert channel == NotificationChannel.BOTH
        assert priority == NotificationPriority.HIGH

    def test_dossier_rejete_is_critical_both(self):
        channel, priority = get_event_routing("DOSSIER_REJETE")
        assert channel == NotificationChannel.BOTH
        assert priority == NotificationPriority.CRITICAL

    def test_security_incident_is_critical_both(self):
        channel, priority = get_event_routing("SECURITY_INCIDENT")
        assert channel == NotificationChannel.BOTH
        assert priority == NotificationPriority.CRITICAL

    def test_system_alert_routes_to_both(self):
        channel, priority = get_event_routing("SYSTEM_ALERT")
        assert channel == NotificationChannel.BOTH

    def test_password_reset_routes_to_both(self):
        channel, priority = get_event_routing("PASSWORD_RESET")
        assert channel == NotificationChannel.BOTH
        assert priority == NotificationPriority.HIGH

    def test_signatory_action_required_routes_to_both(self):
        channel, priority = get_event_routing("SIGNATORY_ACTION_REQUIRED")
        assert channel == NotificationChannel.BOTH

    def test_unknown_event_returns_email_default(self):
        channel, priority = get_event_routing("UNKNOWN_EVENT_XYZ")
        assert channel == NotificationChannel.EMAIL
        assert priority == NotificationPriority.MEDIUM

    def test_all_routed_events_have_valid_channel(self):
        valid_channels = set(NotificationChannel)
        for event, (channel, _) in EVENT_ROUTING.items():
            assert channel in valid_channels, f"{event} has invalid channel {channel}"

    def test_all_routed_events_have_valid_priority(self):
        valid_priorities = set(NotificationPriority)
        for event, (_, priority) in EVENT_ROUTING.items():
            assert priority in valid_priorities, f"{event} has invalid priority {priority}"


class TestGetTemplateCode:
    def test_known_event_returns_correct_code(self):
        assert get_template_code("ACCOUNT_CREATED") == "ACCOUNT_CREATED"
        assert get_template_code("PAYMENT_SUCCESS") == "PAYMENT_SUCCESS"
        assert get_template_code("PASSWORD_RESET") == "PASSWORD_RESET"

    def test_unknown_event_returns_default(self):
        code = get_template_code("TOTALLY_UNKNOWN_EVENT")
        assert code == "ACCOUNT_CREATED"  # default fallback

    def test_all_template_codes_are_strings(self):
        for event, code in EVENT_TEMPLATE_CODES.items():
            assert isinstance(code, str), f"{event} template code is not a string"
            assert len(code) > 0, f"{event} template code is empty"
