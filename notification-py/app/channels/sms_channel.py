"""
SMS delivery channel.

Responsibility: render and dispatch SMS messages via an HTTP gateway
(or a mock for development).  No business logic.
"""
import asyncio
import logging
from typing import Optional, Dict, Any

import httpx
from jinja2 import Template

from ..config.settings import get_settings
from ..repositories.message_repository import MessageRepository

logger = logging.getLogger(__name__)

_SMS_MAX_CHARS = 160

# Event → SMS template code
_TEMPLATE_MAP: Dict[str, str] = {
    "ACCOUNT_CREATED":           "ACCOUNT_CREATED_SMS",
    "PAYMENT_SUCCESS":           "PAYMENT_SUCCESS_SMS",
    "PASSWORD_RESET":            "PASSWORD_RESET_SMS",
    "DOSSIER_REJETE":            "ALERT_DOSSIER",
    "ASSISTANCE_REQUEST":        "ASSISTANCE_SMS",
    "SYSTEM_ALERT":              "SYSTEM_ALERT_SMS",
    "SECURITY_INCIDENT":         "SECURITY_INCIDENT_SMS",
    "SIGNATORY_ACTION_REQUIRED": "SIGNATORY_ACTION_REQUIRED_SMS",
}


class SMSChannel:
    """Async HTTP SMS gateway delivery channel."""

    def __init__(self) -> None:
        self.settings = get_settings()
        self.message_repo: Optional[MessageRepository] = None

    def set_message_repository(self, message_repo: MessageRepository) -> None:
        """Inject the template repository (called by the service layer)."""
        self.message_repo = message_repo

    # ------------------------------------------------------------------ #
    #  Public API                                                          #
    # ------------------------------------------------------------------ #

    async def send(
        self,
        to_phone: str,
        message: str,
        template_code: Optional[str] = None,
        template_vars: Optional[Dict[str, Any]] = None,
    ) -> bool:
        """
        Send an SMS message.

        If template_code is supplied and the message_repo is available,
        the template is fetched and rendered before sending.
        """
        try:
            if template_code and self.message_repo:
                tpl = self.message_repo.get_by_code(template_code)
                if tpl:
                    message = self._render(tpl.message_text, template_vars or {})

            if len(message) > _SMS_MAX_CHARS:
                logger.warning(
                    "SMS too long (%d chars) — truncating to %d",
                    len(message), _SMS_MAX_CHARS,
                )
                message = message[:_SMS_MAX_CHARS]

            await self._dispatch(to_phone, message)
            logger.info("SMS sent to %s", to_phone)
            return True

        except Exception as exc:
            logger.error("Failed to send SMS to %s: %s", to_phone, exc)
            return False

    async def send_for_event(
        self,
        to_phone: str,
        user_id: int,
        event_type: str,
        template_vars: Optional[Dict[str, Any]] = None,
    ) -> bool:
        """
        Send a notification SMS using the CDC event → template mapping.
        Convenience wrapper used by NotificationService.
        """
        template_code = _TEMPLATE_MAP.get(event_type, "ACCOUNT_CREATED_SMS")
        vars_ = dict(template_vars or {})
        vars_["user_id"] = user_id

        return await self.send(
            to_phone=to_phone,
            message="",             # will be populated from template
            template_code=template_code,
            template_vars=vars_,
        )

    # ------------------------------------------------------------------ #
    #  Private helpers                                                     #
    # ------------------------------------------------------------------ #

    def _render(self, template_str: str, variables: Dict[str, Any]) -> str:
        try:
            return Template(template_str).render(**variables)
        except Exception as exc:
            logger.error("SMS template render error: %s", exc)
            return template_str

    async def _dispatch(self, to_phone: str, message: str) -> None:
        """Route to real gateway or mock depending on configuration."""
        if not self.settings.sms_gateway_url:
            await self._mock(to_phone, message)
            return

        async with httpx.AsyncClient() as client:
            response = await client.post(
                self.settings.sms_gateway_url,
                json={
                    "to":      to_phone,
                    "message": message,
                    "api_key": self.settings.sms_gateway_api_key,
                },
                timeout=30.0,
            )

        if response.status_code == 200:
            result = response.json()
            if not result.get("success", False):
                raise Exception(
                    f"SMS Gateway error: {result.get('error', 'Unknown')}"
                )
        else:
            raise Exception(f"SMS Gateway HTTP error: {response.status_code}")

    async def _mock(self, to_phone: str, message: str) -> None:
        """Development mock — logs the SMS instead of sending it."""
        logger.info("MOCK SMS → %s: '%s'", to_phone, message)
        await asyncio.sleep(0.1)
