"""
Email delivery channel.

Responsibility: build and send SMTP emails, optionally rendering
Jinja2 templates fetched from the message repository.
No business logic — channel knows nothing about CDC events.
"""
import logging
import aiosmtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from email.utils import formataddr
from pathlib import Path
from typing import Optional, Dict, Any

from jinja2 import Template

from ..config.settings import get_settings
from ..repositories.message_repository import MessageRepository

logger = logging.getLogger(__name__)


class EmailChannel:
    """Async SMTP delivery channel."""

    # Email subject per CDC event type
    _SUBJECT_MAP: Dict[str, str] = {
        "ACCOUNT_CREATED":   "Bienvenue — Votre compte GUOT est créé",
        "PAYMENT_SUCCESS":   "Paiement confirmé — GUOT",
        "PASSWORD_RESET":    "Réinitialisation mot de passe — GUOT",
        "DOSSIER_REJETE":    "Attention — Votre dossier a été rejeté",
        "ASSISTANCE_REQUEST": "Demande d'assistance reçue — GUOT",
        "PAYMENT_FAILED":    "Échec de paiement — Action requise — GUOT",
        "ACCOUNT_SUSPENDED": "Votre compte a été suspendu — GUOT",
        "DOSSIER_APPROUVE":  "Votre dossier a été approuvé — GUOT",
    }

    # Event → template code mapping (email)
    _TEMPLATE_MAP: Dict[str, str] = {
        "ACCOUNT_CREATED":   "ACCOUNT_CREATED",
        "PAYMENT_SUCCESS":   "PAYMENT_SUCCESS",
        "PASSWORD_RESET":    "PASSWORD_RESET",
        "DOSSIER_REJETE":    "DOSSIER_REJETE",
        "ASSISTANCE_REQUEST": "ASSISTANCE_REQUEST",
        "PAYMENT_FAILED":    "PAYMENT_FAILED",
        "ACCOUNT_SUSPENDED": "ACCOUNT_SUSPENDED",
        "DOSSIER_APPROUVE":  "DOSSIER_APPROUVE",
    }

    # Template code → filesystem HTML file (under app/templates/emails/)
    # File templates take priority over DB templates for richer HTML rendering.
    _FILE_TEMPLATE_MAP: Dict[str, str] = {
        "ACCOUNT_CREATED":   "account_created.html",
        "PAYMENT_SUCCESS":   "payment_success.html",
        "PASSWORD_RESET":    "password_reset.html",
        "DOSSIER_REJETE":    "dossier_rejet.html",
        "ASSISTANCE_REQUEST": "assistance.html",
        "PAYMENT_FAILED":    "payment_failed.html",
        "ACCOUNT_SUSPENDED": "account_suspended.html",
        "DOSSIER_APPROUVE":  "dossier_approuve.html",
    }

    _TEMPLATES_DIR = Path(__file__).parent.parent / "templates" / "emails"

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
        to_email: str,
        subject: str,
        html_content: Optional[str] = None,
        text_content: Optional[str] = None,
        template_code: Optional[str] = None,
        template_vars: Optional[Dict[str, Any]] = None,
    ) -> bool:
        """
        Send an email.

        If template_code is provided and the message_repo is available,
        the template is fetched and rendered before sending.
        """
        try:
            if template_code:
                file_tpl = self._load_file_template(template_code)
                if file_tpl:
                    html_content = self._render(file_tpl, template_vars or {})
                elif self.message_repo:
                    tpl = self.message_repo.get_by_code(template_code)
                    if tpl:
                        rendered = self._render(tpl.message_text, template_vars or {})
                        if "<" in rendered and ">" in rendered:
                            html_content = rendered
                        else:
                            text_content = rendered

            msg = MIMEMultipart("alternative")
            msg["From"] = formataddr(
                (self.settings.app_name, self.settings.email_from or "noreply@guot.cg")
            )
            msg["To"]      = to_email
            msg["Subject"] = subject

            if text_content:
                msg.attach(MIMEText(text_content, "plain", "utf-8"))
            if html_content:
                msg.attach(MIMEText(html_content, "html",  "utf-8"))

            await self._send_smtp(msg, to_email)
            logger.info("Email sent to %s", to_email)
            return True

        except Exception as exc:
            logger.error("Failed to send email to %s: %s", to_email, exc)
            return False

    async def send_for_event(
        self,
        to_email: str,
        user_id: int,
        event_type: str,
        template_vars: Optional[Dict[str, Any]] = None,
    ) -> bool:
        """
        Send a notification email using the CDC event → template mapping.
        Convenience wrapper used by NotificationService.
        """
        template_code = self._TEMPLATE_MAP.get(event_type, "ACCOUNT_CREATED")
        subject       = self._SUBJECT_MAP.get(event_type, f"Notification GUOT — {event_type}")

        vars_ = dict(template_vars or {})
        vars_["user_id"] = user_id

        return await self.send(
            to_email=to_email,
            subject=subject,
            template_code=template_code,
            template_vars=vars_,
        )

    # ------------------------------------------------------------------ #
    #  Private helpers                                                     #
    # ------------------------------------------------------------------ #

    def _load_file_template(self, template_code: str) -> Optional[str]:
        """Load a rich HTML template from the filesystem, or return None if not found."""
        filename = self._FILE_TEMPLATE_MAP.get(template_code)
        if not filename:
            return None
        path = self._TEMPLATES_DIR / filename
        try:
            return path.read_text(encoding="utf-8")
        except FileNotFoundError:
            return None

    def _render(self, template_str: str, variables: Dict[str, Any]) -> str:
        try:
            return Template(template_str).render(**variables)
        except Exception as exc:
            logger.error("Template render error: %s", exc)
            return template_str

    async def _send_smtp(self, msg: MIMEMultipart, to_email: str) -> None:
        if not all([
            self.settings.smtp_host,
            self.settings.smtp_username,
            self.settings.smtp_password,
        ]):
            logger.warning("SMTP not configured — skipping actual send")
            return

        await aiosmtplib.send(
            msg,
            hostname=self.settings.smtp_host,
            port=self.settings.smtp_port,
            username=self.settings.smtp_username,
            password=self.settings.smtp_password,
            start_tls=self.settings.smtp_use_tls,
        )
