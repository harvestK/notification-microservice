"""
IntegrationService — adapter between external GUOT microservices and
the notification pipeline.

Maps raw microservice events (DI, AFI, Transport …) to CDC notification
events understood by NotificationService.  The event catalogue and the
microservice→CDC mapping table live in app/domain/events.py.
"""
import logging
from typing import Dict, Any, Optional

from ..config.settings import get_settings
from ..domain.events import MICROSERVICE_EVENT_MAP
from ..services.notification_service import NotificationService

logger = logging.getLogger(__name__)


class IntegrationService:
    """Convert and forward events from other GUOT microservices."""

    def __init__(self) -> None:
        self.settings = get_settings()
        self.notification_service: Optional[NotificationService] = None

    def set_notification_service(self, notification_service: NotificationService) -> None:
        self.notification_service = notification_service

    # ------------------------------------------------------------------ #
    #  Primary entry point                                                 #
    # ------------------------------------------------------------------ #

    async def process_microservice_event(self, event_data: Dict[str, Any]) -> bool:
        """
        Receive a raw microservice event, convert it to a CDC notification,
        and forward it to NotificationService.
        """
        try:
            microservice = event_data.get("microservice")
            event_type   = event_data.get("event")
            payload      = event_data.get("payload")

            if not all([microservice, event_type, payload]):
                logger.error("Invalid microservice event format: %s", event_data)
                return False

            logger.info("Processing %s event: %s", microservice, event_type)

            notification_data = self._to_cdc_notification(event_type, payload)
            if notification_data:
                success = await self.notification_service.process_notification(notification_data)
                logger.info(
                    "Processed %s:%s → %s",
                    microservice, event_type, "SUCCESS" if success else "FAILED",
                )
                return success

            logger.warning("No CDC mapping for %s:%s — skipped", microservice, event_type)
            return True   # Not an error; just no notification needed

        except Exception as exc:
            logger.error("Error processing microservice event: %s", exc)
            return False

    # ------------------------------------------------------------------ #
    #  Conversion                                                          #
    # ------------------------------------------------------------------ #

    def _to_cdc_notification(
        self,
        event_type: str,
        payload:    Dict[str, Any],
    ) -> Optional[Dict[str, Any]]:
        """
        Look up the domain mapping table and call the right extractor.
        Returns a CDC-format dict or None if the event has no notification mapping.
        """
        try:
            mapping = MICROSERVICE_EVENT_MAP.get(event_type)
            if not mapping:
                logger.warning("No CDC mapping for event: %s", event_type)
                return None

            cdc_event, extractor_name = mapping
            extractor = getattr(self, extractor_name, None)
            if not extractor:
                logger.error("Missing extractor method: %s", extractor_name)
                return None

            return {"event": cdc_event, "payload": extractor(payload)}

        except Exception as exc:
            logger.error("Error converting event %s to CDC: %s", event_type, exc)
            return None

    # ------------------------------------------------------------------ #
    #  Payload extractors (one per microservice domain)                   #
    # ------------------------------------------------------------------ #

    def extract_user_from_di_de(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "user_id":          payload.get("importateur_id") or payload.get("exportateur_id"),
            "email":            payload.get("email"),
            "phone":            payload.get("phone"),
            "reference":        payload.get("reference"),
            "type_declaration": payload.get("type", "DI"),
        }

    def extract_user_from_transport(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "user_id":        payload.get("transporteur_id") or payload.get("importateur_id"),
            "email":          payload.get("email"),
            "phone":          payload.get("phone"),
            "reference":      payload.get("ti_reference") or payload.get("te_reference"),
            "type_transport": payload.get("type", "TI"),
        }

    def extract_user_from_assurance(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "user_id":        payload.get("assure_id") or payload.get("importateur_id"),
            "email":          payload.get("email"),
            "phone":          payload.get("phone"),
            "reference":      payload.get("police_number"),
            "type_assurance": payload.get("type", "AFI"),
        }

    def extract_user_from_facturation(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "user_id":        payload.get("client_id"),
            "email":          payload.get("email"),
            "phone":          payload.get("phone"),
            "invoice_number": payload.get("invoice_number"),
            "amount":         payload.get("amount"),
            "due_date":       payload.get("due_date"),
        }

    def extract_payment_details(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "user_id":           payload.get("payer_id"),
            "email":             payload.get("email"),
            "phone":             payload.get("phone"),
            "payment_reference": payload.get("payment_reference"),
            "amount":            payload.get("amount"),
            "payment_method":    payload.get("payment_method"),
            "service_name":      payload.get("service_name"),
        }

    def extract_rejection_details(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "user_id":           payload.get("user_id") or payload.get("importateur_id"),
            "email":             payload.get("email"),
            "phone":             payload.get("phone"),
            "dossier_reference": payload.get("reference"),
            "motif_rejet":       payload.get("rejection_reason") or payload.get("motif"),
            "rejet_date":        payload.get("rejection_date"),
        }

    def extract_user_from_auth(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "user_id":     payload.get("user_id"),
            "email":       payload.get("email"),
            "phone":       payload.get("phone"),
            "username":    payload.get("username"),
            "reset_token": payload.get("reset_token"),
        }

    # ------------------------------------------------------------------ #
    #  High-level helpers (CDC F26.1 / admin)                             #
    # ------------------------------------------------------------------ #

    async def send_signatory_notification(
        self, dossier_id: int, signatory_id: int, action_required: str
    ) -> bool:
        """Send an action-required notification to a signatory (F26.1)."""
        try:
            details = await self._get_signatory_details(signatory_id)
            if not details:
                logger.error("Signatory not found: %d", signatory_id)
                return False

            return await self.notification_service.process_notification({
                "event": "SIGNATORY_ACTION_REQUIRED",
                "payload": {
                    "user_id":         signatory_id,
                    "email":           details.get("email"),
                    "phone":           details.get("phone"),
                    "dossier_id":      dossier_id,
                    "action_required": action_required,
                    "signatory_name":  details.get("name"),
                },
            })
        except Exception as exc:
            logger.error("Error sending signatory notification: %s", exc)
            return False

    async def send_admin_alert(self, alert_type: str, details: Dict[str, Any]) -> bool:
        """Broadcast an alert to all GUOT administrators (CDC requirement)."""
        try:
            admins = await self._get_admin_contacts()
            success_count = 0
            for admin in admins:
                ok = await self.notification_service.process_notification({
                    "event": alert_type,
                    "payload": {
                        "user_id":       admin.get("user_id"),
                        "email":         admin.get("email"),
                        "phone":         admin.get("phone"),
                        "alert_type":    alert_type,
                        "alert_details": details,
                        "admin_name":    admin.get("name"),
                    },
                })
                if ok:
                    success_count += 1
            logger.info("Admin alert sent to %d/%d admins", success_count, len(admins))
            return success_count > 0
        except Exception as exc:
            logger.error("Error sending admin alert: %s", exc)
            return False

    # Placeholder lookups — implement via user-service calls in production
    async def _get_signatory_details(self, signatory_id: int) -> Optional[Dict[str, Any]]:
        return {
            "user_id": signatory_id,
            "email":   f"signataire{signatory_id}@guot.cg",
            "phone":   f"+24212345678{signatory_id % 10}",
            "name":    f"Signataire {signatory_id}",
        }

    async def _get_admin_contacts(self) -> list:
        return [
            {"user_id": 1001, "email": "admin1@guot.cg", "phone": "+242111111111", "name": "Admin GUOT 1"},
            {"user_id": 1002, "email": "admin2@guot.cg", "phone": "+242222222222", "name": "Admin GUOT 2"},
        ]
