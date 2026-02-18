import logging
from typing import Dict, Any, Optional
from enum import Enum

from ..config.settings import get_settings
from ..services.notification_service import NotificationService

logger = logging.getLogger(__name__)

class MicroserviceEvent(Enum):
    """Events from other SEG microservices"""
    
    # DI/DE - Déclarations Import/Export
    DI_CREATED = "DI_CREATED"
    DI_UPDATED = "DI_UPDATED"
    DI_APPROVED = "DI_APPROVED"
    DI_REJECTED = "DI_REJECTED"
    DE_CREATED = "DE_CREATED"
    DE_UPDATED = "DE_UPDATED"
    DE_APPROVED = "DE_APPROVED"
    DE_REJECTED = "DE_REJECTED"
    
    # Transport - TI/TE
    TI_CREATED = "TI_CREATED"
    TI_UPDATED = "TI_UPDATED"
    TI_MASTER_CREATED = "TI_MASTER_CREATED"
    TE_CREATED = "TE_CREATED"
    TE_UPDATED = "TE_UPDATED"
    TRANSPORT_VALIDATED = "TRANSPORT_VALIDATED"
    TRANSPORT_REJECTED = "TRANSPORT_REJECTED"
    
    # Assurance - AFI
    AFI_CREATED = "AFI_CREATED"
    AFI_UPDATED = "AFI_UPDATED"
    AFI_APPROVED = "AFI_APPROVED"
    AFI_REJECTED = "AFI_REJECTED"
    AFI_EXPIRED = "AFI_EXPIRED"
    
    # Facturation - Paiements
    INVOICE_CREATED = "INVOICE_CREATED"
    PAYMENT_INITIATED = "PAYMENT_INITIATED"
    PAYMENT_SUCCESS = "PAYMENT_SUCCESS"
    PAYMENT_FAILED = "PAYMENT_FAILED"
    REFUND_PROCESSED = "REFUND_PROCESSED"
    
    # Authentification - Utilisateurs
    USER_CREATED = "USER_CREATED"
    USER_UPDATED = "USER_UPDATED"
    USER_SUSPENDED = "USER_SUSPENDED"
    USER_REACTIVATED = "USER_REACTIVATED"
    PASSWORD_RESET_REQUESTED = "PASSWORD_RESET_REQUESTED"

class IntegrationService:
    """Service for handling integrations with other SEG microservices"""
    
    def __init__(self):
        self.settings = get_settings()
        self.notification_service = None
        
    def set_notification_service(self, notification_service: NotificationService):
        """Inject notification service"""
        self.notification_service = notification_service
    
    async def process_microservice_event(self, event_data: Dict[str, Any]) -> bool:
        """
        Process events from other SEG microservices and convert to notifications
        
        Args:
            event_data: Event data from microservice
            
        Returns:
            bool: True if processed successfully
        """
        try:
            microservice = event_data.get("microservice")
            event_type = event_data.get("event")
            payload = event_data.get("payload")
            
            if not all([microservice, event_type, payload]):
                logger.error(f"Invalid microservice event format: {event_data}")
                return False
            
            logger.info(f"Processing {microservice} event: {event_type}")
            
            # Convert microservice event to CDC notification
            notification_data = self._convert_to_cdc_notification(microservice, event_type, payload)
            
            if notification_data:
                # Process the notification
                success = await self.notification_service.process_notification(notification_data)
                logger.info(f"Processed {microservice} event {event_type}: {'SUCCESS' if success else 'FAILED'}")
                return success
            else:
                logger.warning(f"No CDC notification mapping for {microservice} event: {event_type}")
                return True  # Not an error, just no notification needed
                
        except Exception as e:
            logger.error(f"Error processing microservice event: {str(e)}")
            return False
    
    def _convert_to_cdc_notification(self, microservice: str, event_type: str, payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """
        Convert microservice event to CDC notification format
        
        Args:
            microservice: Source microservice name
            event_type: Event type from microservice
            payload: Event payload
            
        Returns:
            Dict in CDC notification format or None if no notification needed
        """
        try:
            # Map microservice events to CDC notification events
            cdc_mapping = {
                # DI/DE events
                MicroserviceEvent.DI_CREATED.value: ("ACCOUNT_CREATED", self._extract_user_from_di_de),
                MicroserviceEvent.DI_APPROVED.value: ("DOSSIER_APPROUVE", self._extract_user_from_di_de),
                MicroserviceEvent.DI_REJECTED.value: ("DOSSIER_REJETE", self._extract_rejection_details),
                MicroserviceEvent.DE_CREATED.value: ("ACCOUNT_CREATED", self._extract_user_from_di_de),
                MicroserviceEvent.DE_APPROVED.value: ("DOSSIER_APPROUVE", self._extract_user_from_di_de),
                MicroserviceEvent.DE_REJECTED.value: ("DOSSIER_REJETE", self._extract_rejection_details),
                
                # Transport events
                MicroserviceEvent.TI_CREATED.value: ("TRANSPORT_CREATED", self._extract_user_from_transport),
                MicroserviceEvent.TI_UPDATED.value: ("TRANSPORT_UPDATED", self._extract_user_from_transport),
                MicroserviceEvent.TE_CREATED.value: ("TRANSPORT_CREATED", self._extract_user_from_transport),
                MicroserviceEvent.TRANSPORT_VALIDATED.value: ("TRANSPORT_VALIDATED", self._extract_user_from_transport),
                MicroserviceEvent.TRANSPORT_REJECTED.value: ("DOSSIER_REJETE", self._extract_rejection_details),
                
                # Assurance events
                MicroserviceEvent.AFI_CREATED.value: ("ASSURANCE_CREATED", self._extract_user_from_assurance),
                MicroserviceEvent.AFI_APPROVED.value: ("ASSURANCE_APPROVED", self._extract_user_from_assurance),
                MicroserviceEvent.AFI_REJECTED.value: ("DOSSIER_REJETE", self._extract_rejection_details),
                MicroserviceEvent.AFI_EXPIRED.value: ("ASSURANCE_EXPIRED", self._extract_user_from_assurance),
                
                # Facturation events
                MicroserviceEvent.INVOICE_CREATED.value: ("INVOICE_CREATED", self._extract_user_from_facturation),
                MicroserviceEvent.PAYMENT_SUCCESS.value: ("PAYMENT_SUCCESS", self._extract_payment_details),
                MicroserviceEvent.PAYMENT_FAILED.value: ("PAYMENT_FAILED", self._extract_payment_details),
                MicroserviceEvent.REFUND_PROCESSED.value: ("REFUND_PROCESSED", self._extract_payment_details),
                
                # Authentification events
                MicroserviceEvent.USER_CREATED.value: ("ACCOUNT_CREATED", self._extract_user_from_auth),
                MicroserviceEvent.USER_SUSPENDED.value: ("ACCOUNT_SUSPENDED", self._extract_user_from_auth),
                MicroserviceEvent.USER_REACTIVATED.value: ("ACCOUNT_REACTIVATED", self._extract_user_from_auth),
                MicroserviceEvent.PASSWORD_RESET_REQUESTED.value: ("PASSWORD_RESET", self._extract_user_from_auth),
            }
            
            if event_type in cdc_mapping:
                cdc_event, extractor_func = cdc_mapping[event_type]
                notification_payload = extractor_func(payload)
                
                return {
                    "event": cdc_event,
                    "payload": notification_payload
                }
            else:
                logger.warning(f"No CDC mapping for event: {event_type}")
                return None
                
        except Exception as e:
            logger.error(f"Error converting microservice event to CDC: {str(e)}")
            return None
    
    def _extract_user_from_di_de(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Extract user information from DI/DE payload"""
        return {
            "user_id": payload.get("importateur_id") or payload.get("exportateur_id"),
            "email": payload.get("email"),
            "phone": payload.get("phone"),
            "reference": payload.get("reference"),
            "type_declaration": payload.get("type", "DI")
        }
    
    def _extract_user_from_transport(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Extract user information from transport payload"""
        return {
            "user_id": payload.get("transporteur_id") or payload.get("importateur_id"),
            "email": payload.get("email"),
            "phone": payload.get("phone"),
            "reference": payload.get("ti_reference") or payload.get("te_reference"),
            "type_transport": payload.get("type", "TI")
        }
    
    def _extract_user_from_assurance(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Extract user information from assurance payload"""
        return {
            "user_id": payload.get("assure_id") or payload.get("importateur_id"),
            "email": payload.get("email"),
            "phone": payload.get("phone"),
            "reference": payload.get("police_number"),
            "type_assurance": payload.get("type", "AFI")
        }
    
    def _extract_user_from_facturation(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Extract user information from facturation payload"""
        return {
            "user_id": payload.get("client_id"),
            "email": payload.get("email"),
            "phone": payload.get("phone"),
            "invoice_number": payload.get("invoice_number"),
            "amount": payload.get("amount"),
            "due_date": payload.get("due_date")
        }
    
    def _extract_payment_details(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Extract payment information"""
        return {
            "user_id": payload.get("payer_id"),
            "email": payload.get("email"),
            "phone": payload.get("phone"),
            "payment_reference": payload.get("payment_reference"),
            "amount": payload.get("amount"),
            "payment_method": payload.get("payment_method"),
            "service_name": payload.get("service_name")
        }
    
    def _extract_rejection_details(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Extract rejection information"""
        return {
            "user_id": payload.get("user_id") or payload.get("importateur_id"),
            "email": payload.get("email"),
            "phone": payload.get("phone"),
            "dossier_reference": payload.get("reference"),
            "motif_rejet": payload.get("rejection_reason") or payload.get("motif"),
            "rejet_date": payload.get("rejection_date")
        }
    
    def _extract_user_from_auth(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Extract user information from authentication payload"""
        return {
            "user_id": payload.get("user_id"),
            "email": payload.get("email"),
            "phone": payload.get("phone"),
            "username": payload.get("username"),
            "reset_token": payload.get("reset_token")
        }
    
    async def send_signatory_notification(self, dossier_id: int, signatory_id: int, action_required: str) -> bool:
        """
        Send notification to signatories (F26.1 requirement)
        
        Args:
            dossier_id: ID of the dossier
            signatory_id: ID of the signatory
            action_required: Description of required action
            
        Returns:
            bool: True if sent successfully
        """
        try:
            # In a real implementation, you would query the user service
            # to get signatory details
            signatory_details = await self._get_signatory_details(signatory_id)
            
            if not signatory_details:
                logger.error(f"Signatory not found: {signatory_id}")
                return False
            
            notification_data = {
                "event": "SIGNATORY_ACTION_REQUIRED",
                "payload": {
                    "user_id": signatory_id,
                    "email": signatory_details.get("email"),
                    "phone": signatory_details.get("phone"),
                    "dossier_id": dossier_id,
                    "action_required": action_required,
                    "signatory_name": signatory_details.get("name")
                }
            }
            
            return await self.notification_service.process_notification(notification_data)
            
        except Exception as e:
            logger.error(f"Error sending signatory notification: {str(e)}")
            return False
    
    async def send_admin_alert(self, alert_type: str, details: Dict[str, Any]) -> bool:
        """
        Send alert to GUOT administrators (CDC requirement)
        
        Args:
            alert_type: Type of alert (SYSTEM_ALERT, SECURITY_INCIDENT, etc.)
            details: Alert details
            
        Returns:
            bool: True if sent successfully
        """
        try:
            # In a real implementation, you would query the admin service
            # to get admin contact details
            admin_contacts = await self._get_admin_contacts()
            
            success_count = 0
            for admin in admin_contacts:
                notification_data = {
                    "event": alert_type,
                    "payload": {
                        "user_id": admin.get("user_id"),
                        "email": admin.get("email"),
                        "phone": admin.get("phone"),
                        "alert_type": alert_type,
                        "alert_details": details,
                        "admin_name": admin.get("name")
                    }
                }
                
                success = await self.notification_service.process_notification(notification_data)
                if success:
                    success_count += 1
            
            logger.info(f"Admin alert sent to {success_count}/{len(admin_contacts)} administrators")
            return success_count > 0
            
        except Exception as e:
            logger.error(f"Error sending admin alert: {str(e)}")
            return False
    
    async def _get_signatory_details(self, signatory_id: int) -> Optional[Dict[str, Any]]:
        """Get signatory details (placeholder implementation)"""
        # In a real implementation, this would query the user service
        # For now, return mock data
        return {
            "user_id": signatory_id,
            "email": f"signataire{signatory_id}@guot.cg",
            "phone": f"+24212345678{signatory_id % 10}",
            "name": f"Signataire {signatory_id}"
        }
    
    async def _get_admin_contacts(self) -> list:
        """Get administrator contact details (placeholder implementation)"""
        # In a real implementation, this would query the admin service
        # For now, return mock data
        return [
            {
                "user_id": 1001,
                "email": "admin1@guot.cg",
                "phone": "+242111111111",
                "name": "Admin GUOT 1"
            },
            {
                "user_id": 1002,
                "email": "admin2@guot.cg", 
                "phone": "+242222222222",
                "name": "Admin GUOT 2"
            }
        ]
