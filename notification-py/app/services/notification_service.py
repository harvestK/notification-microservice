import logging
from typing import Dict, Any, Optional
from enum import Enum
import time

from ..config.settings import get_settings
from ..models.notification import Notification, NotificationStatus
from ..repositories.notification_repository import NotificationRepository
from ..repositories.message_repository import MessageRepository
from .email_service import EmailService
from .sms_service import SMSService
from ..utils.logging_config import NotificationLogger, DeliveryLogger, PerformanceLogger

logger = logging.getLogger(__name__)

class NotificationChannel(Enum):
    """Notification channels"""
    EMAIL = "email"
    SMS = "sms"
    BOTH = "both"

class NotificationPriority(Enum):
    """Notification priority levels"""
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"

class NotificationService:
    """Main notification service implementing CDC business logic"""
    
    def __init__(self):
        self.settings = get_settings()
        self.notification_repo = None
        self.message_repo = None
        self.email_service = EmailService()
        self.sms_service = SMSService()
        
        # Initialize CDC loggers
        self.notification_logger = NotificationLogger()
        self.delivery_logger = DeliveryLogger()
        self.performance_logger = PerformanceLogger()
        
    def set_repositories(self, notification_repo: NotificationRepository, message_repo: MessageRepository):
        """Inject repositories"""
        self.notification_repo = notification_repo
        self.message_repo = message_repo
        self.email_service.set_message_repository(message_repo)
        self.sms_service.set_message_repository(message_repo)
    
    async def process_notification(self, message_data: Dict[str, Any]) -> bool:
        """
        Process notification message from RabbitMQ
        
        Args:
            message_data: Message from RabbitMQ with event and payload
            
        Returns:
            bool: True if processed successfully
        """
        start_time = time.time()
        
        try:
            event = message_data.get("event")
            payload = message_data.get("payload")
            user_id = payload.get("user_id") if payload else None
            
            if not event or not payload:
                logger.error(f"Invalid message format: {message_data}")
                return False
            
            # Create notification record
            notification = await self._create_notification_record(event, payload)
            if not notification:
                logger.error(f"Failed to create notification record for event: {event}")
                return False
            
            # Log processing start (CDC requirement)
            self.notification_logger.log_processing_start(event, user_id, notification.id)
            
            # Determine channel and priority based on event type
            channel, priority = self._determine_channel_and_priority(event)
            
            # Send notification
            success = await self._send_notification(
                notification=notification,
                channel=channel,
                priority=priority
            )
            
            # Update notification status and log result
            if success:
                await self.notification_repo.update_status(
                    notification.id, 
                    NotificationStatus.SENT
                )
                self.notification_logger.log_processing_success(event, user_id, notification.id, channel.value)
            else:
                await self.notification_repo.update_status(
                    notification.id,
                    NotificationStatus.FAILED,
                    "Failed to send notification"
                )
                self.notification_logger.log_processing_failure(event, user_id, notification.id, "Send failed")
            
            # Log performance metrics
            processing_time = time.time() - start_time
            self.performance_logger.log_processing_time(event, processing_time, notification.id)
            
            return success
            
        except Exception as e:
            logger.error(f"Error processing notification: {str(e)}")
            return False
    
    def _determine_channel_and_priority(self, event: str) -> tuple:
        """Determine notification channel and priority based on event type"""
        
        # CDC Event mappings
        event_mappings = {
            # F26.1 - Notifications automatiques et ciblées
            'ACCOUNT_CREATED': (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
            'PAYMENT_SUCCESS': (NotificationChannel.BOTH, NotificationPriority.HIGH),
            'PASSWORD_RESET': (NotificationChannel.BOTH, NotificationPriority.HIGH),
            'DOSSIER_APPROUVE': (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
            
            # F26.2 - Notifications à la demande
            'MANUAL_NOTIFICATION': (NotificationChannel.EMAIL, NotificationPriority.LOW),
            
            # F30.1/F30.2 - Notifications assistance
            'ASSISTANCE_REQUEST': (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
            'ASSISTANCE_RESPONSE': (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
            
            # F31 - Communications interactives
            'INTERACTIVE_MESSAGE': (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
            
            # Critical events
            'DOSSIER_REJETE': (NotificationChannel.BOTH, NotificationPriority.CRITICAL),
            'SYSTEM_ALERT': (NotificationChannel.BOTH, NotificationPriority.CRITICAL),
            'SECURITY_INCIDENT': (NotificationChannel.BOTH, NotificationPriority.CRITICAL),
            'PAYMENT_FAILED': (NotificationChannel.EMAIL, NotificationPriority.HIGH),
            'ACCOUNT_SUSPENDED': (NotificationChannel.EMAIL, NotificationPriority.HIGH),
            
            # Transport events
            'TRANSPORT_CREATED': (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
            'TRANSPORT_UPDATED': (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
            'TRANSPORT_VALIDATED': (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
            
            # Assurance events
            'ASSURANCE_CREATED': (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
            'ASSURANCE_APPROVED': (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
            'ASSURANCE_EXPIRED': (NotificationChannel.EMAIL, NotificationPriority.HIGH),
            
            # Facturation events
            'INVOICE_CREATED': (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
            'REFUND_PROCESSED': (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
            
            # Signatory notifications (high priority)
            'SIGNATORY_ACTION_REQUIRED': (NotificationChannel.BOTH, NotificationPriority.HIGH),
            
            # Account management
            'ACCOUNT_REACTIVATED': (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
        }
        
        return event_mappings.get(event, (NotificationChannel.EMAIL, NotificationPriority.MEDIUM))
    
    async def _create_notification_record(self, event: str, payload: Dict[str, Any]) -> Optional[Notification]:
        """Create notification record in database"""
        try:
            user_id = payload.get("user_id")
            email = payload.get("email")
            phone = payload.get("phone")
            
            if not user_id:
                logger.error("Missing user_id in payload")
                return None
            
            # Get message template
            message_code = self._get_message_code_for_event(event)
            message_template = self.message_repo.get_by_code(message_code) if self.message_repo else None
            message_content = message_template.message_text if message_template else f"Notification for {event}"
            
            # Create notification
            notification = await self.notification_repo.create(
                user_id=user_id,
                email=email or "",
                event_type=event,
                message_code=message_code,
                message_content=message_content
            )
            
            return notification
            
        except Exception as e:
            logger.error(f"Failed to create notification record: {str(e)}")
            return None
    
    def _get_message_code_for_event(self, event: str) -> str:
        """Map CDC events to message template codes"""
        event_to_code = {
            'ACCOUNT_CREATED': 'ACCOUNT_CREATED',
            'PAYMENT_SUCCESS': 'PAYMENT_SUCCESS',
            'PASSWORD_RESET': 'PASSWORD_RESET',
            'DOSSIER_REJETE': 'DOSSIER_REJETE',
            'DOSSIER_APPROUVE': 'DOSSIER_APPROUVE',
            'ASSISTANCE_REQUEST': 'ASSISTANCE_REQUEST',
            'ASSISTANCE_RESPONSE': 'ASSISTANCE_RESPONSE',
            'INTERACTIVE_MESSAGE': 'INTERACTIVE_MESSAGE',
            'SYSTEM_ALERT': 'SYSTEM_ALERT',
            'SECURITY_INCIDENT': 'SECURITY_INCIDENT',
            'ALERT_DOSSIER': 'ALERT_DOSSIER',
            'ACCOUNT_CREATED_SMS': 'ACCOUNT_CREATED_SMS',
            'PAYMENT_SUCCESS_SMS': 'PAYMENT_SUCCESS_SMS',
            'PASSWORD_RESET_SMS': 'PASSWORD_RESET_SMS',
            'ASSISTANCE_SMS': 'ASSISTANCE_SMS',
            'TRANSPORT_CREATED': 'TRANSPORT_CREATED',
            'TRANSPORT_UPDATED': 'TRANSPORT_UPDATED',
            'TRANSPORT_VALIDATED': 'TRANSPORT_VALIDATED',
            'ASSURANCE_CREATED': 'ASSURANCE_CREATED',
            'ASSURANCE_APPROVED': 'ASSURANCE_APPROVED',
            'ASSURANCE_EXPIRED': 'ASSURANCE_EXPIRED',
            'INVOICE_CREATED': 'INVOICE_CREATED',
            'PAYMENT_FAILED': 'PAYMENT_FAILED',
            'REFUND_PROCESSED': 'REFUND_PROCESSED',
            'ACCOUNT_SUSPENDED': 'ACCOUNT_SUSPENDED',
            'ACCOUNT_REACTIVATED': 'ACCOUNT_REACTIVATED',
            'SIGNATORY_ACTION_REQUIRED': 'SIGNATORY_ACTION_REQUIRED'
        }
        return event_to_code.get(event, 'ACCOUNT_CREATED')
    
    async def _send_notification(
        self, 
        notification: Notification, 
        channel: NotificationChannel, 
        priority: NotificationPriority
    ) -> bool:
        """Send notification via appropriate channel"""
        try:
            # Prepare template variables
            template_vars = {
                'user_id': notification.user_id,
                'notification_id': notification.id,
                'event_type': notification.event_type
            }
            
            success = True
            
            if channel in [NotificationChannel.EMAIL, NotificationChannel.BOTH]:
                # Send email
                try:
                    email_success = await self.email_service.send_notification_email(
                        to_email=notification.email,
                        user_id=notification.user_id,
                        event_type=notification.event_type,
                        template_vars=template_vars
                    )
                    self.delivery_logger.log_email_send(
                        notification.email,
                        notification.event_type,
                        notification.id,
                        email_success
                    )
                    success = success and email_success
                except Exception as e:
                    self.delivery_logger.log_email_send(
                        notification.email,
                        notification.event_type,
                        notification.id,
                        False,
                        str(e)
                    )
                    success = False
            
            if channel in [NotificationChannel.SMS, NotificationChannel.BOTH]:
                # Send SMS if phone number is available
                phone = await self._get_user_phone(notification.user_id)
                if phone:
                    try:
                        sms_success = await self.sms_service.send_notification_sms(
                            to_phone=phone,
                            user_id=notification.user_id,
                            event_type=notification.event_type,
                            template_vars=template_vars
                        )
                        self.delivery_logger.log_sms_send(
                            phone,
                            notification.event_type,
                            notification.id,
                            sms_success
                        )
                        success = success and sms_success
                    except Exception as e:
                        self.delivery_logger.log_sms_send(
                            phone,
                            notification.event_type,
                            notification.id,
                            False,
                            str(e)
                        )
                        success = False
                else:
                    logger.info(f"No phone number for user {notification.user_id}, skipping SMS")
            
            return success
            
        except Exception as e:
            logger.error(f"Failed to send notification {notification.id}: {str(e)}")
            return False
    
    async def _get_user_phone(self, user_id: int) -> Optional[str]:
        """Get user phone number (placeholder implementation)"""
        # In a real implementation, this would query the user service
        # or have a user phone number in the notification payload
        # For now, return None to skip SMS
        return None
    
    async def send_manual_notification(
        self,
        user_id: int,
        email: str,
        message: str,
        phone: Optional[str] = None,
        event_type: str = "MANUAL_NOTIFICATION"
    ) -> bool:
        """
        Send manual notification (F26.2)
        
        Args:
            user_id: User ID
            email: User email
            phone: User phone (optional)
            message: Custom message
            event_type: Event type
            
        Returns:
            bool: True if sent successfully
        """
        try:
            # Create notification record
            notification = await self.notification_repo.create(
                user_id=user_id,
                email=email,
                event_type=event_type,
                message_code="MANUAL_NOTIFICATION",
                message_content=message
            )
            
            # Send via email
            email_success = await self.email_service.send_email(
                to_email=email,
                subject="Notification GUOT",
                text_content=message
            )
            
            # Send via SMS if phone provided
            sms_success = True
            if phone:
                sms_success = await self.sms_service.send_sms(
                    to_phone=phone,
                    message=message
                )
            
            # Update status
            if email_success and sms_success:
                await self.notification_repo.update_status(
                    notification.id,
                    NotificationStatus.SENT
                )
            else:
                await self.notification_repo.update_status(
                    notification.id,
                    NotificationStatus.FAILED,
                    "Failed to send manual notification"
                )
            
            return email_success and sms_success
            
        except Exception as e:
            logger.error(f"Failed to send manual notification: {str(e)}")
            return False
