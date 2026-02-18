import logging
import httpx
from typing import Optional, Dict, Any
from jinja2 import Template

from ..config.settings import get_settings
from ..models.message import Message
from ..repositories.message_repository import MessageRepository

logger = logging.getLogger(__name__)

class SMSService:
    """Service for sending SMS via SMS Gateway"""
    
    def __init__(self):
        self.settings = get_settings()
        self.message_repo = None  # Will be injected
        
    def set_message_repository(self, message_repo: MessageRepository):
        """Inject message repository"""
        self.message_repo = message_repo
    
    async def send_sms(
        self,
        to_phone: str,
        message: str,
        template_code: Optional[str] = None,
        template_vars: Optional[Dict[str, Any]] = None
    ) -> bool:
        """
        Send SMS using SMS Gateway
        
        Args:
            to_phone: Recipient phone number (international format)
            message: SMS message content (max 160 chars)
            template_code: Message template code from database (optional)
            template_vars: Variables for template rendering (optional)
            
        Returns:
            bool: True if sent successfully, False otherwise
        """
        try:
            # Get template if code provided
            if template_code and self.message_repo:
                message_template = self.message_repo.get_by_code(template_code)
                if message_template:
                    message = self._render_template(
                        message_template.message_text,
                        template_vars or {}
                    )
            
            # Validate SMS length
            if len(message) > 160:
                logger.warning(f"SMS message too long ({len(message)} chars), truncating to 160")
                message = message[:160]
            
            # Send SMS via gateway
            await self._send_via_gateway(to_phone, message)
            
            logger.info(f"SMS sent successfully to {to_phone}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to send SMS to {to_phone}: {str(e)}")
            return False
    
    def _render_template(self, template_str: str, variables: Dict[str, Any]) -> str:
        """Render template with variables"""
        try:
            template = Template(template_str)
            return template.render(**variables)
        except Exception as e:
            logger.error(f"Failed to render SMS template: {str(e)}")
            return template_str
    
    async def _send_via_gateway(self, to_phone: str, message: str):
        """Send SMS via HTTP SMS Gateway"""
        # This is a placeholder implementation
        # In production, this would integrate with a real SMS gateway
        # like Twilio, Vonage, or a local SMS provider
        
        # Example with a generic HTTP SMS gateway
        if not self.settings.sms_gateway_url:
            logger.warning("SMS Gateway URL not configured. Using mock implementation.")
            await self._mock_send_sms(to_phone, message)
            return
        
        async with httpx.AsyncClient() as client:
            payload = {
                'to': to_phone,
                'message': message,
                'api_key': self.settings.sms_gateway_api_key
            }
            
            response = await client.post(
                self.settings.sms_gateway_url,
                json=payload,
                timeout=30.0
            )
            
            if response.status_code == 200:
                result = response.json()
                if result.get('success', False):
                    logger.info(f"SMS sent via gateway to {to_phone}")
                else:
                    logger.error(f"SMS Gateway error: {result.get('error', 'Unknown error')}")
            else:
                logger.error(f"SMS Gateway HTTP error: {response.status_code}")
    
    async def _mock_send_sms(self, to_phone: str, message: str):
        """Mock SMS sending for development/testing"""
        logger.info(f"MOCK SMS: To={to_phone}, Message='{message}'")
        # Simulate processing time
        import asyncio
        await asyncio.sleep(0.1)
    
    async def send_notification_sms(
        self,
        to_phone: str,
        user_id: int,
        event_type: str,
        template_vars: Optional[Dict[str, Any]] = None
    ) -> bool:
        """
        Send notification SMS using CDC templates
        
        Args:
            to_phone: Recipient phone number
            user_id: User ID for personalization
            event_type: CDC event type
            template_vars: Additional variables for template
            
        Returns:
            bool: True if sent successfully
        """
        # Map CDC event types to SMS template codes
        event_template_mapping = {
            'ACCOUNT_CREATED': 'ACCOUNT_CREATED_SMS',
            'PAYMENT_SUCCESS': 'PAYMENT_SUCCESS_SMS',
            'PASSWORD_RESET': 'PASSWORD_RESET_SMS',
            'DOSSIER_REJETE': 'ALERT_DOSSIER',
            'ASSISTANCE_REQUEST': 'ASSISTANCE_SMS'
        }
        
        template_code = event_template_mapping.get(event_type, 'ACCOUNT_CREATED_SMS')
        
        # Add user_id to template variables
        if template_vars is None:
            template_vars = {}
        template_vars['user_id'] = user_id
        
        return await self.send_sms(
            to_phone=to_phone,
            template_code=template_code,
            template_vars=template_vars
        )
