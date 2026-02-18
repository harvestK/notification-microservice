import logging
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from email.mime.html import MIMEHTML
from email.utils import formataddr
from typing import Optional, Dict, Any
from jinja2 import Template

from ..config.settings import get_settings
from ..models.message import Message
from ..repositories.message_repository import MessageRepository

logger = logging.getLogger(__name__)

class EmailService:
    """Service for sending emails via SMTP/SendGrid"""
    
    def __init__(self):
        self.settings = get_settings()
        self.message_repo = None  # Will be injected
        
    def set_message_repository(self, message_repo: MessageRepository):
        """Inject message repository"""
        self.message_repo = message_repo
    
    async def send_email(
        self,
        to_email: str,
        subject: str,
        html_content: Optional[str] = None,
        text_content: Optional[str] = None,
        template_code: Optional[str] = None,
        template_vars: Optional[Dict[str, Any]] = None
    ) -> bool:
        """
        Send email using SMTP configuration
        
        Args:
            to_email: Recipient email address
            subject: Email subject
            html_content: HTML content (optional)
            text_content: Plain text content (optional)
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
                    content = self._render_template(
                        message_template.message_text,
                        template_vars or {}
                    )
                    # Use HTML if content contains HTML tags
                    if '<' in content and '>' in content:
                        html_content = content
                    else:
                        text_content = content
            
            # Create message
            msg = MIMEMultipart('alternative')
            msg['From'] = formataddr((self.settings.app_name, self.settings.email_from or 'noreply@guot.cg'))
            msg['To'] = to_email
            msg['Subject'] = subject
            
            # Add text content
            if text_content:
                text_part = MIMEText(text_content, 'plain', 'utf-8')
                msg.attach(text_part)
            
            # Add HTML content
            if html_content:
                html_part = MIMEHTML(html_content, 'html', 'utf-8')
                msg.attach(html_part)
            
            # Send email
            await self._send_smtp(msg, to_email)
            
            logger.info(f"Email sent successfully to {to_email}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to send email to {to_email}: {str(e)}")
            return False
    
    def _render_template(self, template_str: str, variables: Dict[str, Any]) -> str:
        """Render template with variables"""
        try:
            template = Template(template_str)
            return template.render(**variables)
        except Exception as e:
            logger.error(f"Failed to render template: {str(e)}")
            return template_str
    
    async def _send_smtp(self, msg: MIMEMultipart, to_email: str):
        """Send email via SMTP"""
        if not all([self.settings.smtp_host, self.settings.smtp_username, self.settings.smtp_password]):
            logger.warning("SMTP configuration incomplete. Skipping email sending.")
            return
        
        # Convert message to string
        email_string = msg.as_string()
        
        # Send using SMTP
        with smtplib.SMTP(
            self.settings.smtp_host, 
            self.settings.smtp_port
        ) as server:
            if self.settings.smtp_use_tls:
                server.starttls()
            
            server.login(self.settings.smtp_username, self.settings.smtp_password)
            server.sendmail(
                self.settings.email_from or 'noreply@guot.cg',
                to_email,
                email_string
            )
    
    async def send_notification_email(
        self,
        to_email: str,
        user_id: int,
        event_type: str,
        template_vars: Optional[Dict[str, Any]] = None
    ) -> bool:
        """
        Send notification email using CDC templates
        
        Args:
            to_email: Recipient email
            user_id: User ID for personalization
            event_type: CDC event type (F26.1, F26.2, etc.)
            template_vars: Additional variables for template
            
        Returns:
            bool: True if sent successfully
        """
        # Map CDC event types to template codes
        event_template_mapping = {
            'ACCOUNT_CREATED': 'ACCOUNT_CREATED',
            'PAYMENT_SUCCESS': 'PAYMENT_SUCCESS', 
            'PASSWORD_RESET': 'PASSWORD_RESET',
            'DOSSIER_REJETE': 'DOSSIER_REJETE',
            'ASSISTANCE_REQUEST': 'ASSISTANCE_REQUEST'
        }
        
        template_code = event_template_mapping.get(event_type, 'ACCOUNT_CREATED')
        
        # Add user_id to template variables
        if template_vars is None:
            template_vars = {}
        template_vars['user_id'] = user_id
        
        # Generate subject based on event type
        subject_mapping = {
            'ACCOUNT_CREATED': 'Bienvenue - Votre compte GUOT est créé',
            'PAYMENT_SUCCESS': 'Paiement confirmé - GUOT',
            'PASSWORD_RESET': 'Réinitialisation mot de passe - GUOT',
            'DOSSIER_REJETE': 'Attention - Votre dossier a été rejeté',
            'ASSISTANCE_REQUEST': 'Demande d\'assistance reçue - GUOT'
        }
        
        subject = subject_mapping.get(event_type, f'Notification GUOT - {event_type}')
        
        return await self.send_email(
            to_email=to_email,
            subject=subject,
            template_code=template_code,
            template_vars=template_vars
        )
