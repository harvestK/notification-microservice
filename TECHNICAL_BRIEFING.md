# TECHNICAL BRIEFING — Notification Microservice
## Document destiné à un architecte logiciel senior

> Extraction fidèle du code source. Aucune interprétation. Aucune simplification.
> Objectif : permettre l'analyse, la restructuration et la préparation Kubernetes du microservice.

---

## TABLE DES MATIÈRES

1. [Structure complète du projet](#1--structure-complète-du-projet)
2. [Code source complet](#2--code-source-complet)
3. [Configuration RabbitMQ](#3--configuration-rabbitmq)
4. [Format des événements](#4--format-des-événements)
5. [Base de données](#5--base-de-données)
6. [Templates de notification](#6--templates-de-notification)
7. [Infrastructure Docker](#7--infrastructure-docker)
8. [Configuration et variables d'environnement](#8--configuration-et-variables-denvironnement)
9. [Dépendances Python](#9--dépendances-python)
10. [Bugs identifiés — inventaire brut](#10--bugs-identifiés--inventaire-brut)

---

## 1 — STRUCTURE COMPLÈTE DU PROJET

```
notification-microservice-main/          ← racine dépôt git
│
├── ARCHITECTURE.md
├── IMPLEMENTATION_PLAN.md
├── TECHNICAL_BRIEFING.md
├── Notification_MS_Windsurf_Workplan.md
├── PROJECT_STATUS.md
├── PROJECT_STATUS_EXPORT.md
├── cahier_charges.txt
├── docker-compose.yml                   ← orchestration stack dev
│
├── postgres/
│   └── seed.sql                         ← DDL + données initiales
│
├── venv/                                ← environnement virtuel Python (non versionné)
│
└── notification-py/                     ← code source du microservice
    │
    ├── dockerfile
    ├── requirements.txt
    ├── .env.example
    ├── .env.test
    ├── README_TEST.md
    ├── test_worker.py
    │
    └── app/
        ├── __init__.py
        ├── main.py                      ← FastAPI : health check, métriques
        ├── worker.py                    ← consommateur RabbitMQ (point d'entrée)
        ├── database.py                  ← SQLAlchemy engine + session
        │
        ├── config/
        │   ├── __init__.py
        │   └── settings.py              ← Pydantic BaseSettings (singleton)
        │
        ├── models/
        │   ├── __init__.py
        │   ├── notification.py          ← ORM table notifications
        │   └── message.py               ← ORM table messages
        │
        ├── repositories/
        │   ├── __init__.py
        │   ├── notification_repository.py
        │   └── message_repository.py
        │
        ├── services/
        │   ├── __init__.py
        │   ├── notification_service.py  ← logique métier principale
        │   ├── email_service.py         ← SMTP + Jinja2
        │   ├── sms_service.py           ← passerelle HTTP SMS
        │   └── integration_service.py   ← traduction événements SEG → CDC
        │
        ├── utils/
        │   ├── __init__.py
        │   └── logging_config.py        ← JSON formatter + loggers CDC
        │
        └── templates/
            ├── emails/
            │   ├── account_created.html
            │   ├── assistance.html
            │   ├── dossier_rejet.html
            │   ├── password_reset.html
            │   └── payment_success.html
            └── sms/
                ├── account_created.txt
                ├── alert.txt
                ├── assistance.txt
                ├── password_reset.txt
                └── payment_success.txt
```

---

## 2 — CODE SOURCE COMPLET

### 2.1 — `app/worker.py`

```python
import asyncio
import json
import logging
from typing import Dict, Any

import aio_pika
from aio_pika.abc import AbstractRobustConnection
from aio_pika.pool import Pool

from .config.settings import get_settings
from .database import get_db_session
from .repositories.notification_repository import NotificationRepository
from .repositories.message_repository import MessageRepository
from .services.notification_service import NotificationService

logger = logging.getLogger(__name__)

class NotificationWorker:
    def __init__(self):
        self.settings = get_settings()
        self.connection_pool: Pool[AbstractRobustConnection] = None
        self.queue_name = self.settings.rabbit_queue_name
        self.notification_service = None

    async def initialize(self):
        """Initialize connection pool to RabbitMQ and notification service"""
        # Initialize RabbitMQ connection pool
        self.connection_pool = aio_pika.pool_robust(
            self.settings.rabbit_url,
            max_connections=self.settings.rabbit_connection_pool_size,
            max_channels_per_connection=self.settings.rabbit_max_channels_per_connection
        )
        logger.info("RabbitMQ connection pool initialized")

        # Initialize notification service with repositories
        db_session = get_db_session()
        notification_repo = NotificationRepository(db_session)
        message_repo = MessageRepository(db_session)

        self.notification_service = NotificationService()
        self.notification_service.set_repositories(notification_repo, message_repo)

        logger.info("Notification service initialized with repositories")

    async def process_message(self, message: Dict[str, Any]) -> bool:
        """Process a single notification message using NotificationService"""
        try:
            event = message.get("event")
            payload = message.get("payload")

            if not event or not payload:
                logger.error(f"Invalid message format: {message}")
                return False

            logger.info(f"Processing notification event: {event} for user: {payload.get('user_id')}")

            if not self.notification_service:
                logger.error("NotificationService not initialized")
                return False

            success = await self.notification_service.process_notification(message)

            if success:
                logger.info(f"Notification processed successfully for event: {event}")
            else:
                logger.error(f"Failed to process notification for event: {event}")

            return success

        except Exception as e:
            logger.error(f"Error processing message {message}: {str(e)}")
            return False

    async def message_handler(self, message: aio_pika.IncomingMessage):
        """Handle incoming messages from RabbitMQ"""
        async with message.process():
            try:
                message_body = message.body.decode()
                message_data = json.loads(message_body)

                logger.info(f"Received message: {message_data}")

                success = await self.process_message(message_data)

                if success:
                    logger.info("Message processed successfully")
                else:
                    logger.error("Failed to process message")
                    # In a real implementation, we might send to dead letter queue

            except json.JSONDecodeError as e:
                logger.error(f"Failed to decode JSON message: {e}")
            except Exception as e:
                logger.error(f"Unexpected error in message handler: {e}")

    async def start_consuming(self):
        """Start consuming messages from RabbitMQ"""
        if not self.connection_pool:
            await self.initialize()

        async with self.connection_pool.acquire() as connection:
            async with connection.channel() as channel:
                # Declare queue
                queue = await channel.declare_queue(
                    self.queue_name,
                    durable=True,
                    arguments={
                        "x-dead-letter-exchange": "",
                        "x-dead-letter-routing-key": f"{self.queue_name}_dlq"
                    }
                )

                logger.info(f"Started consuming from queue: {self.queue_name}")

                # Start consuming
                await queue.consume(self.message_handler)

                # Keep the consumer running
                logger.info("Worker is running... Press Ctrl+C to stop")
                try:
                    await asyncio.Future()  # Run forever
                except asyncio.CancelledError:
                    logger.info("Worker shutdown requested")
                    await queue.cancel()

    async def stop(self):
        """Stop the worker and cleanup resources"""
        if self.connection_pool:
            await self.connection_pool.close()
        logger.info("Worker stopped")


async def main():
    """Main entry point for the worker"""
    from .config.settings import get_settings

    settings = get_settings()
    logging.basicConfig(
        level=getattr(logging, settings.log_level),
        format=settings.log_format
    )

    worker = NotificationWorker()

    try:
        await worker.start_consuming()
    except KeyboardInterrupt:
        logger.info("Shutting down worker...")
    except Exception as e:
        logger.error(f"Worker error: {e}")
    finally:
        await worker.stop()


if __name__ == "__main__":
    asyncio.run(main())
```

---

### 2.2 — `app/main.py`

```python
import asyncio
from fastapi import FastAPI, Depends
from pydantic import BaseModel
import os
import logging

from .database import check_db_connection
from .config.settings import get_settings

settings = get_settings()
logging.basicConfig(
    level=getattr(logging, settings.log_level),
    format=settings.log_format
)
logger = logging.getLogger(__name__)

app = FastAPI(
    title=settings.app_name,
    version=settings.app_version,
    debug=settings.debug
)

class HealthResponse(BaseModel):
    status: str
    service: str
    version: str
    database: str
    rabbitmq: str

@app.get("/health", response_model=HealthResponse)
async def health_check():
    """Health check endpoint"""
    db_status = "healthy" if check_db_connection() else "unhealthy"

    # TODO: Add RabbitMQ health check
    rabbitmq_status = "healthy"  # Will be implemented later

    return {
        "status": "healthy" if db_status == "healthy" and rabbitmq_status == "healthy" else "unhealthy",
        "service": settings.app_name,
        "version": settings.app_version,
        "database": db_status,
        "rabbitmq": rabbitmq_status
    }

@app.get("/")
async def root():
    return {"message": f"{settings.app_name} - Worker Mode", "version": settings.app_version}

@app.get("/metrics")
async def metrics():
    return {
        "service": settings.app_name,
        "mode": "worker",
        "version": settings.app_version,
        "status": "running"
    }
```

---

### 2.3 — `app/services/notification_service.py`

```python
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
    EMAIL = "email"
    SMS = "sms"
    BOTH = "both"

class NotificationPriority(Enum):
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
        self.notification_logger = NotificationLogger()
        self.delivery_logger = DeliveryLogger()
        self.performance_logger = PerformanceLogger()

    def set_repositories(self, notification_repo: NotificationRepository, message_repo: MessageRepository):
        self.notification_repo = notification_repo
        self.message_repo = message_repo
        self.email_service.set_message_repository(message_repo)
        self.sms_service.set_message_repository(message_repo)

    async def process_notification(self, message_data: Dict[str, Any]) -> bool:
        start_time = time.time()
        try:
            event = message_data.get("event")
            payload = message_data.get("payload")
            user_id = payload.get("user_id") if payload else None

            if not event or not payload:
                logger.error(f"Invalid message format: {message_data}")
                return False

            notification = await self._create_notification_record(event, payload)
            if not notification:
                logger.error(f"Failed to create notification record for event: {event}")
                return False

            self.notification_logger.log_processing_start(event, user_id, notification.id)

            channel, priority = self._determine_channel_and_priority(event)

            success = await self._send_notification(
                notification=notification,
                channel=channel,
                priority=priority
            )

            if success:
                await self.notification_repo.update_status(notification.id, NotificationStatus.SENT)
                self.notification_logger.log_processing_success(event, user_id, notification.id, channel.value)
            else:
                await self.notification_repo.update_status(
                    notification.id, NotificationStatus.FAILED, "Failed to send notification"
                )
                self.notification_logger.log_processing_failure(event, user_id, notification.id, "Send failed")

            processing_time = time.time() - start_time
            self.performance_logger.log_processing_time(event, processing_time, notification.id)

            return success

        except Exception as e:
            logger.error(f"Error processing notification: {str(e)}")
            return False

    def _determine_channel_and_priority(self, event: str) -> tuple:
        event_mappings = {
            'ACCOUNT_CREATED':           (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
            'PAYMENT_SUCCESS':           (NotificationChannel.BOTH,  NotificationPriority.HIGH),
            'PASSWORD_RESET':            (NotificationChannel.BOTH,  NotificationPriority.HIGH),
            'DOSSIER_APPROUVE':          (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
            'MANUAL_NOTIFICATION':       (NotificationChannel.EMAIL, NotificationPriority.LOW),
            'ASSISTANCE_REQUEST':        (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
            'ASSISTANCE_RESPONSE':       (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
            'INTERACTIVE_MESSAGE':       (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
            'DOSSIER_REJETE':            (NotificationChannel.BOTH,  NotificationPriority.CRITICAL),
            'SYSTEM_ALERT':              (NotificationChannel.BOTH,  NotificationPriority.CRITICAL),
            'SECURITY_INCIDENT':         (NotificationChannel.BOTH,  NotificationPriority.CRITICAL),
            'PAYMENT_FAILED':            (NotificationChannel.EMAIL, NotificationPriority.HIGH),
            'ACCOUNT_SUSPENDED':         (NotificationChannel.EMAIL, NotificationPriority.HIGH),
            'TRANSPORT_CREATED':         (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
            'TRANSPORT_UPDATED':         (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
            'TRANSPORT_VALIDATED':       (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
            'ASSURANCE_CREATED':         (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
            'ASSURANCE_APPROVED':        (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
            'ASSURANCE_EXPIRED':         (NotificationChannel.EMAIL, NotificationPriority.HIGH),
            'INVOICE_CREATED':           (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
            'REFUND_PROCESSED':          (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
            'SIGNATORY_ACTION_REQUIRED': (NotificationChannel.BOTH,  NotificationPriority.HIGH),
            'ACCOUNT_REACTIVATED':       (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
        }
        return event_mappings.get(event, (NotificationChannel.EMAIL, NotificationPriority.MEDIUM))

    async def _create_notification_record(self, event: str, payload: Dict[str, Any]) -> Optional[Notification]:
        try:
            user_id = payload.get("user_id")
            email = payload.get("email")

            if not user_id:
                logger.error("Missing user_id in payload")
                return None

            message_code = self._get_message_code_for_event(event)
            message_template = self.message_repo.get_by_code(message_code) if self.message_repo else None
            message_content = message_template.message_text if message_template else f"Notification for {event}"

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
        event_to_code = {
            'ACCOUNT_CREATED':           'ACCOUNT_CREATED',
            'PAYMENT_SUCCESS':           'PAYMENT_SUCCESS',
            'PASSWORD_RESET':            'PASSWORD_RESET',
            'DOSSIER_REJETE':            'DOSSIER_REJETE',
            'DOSSIER_APPROUVE':          'DOSSIER_APPROUVE',
            'ASSISTANCE_REQUEST':        'ASSISTANCE_REQUEST',
            'ASSISTANCE_RESPONSE':       'ASSISTANCE_RESPONSE',
            'INTERACTIVE_MESSAGE':       'INTERACTIVE_MESSAGE',
            'SYSTEM_ALERT':              'SYSTEM_ALERT',
            'SECURITY_INCIDENT':         'SECURITY_INCIDENT',
            'ALERT_DOSSIER':             'ALERT_DOSSIER',
            'ACCOUNT_CREATED_SMS':       'ACCOUNT_CREATED_SMS',
            'PAYMENT_SUCCESS_SMS':       'PAYMENT_SUCCESS_SMS',
            'PASSWORD_RESET_SMS':        'PASSWORD_RESET_SMS',
            'ASSISTANCE_SMS':            'ASSISTANCE_SMS',
            'TRANSPORT_CREATED':         'TRANSPORT_CREATED',
            'TRANSPORT_UPDATED':         'TRANSPORT_UPDATED',
            'TRANSPORT_VALIDATED':       'TRANSPORT_VALIDATED',
            'ASSURANCE_CREATED':         'ASSURANCE_CREATED',
            'ASSURANCE_APPROVED':        'ASSURANCE_APPROVED',
            'ASSURANCE_EXPIRED':         'ASSURANCE_EXPIRED',
            'INVOICE_CREATED':           'INVOICE_CREATED',
            'PAYMENT_FAILED':            'PAYMENT_FAILED',
            'REFUND_PROCESSED':          'REFUND_PROCESSED',
            'ACCOUNT_SUSPENDED':         'ACCOUNT_SUSPENDED',
            'ACCOUNT_REACTIVATED':       'ACCOUNT_REACTIVATED',
            'SIGNATORY_ACTION_REQUIRED': 'SIGNATORY_ACTION_REQUIRED',
        }
        return event_to_code.get(event, 'ACCOUNT_CREATED')

    async def _send_notification(self, notification: Notification,
                                  channel: NotificationChannel,
                                  priority: NotificationPriority) -> bool:
        try:
            template_vars = {
                'user_id': notification.user_id,
                'notification_id': notification.id,
                'event_type': notification.event_type
            }
            success = True

            if channel in [NotificationChannel.EMAIL, NotificationChannel.BOTH]:
                try:
                    email_success = await self.email_service.send_notification_email(
                        to_email=notification.email,
                        user_id=notification.user_id,
                        event_type=notification.event_type,
                        template_vars=template_vars
                    )
                    self.delivery_logger.log_email_send(
                        notification.email, notification.event_type, notification.id, email_success
                    )
                    success = success and email_success
                except Exception as e:
                    self.delivery_logger.log_email_send(
                        notification.email, notification.event_type, notification.id, False, str(e)
                    )
                    success = False

            if channel in [NotificationChannel.SMS, NotificationChannel.BOTH]:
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
                            phone, notification.event_type, notification.id, sms_success
                        )
                        success = success and sms_success
                    except Exception as e:
                        self.delivery_logger.log_sms_send(
                            phone, notification.event_type, notification.id, False, str(e)
                        )
                        success = False
                else:
                    logger.info(f"No phone number for user {notification.user_id}, skipping SMS")

            return success
        except Exception as e:
            logger.error(f"Failed to send notification {notification.id}: {str(e)}")
            return False

    async def _get_user_phone(self, user_id: int) -> Optional[str]:
        # In a real implementation, this would query the user service
        # For now, return None to skip SMS
        return None

    async def send_manual_notification(self, user_id: int, email: str,
                                        message: str, phone: Optional[str] = None,
                                        event_type: str = "MANUAL_NOTIFICATION") -> bool:
        try:
            notification = await self.notification_repo.create(
                user_id=user_id, email=email, event_type=event_type,
                message_code="MANUAL_NOTIFICATION", message_content=message
            )
            email_success = await self.email_service.send_email(
                to_email=email, subject="Notification GUOT", text_content=message
            )
            sms_success = True
            if phone:
                sms_success = await self.sms_service.send_sms(to_phone=phone, message=message)

            status = NotificationStatus.SENT if (email_success and sms_success) else NotificationStatus.FAILED
            await self.notification_repo.update_status(notification.id, status)

            return email_success and sms_success
        except Exception as e:
            logger.error(f"Failed to send manual notification: {str(e)}")
            return False
```

---

### 2.4 — `app/services/email_service.py`

```python
import logging
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from email.mime.html import MIMEHTML          # ← MODULE INEXISTANT (bug bloquant)
from email.utils import formataddr
from typing import Optional, Dict, Any
from jinja2 import Template

from ..config.settings import get_settings
from ..models.message import Message
from ..repositories.message_repository import MessageRepository

logger = logging.getLogger(__name__)

class EmailService:

    def __init__(self):
        self.settings = get_settings()
        self.message_repo = None

    def set_message_repository(self, message_repo: MessageRepository):
        self.message_repo = message_repo

    async def send_email(self, to_email: str, subject: str,
                          html_content: Optional[str] = None,
                          text_content: Optional[str] = None,
                          template_code: Optional[str] = None,
                          template_vars: Optional[Dict[str, Any]] = None) -> bool:
        try:
            if template_code and self.message_repo:
                message_template = self.message_repo.get_by_code(template_code)
                if message_template:
                    content = self._render_template(message_template.message_text, template_vars or {})
                    if '<' in content and '>' in content:   # ← heuristic fragile
                        html_content = content
                    else:
                        text_content = content

            msg = MIMEMultipart('alternative')
            msg['From'] = formataddr((self.settings.app_name, self.settings.email_from or 'noreply@guot.cg'))
            msg['To'] = to_email
            msg['Subject'] = subject

            if text_content:
                msg.attach(MIMEText(text_content, 'plain', 'utf-8'))
            if html_content:
                msg.attach(MIMEHTML(html_content, 'html', 'utf-8'))   # ← crash ici

            await self._send_smtp(msg, to_email)
            logger.info(f"Email sent successfully to {to_email}")
            return True
        except Exception as e:
            logger.error(f"Failed to send email to {to_email}: {str(e)}")
            return False

    def _render_template(self, template_str: str, variables: Dict[str, Any]) -> str:
        try:
            template = Template(template_str)
            return template.render(**variables)
        except Exception as e:
            logger.error(f"Failed to render template: {str(e)}")
            return template_str

    async def _send_smtp(self, msg: MIMEMultipart, to_email: str):
        if not all([self.settings.smtp_host, self.settings.smtp_username, self.settings.smtp_password]):
            logger.warning("SMTP configuration incomplete. Skipping email sending.")
            return
        email_string = msg.as_string()
        with smtplib.SMTP(self.settings.smtp_host, self.settings.smtp_port) as server:  # ← bloquant
            if self.settings.smtp_use_tls:
                server.starttls()
            server.login(self.settings.smtp_username, self.settings.smtp_password)
            server.sendmail(
                self.settings.email_from or 'noreply@guot.cg',
                to_email,
                email_string
            )

    async def send_notification_email(self, to_email: str, user_id: int,
                                       event_type: str,
                                       template_vars: Optional[Dict[str, Any]] = None) -> bool:
        event_template_mapping = {
            'ACCOUNT_CREATED':    'ACCOUNT_CREATED',
            'PAYMENT_SUCCESS':    'PAYMENT_SUCCESS',
            'PASSWORD_RESET':     'PASSWORD_RESET',
            'DOSSIER_REJETE':     'DOSSIER_REJETE',
            'ASSISTANCE_REQUEST': 'ASSISTANCE_REQUEST'
            # ← 17 autres événements email NON mappés → fallback silencieux ACCOUNT_CREATED
        }
        template_code = event_template_mapping.get(event_type, 'ACCOUNT_CREATED')

        if template_vars is None:
            template_vars = {}
        template_vars['user_id'] = user_id

        subject_mapping = {
            'ACCOUNT_CREATED':    'Bienvenue - Votre compte GUOT est créé',
            'PAYMENT_SUCCESS':    'Paiement confirmé - GUOT',
            'PASSWORD_RESET':     'Réinitialisation mot de passe - GUOT',
            'DOSSIER_REJETE':     'Attention - Votre dossier a été rejeté',
            'ASSISTANCE_REQUEST': "Demande d'assistance reçue - GUOT"
        }
        subject = subject_mapping.get(event_type, f'Notification GUOT - {event_type}')

        return await self.send_email(
            to_email=to_email, subject=subject,
            template_code=template_code, template_vars=template_vars
        )
```

---

### 2.5 — `app/services/sms_service.py`

```python
import logging
import httpx
from typing import Optional, Dict, Any
from jinja2 import Template

from ..config.settings import get_settings
from ..models.message import Message
from ..repositories.message_repository import MessageRepository

logger = logging.getLogger(__name__)

class SMSService:

    def __init__(self):
        self.settings = get_settings()
        self.message_repo = None

    def set_message_repository(self, message_repo: MessageRepository):
        self.message_repo = message_repo

    async def send_sms(self, to_phone: str, message: str,
                        template_code: Optional[str] = None,
                        template_vars: Optional[Dict[str, Any]] = None) -> bool:
        try:
            if template_code and self.message_repo:
                message_template = self.message_repo.get_by_code(template_code)
                if message_template:
                    message = self._render_template(message_template.message_text, template_vars or {})

            if len(message) > 160:
                logger.warning(f"SMS message too long ({len(message)} chars), truncating to 160")
                message = message[:160]

            await self._send_via_gateway(to_phone, message)
            logger.info(f"SMS sent successfully to {to_phone}")
            return True
        except Exception as e:
            logger.error(f"Failed to send SMS to {to_phone}: {str(e)}")
            return False

    def _render_template(self, template_str: str, variables: Dict[str, Any]) -> str:
        try:
            template = Template(template_str)
            return template.render(**variables)
        except Exception as e:
            logger.error(f"Failed to render SMS template: {str(e)}")
            return template_str

    async def _send_via_gateway(self, to_phone: str, message: str):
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
            response = await client.post(self.settings.sms_gateway_url, json=payload, timeout=30.0)
            if response.status_code == 200:
                result = response.json()
                if result.get('success', False):
                    logger.info(f"SMS sent via gateway to {to_phone}")
                else:
                    logger.error(f"SMS Gateway error: {result.get('error', 'Unknown error')}")
                    # ← pas de raise, pas de return False → send_sms() retourne True en cas d'échec
            else:
                logger.error(f"SMS Gateway HTTP error: {response.status_code}")

    async def _mock_send_sms(self, to_phone: str, message: str):
        logger.info(f"MOCK SMS: To={to_phone}, Message='{message}'")
        import asyncio
        await asyncio.sleep(0.1)

    async def send_notification_sms(self, to_phone: str, user_id: int,
                                     event_type: str,
                                     template_vars: Optional[Dict[str, Any]] = None) -> bool:
        event_template_mapping = {
            'ACCOUNT_CREATED':    'ACCOUNT_CREATED_SMS',
            'PAYMENT_SUCCESS':    'PAYMENT_SUCCESS_SMS',
            'PASSWORD_RESET':     'PASSWORD_RESET_SMS',
            'DOSSIER_REJETE':     'ALERT_DOSSIER',
            'ASSISTANCE_REQUEST': 'ASSISTANCE_SMS'
            # ← 17 autres événements SMS NON mappés → fallback silencieux ACCOUNT_CREATED_SMS
        }
        template_code = event_template_mapping.get(event_type, 'ACCOUNT_CREATED_SMS')

        if template_vars is None:
            template_vars = {}
        template_vars['user_id'] = user_id

        return await self.send_sms(to_phone=to_phone, template_code=template_code, template_vars=template_vars)
```

---

### 2.6 — `app/services/integration_service.py`

```python
import logging
from typing import Dict, Any, Optional
from enum import Enum

from ..config.settings import get_settings
from ..services.notification_service import NotificationService

logger = logging.getLogger(__name__)

class MicroserviceEvent(Enum):
    # DI/DE - Déclarations Import/Export
    DI_CREATED              = "DI_CREATED"
    DI_UPDATED              = "DI_UPDATED"
    DI_APPROVED             = "DI_APPROVED"
    DI_REJECTED             = "DI_REJECTED"
    DE_CREATED              = "DE_CREATED"
    DE_UPDATED              = "DE_UPDATED"
    DE_APPROVED             = "DE_APPROVED"
    DE_REJECTED             = "DE_REJECTED"
    # Transport - TI/TE
    TI_CREATED              = "TI_CREATED"
    TI_UPDATED              = "TI_UPDATED"
    TI_MASTER_CREATED       = "TI_MASTER_CREATED"
    TE_CREATED              = "TE_CREATED"
    TE_UPDATED              = "TE_UPDATED"
    TRANSPORT_VALIDATED     = "TRANSPORT_VALIDATED"
    TRANSPORT_REJECTED      = "TRANSPORT_REJECTED"
    # Assurance - AFI
    AFI_CREATED             = "AFI_CREATED"
    AFI_UPDATED             = "AFI_UPDATED"
    AFI_APPROVED            = "AFI_APPROVED"
    AFI_REJECTED            = "AFI_REJECTED"
    AFI_EXPIRED             = "AFI_EXPIRED"
    # Facturation - Paiements
    INVOICE_CREATED         = "INVOICE_CREATED"
    PAYMENT_INITIATED       = "PAYMENT_INITIATED"
    PAYMENT_SUCCESS         = "PAYMENT_SUCCESS"
    PAYMENT_FAILED          = "PAYMENT_FAILED"
    REFUND_PROCESSED        = "REFUND_PROCESSED"
    # Authentification - Utilisateurs
    USER_CREATED            = "USER_CREATED"
    USER_UPDATED            = "USER_UPDATED"
    USER_SUSPENDED          = "USER_SUSPENDED"
    USER_REACTIVATED        = "USER_REACTIVATED"
    PASSWORD_RESET_REQUESTED = "PASSWORD_RESET_REQUESTED"

class IntegrationService:

    def __init__(self):
        self.settings = get_settings()
        self.notification_service = None

    def set_notification_service(self, notification_service: NotificationService):
        self.notification_service = notification_service

    async def process_microservice_event(self, event_data: Dict[str, Any]) -> bool:
        try:
            microservice = event_data.get("microservice")
            event_type   = event_data.get("event")
            payload      = event_data.get("payload")

            if not all([microservice, event_type, payload]):
                logger.error(f"Invalid microservice event format: {event_data}")
                return False

            notification_data = self._convert_to_cdc_notification(microservice, event_type, payload)

            if notification_data:
                success = await self.notification_service.process_notification(notification_data)
                return success
            else:
                return True  # Pas d'erreur, juste pas de notification
        except Exception as e:
            logger.error(f"Error processing microservice event: {str(e)}")
            return False

    def _convert_to_cdc_notification(self, microservice, event_type, payload):
        cdc_mapping = {
            "DI_CREATED":              ("ACCOUNT_CREATED",   self._extract_user_from_di_de),     # ← sémantique incorrecte
            "DI_APPROVED":             ("DOSSIER_APPROUVE",  self._extract_user_from_di_de),
            "DI_REJECTED":             ("DOSSIER_REJETE",    self._extract_rejection_details),
            "DE_CREATED":              ("ACCOUNT_CREATED",   self._extract_user_from_di_de),     # ← sémantique incorrecte
            "DE_APPROVED":             ("DOSSIER_APPROUVE",  self._extract_user_from_di_de),
            "DE_REJECTED":             ("DOSSIER_REJETE",    self._extract_rejection_details),
            "TI_CREATED":              ("TRANSPORT_CREATED", self._extract_user_from_transport),
            "TI_UPDATED":              ("TRANSPORT_UPDATED", self._extract_user_from_transport),
            "TE_CREATED":              ("TRANSPORT_CREATED", self._extract_user_from_transport),
            "TRANSPORT_VALIDATED":     ("TRANSPORT_VALIDATED", self._extract_user_from_transport),
            "TRANSPORT_REJECTED":      ("DOSSIER_REJETE",    self._extract_rejection_details),
            "AFI_CREATED":             ("ASSURANCE_CREATED", self._extract_user_from_assurance),
            "AFI_APPROVED":            ("ASSURANCE_APPROVED", self._extract_user_from_assurance),
            "AFI_REJECTED":            ("DOSSIER_REJETE",    self._extract_rejection_details),
            "AFI_EXPIRED":             ("ASSURANCE_EXPIRED", self._extract_user_from_assurance),
            "INVOICE_CREATED":         ("INVOICE_CREATED",   self._extract_user_from_facturation),
            "PAYMENT_SUCCESS":         ("PAYMENT_SUCCESS",   self._extract_payment_details),
            "PAYMENT_FAILED":          ("PAYMENT_FAILED",    self._extract_payment_details),
            "REFUND_PROCESSED":        ("REFUND_PROCESSED",  self._extract_payment_details),
            "USER_CREATED":            ("ACCOUNT_CREATED",   self._extract_user_from_auth),
            "USER_SUSPENDED":          ("ACCOUNT_SUSPENDED", self._extract_user_from_auth),
            "USER_REACTIVATED":        ("ACCOUNT_REACTIVATED", self._extract_user_from_auth),
            "PASSWORD_RESET_REQUESTED":("PASSWORD_RESET",    self._extract_user_from_auth),
        }
        if event_type in cdc_mapping:
            cdc_event, extractor_func = cdc_mapping[event_type]
            return {"event": cdc_event, "payload": extractor_func(payload)}
        return None

    def _extract_user_from_di_de(self, payload):
        return {
            "user_id":          payload.get("importateur_id") or payload.get("exportateur_id"),
            "email":            payload.get("email"),
            "phone":            payload.get("phone"),
            "reference":        payload.get("reference"),
            "type_declaration": payload.get("type", "DI")
        }

    def _extract_user_from_transport(self, payload):
        return {
            "user_id":        payload.get("transporteur_id") or payload.get("importateur_id"),
            "email":          payload.get("email"),
            "phone":          payload.get("phone"),
            "reference":      payload.get("ti_reference") or payload.get("te_reference"),
            "type_transport": payload.get("type", "TI")
        }

    def _extract_user_from_assurance(self, payload):
        return {
            "user_id":         payload.get("assure_id") or payload.get("importateur_id"),
            "email":           payload.get("email"),
            "phone":           payload.get("phone"),
            "reference":       payload.get("police_number"),
            "type_assurance":  payload.get("type", "AFI")
        }

    def _extract_user_from_facturation(self, payload):
        return {
            "user_id":        payload.get("client_id"),
            "email":          payload.get("email"),
            "phone":          payload.get("phone"),
            "invoice_number": payload.get("invoice_number"),
            "amount":         payload.get("amount"),
            "due_date":       payload.get("due_date")
        }

    def _extract_payment_details(self, payload):
        return {
            "user_id":           payload.get("payer_id"),
            "email":             payload.get("email"),
            "phone":             payload.get("phone"),
            "payment_reference": payload.get("payment_reference"),
            "amount":            payload.get("amount"),
            "payment_method":    payload.get("payment_method"),
            "service_name":      payload.get("service_name")
        }

    def _extract_rejection_details(self, payload):
        return {
            "user_id":           payload.get("user_id") or payload.get("importateur_id"),
            "email":             payload.get("email"),
            "phone":             payload.get("phone"),
            "dossier_reference": payload.get("reference"),
            "motif_rejet":       payload.get("rejection_reason") or payload.get("motif"),
            "rejet_date":        payload.get("rejection_date")
        }

    def _extract_user_from_auth(self, payload):
        return {
            "user_id":     payload.get("user_id"),
            "email":       payload.get("email"),
            "phone":       payload.get("phone"),
            "username":    payload.get("username"),
            "reset_token": payload.get("reset_token")
        }

    async def send_signatory_notification(self, dossier_id, signatory_id, action_required):
        signatory_details = await self._get_signatory_details(signatory_id)
        if not signatory_details:
            return False
        notification_data = {
            "event": "SIGNATORY_ACTION_REQUIRED",
            "payload": {
                "user_id":          signatory_id,
                "email":            signatory_details.get("email"),
                "phone":            signatory_details.get("phone"),
                "dossier_id":       dossier_id,
                "action_required":  action_required,
                "signatory_name":   signatory_details.get("name")
            }
        }
        return await self.notification_service.process_notification(notification_data)

    async def send_admin_alert(self, alert_type, details):
        admin_contacts = await self._get_admin_contacts()
        success_count = 0
        for admin in admin_contacts:
            notification_data = {
                "event": alert_type,
                "payload": {
                    "user_id":       admin.get("user_id"),
                    "email":         admin.get("email"),
                    "phone":         admin.get("phone"),
                    "alert_type":    alert_type,
                    "alert_details": details,
                    "admin_name":    admin.get("name")
                }
            }
            success = await self.notification_service.process_notification(notification_data)
            if success:
                success_count += 1
        return success_count > 0

    async def _get_signatory_details(self, signatory_id):
        # HARDCODED MOCK — données fictives permanentes
        return {
            "user_id": signatory_id,
            "email":   f"signataire{signatory_id}@guot.cg",
            "phone":   f"+24212345678{signatory_id % 10}",
            "name":    f"Signataire {signatory_id}"
        }

    async def _get_admin_contacts(self):
        # HARDCODED MOCK — données fictives permanentes
        return [
            {"user_id": 1001, "email": "admin1@guot.cg", "phone": "+242111111111", "name": "Admin GUOT 1"},
            {"user_id": 1002, "email": "admin2@guot.cg", "phone": "+242222222222", "name": "Admin GUOT 2"},
        ]
```

---

### 2.7 — `app/repositories/notification_repository.py`

```python
import logging
from typing import Optional, List
from datetime import datetime
from sqlalchemy.orm import Session
from sqlalchemy.exc import SQLAlchemyError
from ..models.notification import Notification, NotificationStatus

logger = logging.getLogger(__name__)

class NotificationRepository:

    def __init__(self, db: Session):
        self.db = db

    def create(self, user_id, email, event_type, message_code, message_content=None):
        try:
            notification = Notification(
                user_id=user_id, email=email, event_type=event_type,
                message_code=message_code, message_content=message_content,
                status=NotificationStatus.PENDING
            )
            self.db.add(notification)
            self.db.commit()
            self.db.refresh(notification)
            return notification
        except SQLAlchemyError as e:
            logger.error(f"Error creating notification: {e}")
            self.db.rollback()
            return None

    def get_by_id(self, notification_id):
        try:
            return self.db.query(Notification).filter(Notification.id == notification_id).first()
        except SQLAlchemyError as e:
            logger.error(f"Error getting notification by ID {notification_id}: {e}")
            return None

    def get_by_user(self, user_id, limit=100):
        try:
            return (self.db.query(Notification)
                    .filter(Notification.user_id == user_id)
                    .order_by(Notification.created_at.desc())
                    .limit(limit).all())
        except SQLAlchemyError as e:
            return []

    def get_pending_notifications(self):
        # ← PAS DE LIMIT → charge tout en mémoire
        try:
            return (self.db.query(Notification)
                    .filter(Notification.status == NotificationStatus.PENDING)
                    .order_by(Notification.created_at).all())
        except SQLAlchemyError as e:
            return []

    def update_status(self, notification_id, status, error_message=None):
        try:
            notification = self.get_by_id(notification_id)  # ← double SELECT
            if notification:
                notification.status = status
                if error_message:
                    notification.error_message = error_message
                if status == NotificationStatus.SENT:
                    notification.sent_at = datetime.utcnow()
                self.db.commit()
                return True
            return False
        except SQLAlchemyError as e:
            self.db.rollback()
            return False

    def increment_retry(self, notification_id):
        try:
            notification = self.get_by_id(notification_id)  # ← double SELECT
            if notification:
                notification.retry_count += 1
                self.db.commit()
                return True
            return False
        except SQLAlchemyError as e:
            self.db.rollback()
            return False

    def get_failed_notifications(self, max_retries=3):
        # ← LOGIQUE INVERSÉE : retourne celles >= max_retries (celles épuisées, pas à retenter)
        try:
            return (self.db.query(Notification)
                    .filter(Notification.status == NotificationStatus.FAILED)
                    .filter(Notification.retry_count >= max_retries)
                    .order_by(Notification.created_at.desc()).all())
        except SQLAlchemyError as e:
            return []
```

---

### 2.8 — `app/repositories/message_repository.py`

```python
import logging
from typing import Optional, List
from sqlalchemy.orm import Session
from sqlalchemy.exc import SQLAlchemyError
from ..models.message import Message

logger = logging.getLogger(__name__)

class MessageRepository:

    def __init__(self, db: Session):
        self.db = db

    def get_by_code(self, code):
        try:
            return self.db.query(Message).filter(Message.code == code).first()
        except SQLAlchemyError as e:
            logger.error(f"Error getting message by code {code}: {e}")
            return None

    def get_by_id(self, message_id):
        try:
            return self.db.query(Message).filter(Message.id == message_id).first()
        except SQLAlchemyError as e:
            return None

    def get_all(self):
        try:
            return self.db.query(Message).all()
        except SQLAlchemyError as e:
            return []

    def create(self, code, message_text):
        try:
            message = Message(code=code, message_text=message_text)
            self.db.add(message)
            self.db.commit()
            self.db.refresh(message)
            return message
        except SQLAlchemyError as e:
            self.db.rollback()
            return None

    def update(self, message_id, **kwargs):
        try:
            message = self.get_by_id(message_id)
            if message:
                for key, value in kwargs.items():
                    if hasattr(message, key):
                        setattr(message, key, value)
                self.db.commit()
                self.db.refresh(message)
                return message
            return None
        except SQLAlchemyError as e:
            self.db.rollback()
            return None

    def delete(self, message_id):
        try:
            message = self.get_by_id(message_id)
            if message:
                self.db.delete(message)
                self.db.commit()
                return True
            return False
        except SQLAlchemyError as e:
            self.db.rollback()
            return False
```

---

### 2.9 — `app/models/notification.py`

```python
from sqlalchemy import Column, Integer, String, Text, DateTime, Enum
from sqlalchemy.sql import func
import enum
from ..database import Base

class NotificationStatus(enum.Enum):
    PENDING  = "pending"
    SENT     = "sent"
    FAILED   = "failed"
    RETRYING = "retrying"

class Notification(Base):
    __tablename__ = "notifications"

    id              = Column(Integer, primary_key=True, index=True)
    user_id         = Column(Integer, nullable=False, index=True)
    email           = Column(String(255), nullable=False)
    event_type      = Column(String(100), nullable=False, index=True)
    message_code    = Column(String(100), nullable=False)
    status          = Column(Enum(NotificationStatus), default=NotificationStatus.PENDING, index=True)
    message_content = Column(Text)
    error_message   = Column(Text)
    retry_count     = Column(Integer, default=0)
    created_at      = Column(DateTime(timezone=True), server_default=func.now())
    sent_at         = Column(DateTime(timezone=True))

    def __repr__(self):
        return f"<Notification(id={self.id}, event='{self.event_type}', status='{self.status.value}')>"

    def to_dict(self):
        return {
            "id":              self.id,
            "user_id":         self.user_id,
            "email":           self.email,
            "event_type":      self.event_type,
            "message_code":    self.message_code,
            "status":          self.status.value,
            "message_content": self.message_content,
            "error_message":   self.error_message,
            "retry_count":     self.retry_count,
            "created_at":      self.created_at,
            "sent_at":         self.sent_at
        }
```

---

### 2.10 — `app/models/message.py`

```python
from sqlalchemy import Column, Integer, String, Text, DateTime
from sqlalchemy.sql import func
from ..database import Base

class Message(Base):
    __tablename__ = "messages"

    id           = Column(Integer, primary_key=True, index=True)
    code         = Column(String(100), unique=True, nullable=False, index=True)
    message_text = Column(Text, nullable=False)
    created_at   = Column(DateTime(timezone=True), server_default=func.now())
    updated_at   = Column(DateTime(timezone=True), onupdate=func.now())

    def __repr__(self):
        return f"<Message(code='{self.code}', text='{self.message_text[:50]}...')>"

    def to_dict(self):
        return {
            "id":           self.id,
            "code":         self.code,
            "message_text": self.message_text,
            "created_at":   self.created_at,
            "updated_at":   self.updated_at
        }
```

---

### 2.11 — `app/config/settings.py`

```python
import os
from typing import Optional
from pydantic import BaseSettings, validator   # ← Pydantic v1 uniquement (incompatible v2)

class Settings(BaseSettings):
    # Application
    app_name:    str  = "Notification Microservice"
    app_version: str  = "2.0.0"
    debug:       bool = False

    # Database
    database_url:  str  = "postgresql+psycopg2://postgres:postgres@localhost:5432/notifydb"
    database_echo: bool = False

    # RabbitMQ
    rabbit_url:                        str = "amqp://guest:guest@rabbitmq:5672/"
    rabbit_queue_name:                 str = "notifications"
    rabbit_dlx_name:                   str = "notifications_dlx"
    rabbit_dlx_routing_key:            str = "notifications_dlq"
    rabbit_connection_pool_size:       int = 10
    rabbit_max_channels_per_connection:int = 10

    # Email
    smtp_host:     Optional[str] = None
    smtp_port:     int           = 587
    smtp_username: Optional[str] = None
    smtp_password: Optional[str] = None
    smtp_use_tls:  bool          = True
    email_from:    Optional[str] = None

    # SMS Gateway
    sms_gateway_url:     Optional[str] = None
    sms_gateway_api_key: Optional[str] = None

    # Logging
    log_level:  str = "INFO"
    log_format: str = "%(asctime)s - %(name)s - %(levelname)s - %(message)s"

    # Worker
    worker_max_retries: int = 3
    worker_retry_delay: int = 5   # secondes
    worker_batch_size:  int = 10

    # Health Check
    health_check_interval: int = 30  # secondes

    @validator("database_url")
    def validate_database_url(cls, v):
        if not v.startswith(("postgresql://", "postgresql+psycopg2://")):
            raise ValueError("Database URL must start with postgresql:// or postgresql+psycopg2://")
        return v

    @validator("rabbit_url")
    def validate_rabbit_url(cls, v):
        if not v.startswith("amqp://") and not v.startswith("amqps://"):
            raise ValueError("RabbitMQ URL must start with amqp:// or amqps://")
        return v

    @validator("log_level")
    def validate_log_level(cls, v):
        valid_levels = ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
        if v.upper() not in valid_levels:
            raise ValueError(f"Log level must be one of: {valid_levels}")
        return v.upper()

    @validator("smtp_host", "smtp_username", "smtp_password", "email_from")
    def validate_smtp_config(cls, v, values, field):
        smtp_fields = ["smtp_host", "smtp_username", "smtp_password", "email_from"]
        if field.name in smtp_fields and v is not None:
            for other_field in smtp_fields:
                if other_field != field.name and values.get(other_field) is None:
                    raise ValueError(f"If {field.name} is set, {other_field} must also be set")
        return v

    @validator("sms_gateway_url", "sms_gateway_api_key")
    def validate_sms_config(cls, v, values, field):
        sms_fields = ["sms_gateway_url", "sms_gateway_api_key"]
        if field.name in sms_fields and v is not None:
            for other_field in sms_fields:
                if other_field != field.name and values.get(other_field) is None:
                    raise ValueError(f"If {field.name} is set, {other_field} must also be set")
        return v

    class Config:
        env_file          = ".env"
        env_file_encoding = "utf-8"
        case_sensitive    = False

_settings: Optional[Settings] = None

def get_settings() -> Settings:
    global _settings
    if _settings is None:
        _settings = Settings()
    return _settings

def reload_settings():
    global _settings
    _settings = None
```

---

### 2.12 — `app/database.py`

```python
import logging
from sqlalchemy import create_engine, MetaData      # MetaData importé, jamais utilisé
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker, Session
from sqlalchemy.pool import StaticPool              # StaticPool importé, jamais utilisé
from .config.settings import get_settings

logger = logging.getLogger(__name__)

settings = get_settings()   # ← exécuté à l'import : connexion DB tentée immédiatement

DATABASE_URL = settings.database_url

engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=True,
    pool_recycle=300,
    echo=settings.database_echo
)

SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base         = declarative_base()

def get_db() -> Session:
    """Générateur de session (prévu pour FastAPI Depends)"""
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

def init_db():
    """Crée les tables — SYNCHRONE, appelé avec await dans test_worker.py (TypeError)"""
    try:
        Base.metadata.create_all(bind=engine)   # ← ne voit aucun modèle si non importés avant
        logger.info("Database tables created successfully")
    except Exception as e:
        logger.error(f"Error creating database tables: {e}")
        raise

def check_db_connection():
    try:
        db = SessionLocal()
        db.execute("SELECT 1")   # ← SQLAlchemy 2.x : doit être text("SELECT 1")
        db.close()
        return True
    except Exception as e:
        logger.error(f"Database connection failed: {e}")
        return False
```

---

### 2.13 — `app/utils/logging_config.py`

```python
import logging
import json
import time
from typing import Dict, Any
from datetime import datetime

class JSONFormatter(logging.Formatter):
    def format(self, record):
        log_entry = {
            'timestamp': datetime.utcnow().isoformat(),
            'level':     record.levelname,
            'logger':    record.name,
            'message':   record.getMessage(),
            'module':    record.module,
            'function':  record.funcName,
            'line':      record.lineno
        }
        if hasattr(record, 'notification_id'): log_entry['notification_id'] = record.notification_id
        if hasattr(record, 'event_type'):      log_entry['event_type']      = record.event_type
        if hasattr(record, 'user_id'):         log_entry['user_id']         = record.user_id
        if hasattr(record, 'channel'):         log_entry['channel']         = record.channel
        if hasattr(record, 'priority'):        log_entry['priority']        = record.priority
        if record.exc_info:
            log_entry['exception'] = self.formatException(record.exc_info)
        return json.dumps(log_entry)

def setup_logging(level: str = "INFO", format_type: str = "json"):
    root_logger = logging.getLogger()
    root_logger.setLevel(getattr(logging, level.upper()))
    for handler in root_logger.handlers[:]:
        root_logger.removeHandler(handler)
    console_handler = logging.StreamHandler()
    console_handler.setLevel(getattr(logging, level.upper()))
    if format_type.lower() == "json":
        formatter = JSONFormatter()
    else:
        formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
    console_handler.setFormatter(formatter)
    root_logger.addHandler(console_handler)
    setup_cdc_loggers()
    return root_logger

def setup_cdc_loggers():
    # Crée des loggers nommés sans handlers propres → propagation au root logger
    logging.getLogger('cdc.notification').setLevel(logging.INFO)
    logging.getLogger('cdc.email').setLevel(logging.INFO)
    logging.getLogger('cdc.sms').setLevel(logging.INFO)
    logging.getLogger('cdc.errors').setLevel(logging.ERROR)

class NotificationLogger:
    def __init__(self):
        self.logger = logging.getLogger('cdc.notification')

    def log_processing_start(self, event, user_id, notification_id=None):
        self.logger.info(f"Processing CDC notification: {event}",
                         extra={'event_type': event, 'user_id': user_id, 'notification_id': notification_id})

    def log_processing_success(self, event, user_id, notification_id, channel):
        self.logger.info(f"Notification sent successfully: {event}",
                         extra={'event_type': event, 'user_id': user_id,
                                'notification_id': notification_id, 'channel': channel})

    def log_processing_failure(self, event, user_id, notification_id, error):
        self.logger.error(f"Notification processing failed: {event} - {error}",
                          extra={'event_type': event, 'user_id': user_id, 'notification_id': notification_id})

    def log_retry_attempt(self, notification_id, retry_count, error):
        self.logger.warning(f"Retry attempt {retry_count} for notification {notification_id}: {error}",
                            extra={'notification_id': notification_id, 'retry_count': retry_count})

class DeliveryLogger:
    def __init__(self):
        self.email_logger = logging.getLogger('cdc.email')
        self.sms_logger   = logging.getLogger('cdc.sms')

    def log_email_send(self, to_email, event, notification_id, success, error=None):
        extra = {'event_type': event, 'notification_id': notification_id}
        if success:
            self.email_logger.info(f"Email sent to {to_email} for {event}", extra=extra)
        else:
            self.email_logger.error(f"Email failed to {to_email} for {event}: {error}", extra=extra)

    def log_sms_send(self, to_phone, event, notification_id, success, error=None):
        extra = {'event_type': event, 'notification_id': notification_id}
        if success:
            self.sms_logger.info(f"SMS sent to {to_phone} for {event}", extra=extra)
        else:
            self.sms_logger.error(f"SMS failed to {to_phone} for {event}: {error}", extra=extra)

class PerformanceLogger:
    def __init__(self):
        self.logger = logging.getLogger('cdc.performance')

    def log_processing_time(self, event, processing_time, notification_id):
        self.logger.info(f"Notification processed in {processing_time:.3f}s",
                         extra={'event_type': event, 'notification_id': notification_id,
                                'processing_time_ms': processing_time * 1000})

    def log_delivery_rate(self, total_sent, total_failed, time_period):
        rate = (total_sent / (total_sent + total_failed)) * 100 if (total_sent + total_failed) > 0 else 0
        self.logger.info(f"Delivery rate: {rate:.2f}% ({total_sent}/{total_sent + total_failed})",
                         extra={'total_sent': total_sent, 'total_failed': total_failed,
                                'delivery_rate_percent': rate, 'time_period': time_period})
```

---

## 3 — CONFIGURATION RABBITMQ

### 3.1 Paramètres de la queue

| Paramètre | Valeur |
|-----------|--------|
| Nom de la queue | `notifications` (depuis `settings.rabbit_queue_name`) |
| Exchange utilisé | Exchange **default** (`""`) — pas d'exchange nommé |
| Routing key publish | `notifications` (égale au nom de la queue sur le default exchange) |
| DLQ routing key | `notifications_dlq` (chaîne : `f"{self.queue_name}_dlq"`) |
| DLX exchange | Exchange default (`""`) |
| `durable` | `True` |
| Prefetch count | **non configuré** — valeur par défaut aio-pika (illimité) |
| Concurrence | **un seul consumer** sur un seul channel |
| Retry côté applicatif | `WORKER_MAX_RETRIES=3`, `WORKER_RETRY_DELAY=5s` — configurés mais **jamais utilisés** |

### 3.2 Déclaration de la queue (code exact)

```python
# worker.py — start_consuming()
queue = await channel.declare_queue(
    self.queue_name,           # "notifications"
    durable=True,
    arguments={
        "x-dead-letter-exchange":    "",
        "x-dead-letter-routing-key": f"{self.queue_name}_dlq"  # "notifications_dlq"
    }
)
```

### 3.3 Consommation (code exact)

```python
# worker.py — start_consuming()
await queue.consume(self.message_handler)

# Run forever
await asyncio.Future()
```

### 3.4 Handler — ACK/NACK (code exact)

```python
# worker.py — message_handler()
async with message.process():     # ← auto-ACK à la sortie du bloc, quelle que soit l'issue
    try:
        message_body = message.body.decode()
        message_data = json.loads(message_body)
        success = await self.process_message(message_data)
        # success ou non : le message est ACKé dans tous les cas
    except json.JSONDecodeError as e:
        logger.error(f"Failed to decode JSON message: {e}")
        # ← message ACKé et perdu (pas de NACK, pas de republication en DLQ)
    except Exception as e:
        logger.error(f"Unexpected error in message handler: {e}")
        # ← idem
```

> **Note :** `message.process()` envoie un ACK automatique à la sortie du bloc `async with`, même en cas d'exception. Pour envoyer un NACK, il faudrait utiliser `message.process(requeue=True)` ou gérer manuellement `message.ack()` / `message.nack()`.

### 3.5 Publication (aucun code producteur dans le service)

Le microservice est **consommateur uniquement**. Aucun code de publication n'existe dans `worker.py`, `main.py` ou les services. Seul `test_worker.py` contient un exemple de connexion RabbitMQ, sans publication.

Exemple de publication utilisé dans les tests manuels (extrait de la documentation) :

```python
import aio_pika, json, asyncio

async def publish():
    connection = await aio_pika.connect_robust("amqp://guest:guest@localhost/")
    async with connection:
        channel = await connection.channel()
        await channel.default_exchange.publish(
            aio_pika.Message(json.dumps(message).encode()),
            routing_key="notifications"
        )
```

---

## 4 — FORMAT DES ÉVÉNEMENTS

### 4.1 Format général d'un message RabbitMQ

```json
{
  "event":   "<EVENT_TYPE>",
  "payload": { ... }
}
```

Format étendu (depuis un microservice SEG via IntegrationService) :

```json
{
  "microservice": "<nom_du_microservice>",
  "event":        "<EVENT_TYPE>",
  "payload":      { ... }
}
```

### 4.2 Champs obligatoires dans tous les payloads

| Champ | Type | Rôle |
|-------|------|------|
| `user_id` | integer | Identifiant utilisateur — **obligatoire**, rejet si absent |
| `email` | string | Adresse email de destination — **obligatoire** pour email |
| `phone` | string | Numéro international — **optionnel**, SMS ignoré si absent |

### 4.3 Catalogue complet des événements et leurs payloads

---

#### `ACCOUNT_CREATED`
Canal : EMAIL · Priorité : MEDIUM · Template email : `account_created.html`

```json
{
  "event": "ACCOUNT_CREATED",
  "payload": {
    "user_id":  12345,
    "email":    "test.user@guot.cg",
    "phone":    "+242123456789",
    "username": "testuser"
  }
}
```
Champs optionnels : `phone`, `username`

---

#### `PAYMENT_SUCCESS`
Canal : BOTH · Priorité : HIGH · Template email : `payment_success.html` · Template SMS : `payment_success.txt`

```json
{
  "event": "PAYMENT_SUCCESS",
  "payload": {
    "user_id":           12345,
    "email":             "test.user@guot.cg",
    "phone":             "+242123456789",
    "payment_reference": "PAY-2025-001",
    "amount":            "150000",
    "service_name":      "TI Declaration",
    "payment_method":    "virement"
  }
}
```
Champs obligatoires : `user_id`, `email`
Champs optionnels : `phone`, `payment_reference`, `amount`, `service_name`, `payment_method`

Template SMS : `GUOT: Paiement confirme! Ref: {{ payment_reference }}. Receve disponible: https://seg.guot.cg`

---

#### `PASSWORD_RESET`
Canal : BOTH · Priorité : HIGH · Template email : `password_reset.html` · Template SMS : `password_reset.txt`

```json
{
  "event": "PASSWORD_RESET",
  "payload": {
    "user_id":     12345,
    "email":       "test.user@guot.cg",
    "phone":       "+242123456789",
    "reset_token": "abc123def456"
  }
}
```
Template SMS : `GUOT: Reinit mot passe. Code: {{ reset_token[:6] }}. Valide 24h. https://seg.guot.cg/reset`
Template email : construit le lien `https://seg.guot.cg/reset-password?token={{ reset_token }}`

---

#### `DOSSIER_REJETE`
Canal : BOTH · Priorité : CRITICAL · Template email : `dossier_rejet.html` · Template SMS : `alert.txt`

```json
{
  "event": "DOSSIER_REJETE",
  "payload": {
    "user_id":           12345,
    "email":             "test.user@guot.cg",
    "phone":             "+242123456789",
    "dossier_reference": "DI-2025-001",
    "motif_rejet":       "Documents incomplets",
    "rejet_date":        "2025-01-15 10:30:00"
  }
}
```
Template SMS : `GUOT: ATTENTION! Dossier {{ dossier_reference }} rejeté. Motif: {{ motif_rejet|truncate(50) }}. Corrigez: https://seg.guot.cg`

---

#### `DOSSIER_APPROUVE`
Canal : EMAIL · Priorité : MEDIUM

```json
{
  "event": "DOSSIER_APPROUVE",
  "payload": {
    "user_id": 12345,
    "email":   "test.user@guot.cg",
    "phone":   "+242123456789"
  }
}
```

---

#### `ASSISTANCE_REQUEST`
Canal : EMAIL · Priorité : MEDIUM · Template email : `assistance.html` · Template SMS : `assistance.txt`

```json
{
  "event": "ASSISTANCE_REQUEST",
  "payload": {
    "user_id":             12345,
    "email":               "test.user@guot.cg",
    "phone":               "+242123456789",
    "ticket_number":       "TKT-2025-001",
    "request_type":        "Problème connexion",
    "request_description": "Impossible de se connecter à mon compte"
  }
}
```
Template SMS : `GUOT: Demande assistance recue. Ticket: {{ ticket_number }}. Suivi: https://seg.guot.cg/assistance`

---

#### `ASSISTANCE_RESPONSE`
Canal : EMAIL · Priorité : MEDIUM

```json
{
  "event": "ASSISTANCE_RESPONSE",
  "payload": {
    "user_id":       12345,
    "email":         "test.user@guot.cg",
    "ticket_number": "TKT-2025-001"
  }
}
```

---

#### `PAYMENT_FAILED`
Canal : EMAIL · Priorité : HIGH

```json
{
  "event": "PAYMENT_FAILED",
  "payload": {
    "user_id":           12345,
    "email":             "test.user@guot.cg",
    "payment_reference": "PAY-2025-002",
    "amount":            "150000"
  }
}
```

---

#### `ACCOUNT_SUSPENDED`
Canal : EMAIL · Priorité : HIGH

```json
{
  "event": "ACCOUNT_SUSPENDED",
  "payload": {
    "user_id": 12345,
    "email":   "test.user@guot.cg"
  }
}
```

---

#### `ACCOUNT_REACTIVATED`
Canal : EMAIL · Priorité : MEDIUM

```json
{
  "event": "ACCOUNT_REACTIVATED",
  "payload": {
    "user_id": 12345,
    "email":   "test.user@guot.cg"
  }
}
```

---

#### `TRANSPORT_CREATED` / `TRANSPORT_UPDATED` / `TRANSPORT_VALIDATED`
Canal : EMAIL · Priorité : MEDIUM

```json
{
  "event": "TRANSPORT_CREATED",
  "payload": {
    "user_id":        12345,
    "email":          "transporteur@guot.cg",
    "phone":          "+242123456789",
    "reference":      "TI-2025-001",
    "type_transport": "TI"
  }
}
```

---

#### `ASSURANCE_CREATED` / `ASSURANCE_APPROVED`
Canal : EMAIL · Priorité : MEDIUM

```json
{
  "event": "ASSURANCE_CREATED",
  "payload": {
    "user_id":        12345,
    "email":          "assure@guot.cg",
    "reference":      "AFI-2025-001",
    "type_assurance": "AFI"
  }
}
```

---

#### `ASSURANCE_EXPIRED`
Canal : EMAIL · Priorité : HIGH

```json
{
  "event": "ASSURANCE_EXPIRED",
  "payload": {
    "user_id":   12345,
    "email":     "assure@guot.cg",
    "reference": "AFI-2025-001"
  }
}
```

---

#### `INVOICE_CREATED`
Canal : EMAIL · Priorité : MEDIUM

```json
{
  "event": "INVOICE_CREATED",
  "payload": {
    "user_id":        12345,
    "email":          "client@guot.cg",
    "invoice_number": "INV-2025-001",
    "amount":         50000,
    "due_date":       "2025-02-01"
  }
}
```

---

#### `REFUND_PROCESSED`
Canal : EMAIL · Priorité : MEDIUM

```json
{
  "event": "REFUND_PROCESSED",
  "payload": {
    "user_id":           12345,
    "email":             "client@guot.cg",
    "payment_reference": "REF-2025-001",
    "amount":            50000
  }
}
```

---

#### `SYSTEM_ALERT` / `SECURITY_INCIDENT`
Canal : BOTH · Priorité : CRITICAL

```json
{
  "event": "SYSTEM_ALERT",
  "payload": {
    "user_id":       1001,
    "email":         "admin@guot.cg",
    "phone":         "+242111111111",
    "alert_type":    "SYSTEM_ALERT",
    "alert_details": { "message": "Service unavailable", "component": "database" },
    "admin_name":    "Admin GUOT 1"
  }
}
```

---

#### `SIGNATORY_ACTION_REQUIRED`
Canal : BOTH · Priorité : HIGH

```json
{
  "event": "SIGNATORY_ACTION_REQUIRED",
  "payload": {
    "user_id":         42,
    "email":           "signataire42@guot.cg",
    "phone":           "+242123456782",
    "dossier_id":      999,
    "action_required": "Signature du contrat d'import",
    "signatory_name":  "Signataire 42"
  }
}
```

---

#### `MANUAL_NOTIFICATION`
Canal : EMAIL · Priorité : LOW

```json
{
  "event": "MANUAL_NOTIFICATION",
  "payload": {
    "user_id": 12345,
    "email":   "utilisateur@guot.cg",
    "phone":   "+242123456789"
  }
}
```
Contenu libre — passé via `send_manual_notification(message=...)`

---

### 4.4 Événements SEG entrants (depuis microservices) — jamais traités en production

> L'`IntegrationService` est défini mais **jamais instancié ni appelé** depuis `worker.py`.
> Ces événements ne sont pas consommés dans le code actuel.

| Événement SEG entrant | Microservice | Converti en |
|----------------------|--------------|-------------|
| `DI_CREATED` | DI | `ACCOUNT_CREATED` |
| `DI_APPROVED` | DI | `DOSSIER_APPROUVE` |
| `DI_REJECTED` | DI | `DOSSIER_REJETE` |
| `DE_CREATED` | DE | `ACCOUNT_CREATED` |
| `DE_APPROVED` | DE | `DOSSIER_APPROUVE` |
| `DE_REJECTED` | DE | `DOSSIER_REJETE` |
| `TI_CREATED` | Transport | `TRANSPORT_CREATED` |
| `TI_UPDATED` | Transport | `TRANSPORT_UPDATED` |
| `TE_CREATED` | Transport | `TRANSPORT_CREATED` |
| `TRANSPORT_VALIDATED` | Transport | `TRANSPORT_VALIDATED` |
| `TRANSPORT_REJECTED` | Transport | `DOSSIER_REJETE` |
| `AFI_CREATED` | Assurance | `ASSURANCE_CREATED` |
| `AFI_APPROVED` | Assurance | `ASSURANCE_APPROVED` |
| `AFI_REJECTED` | Assurance | `DOSSIER_REJETE` |
| `AFI_EXPIRED` | Assurance | `ASSURANCE_EXPIRED` |
| `INVOICE_CREATED` | Facturation | `INVOICE_CREATED` |
| `PAYMENT_SUCCESS` | Facturation | `PAYMENT_SUCCESS` |
| `PAYMENT_FAILED` | Facturation | `PAYMENT_FAILED` |
| `REFUND_PROCESSED` | Facturation | `REFUND_PROCESSED` |
| `USER_CREATED` | Auth | `ACCOUNT_CREATED` |
| `USER_SUSPENDED` | Auth | `ACCOUNT_SUSPENDED` |
| `USER_REACTIVATED` | Auth | `ACCOUNT_REACTIVATED` |
| `PASSWORD_RESET_REQUESTED` | Auth | `PASSWORD_RESET` |

---

## 5 — BASE DE DONNÉES

### 5.1 Schéma SQL complet (source : `postgres/seed.sql`)

```sql
-- TABLE messages
CREATE TABLE IF NOT EXISTS messages (
  id           SERIAL PRIMARY KEY,
  code         VARCHAR(100) UNIQUE NOT NULL,
  message_text TEXT NOT NULL,
  created_at   TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
  updated_at   TIMESTAMP WITH TIME ZONE
);

-- TABLE notifications
CREATE TABLE IF NOT EXISTS notifications (
  id              SERIAL PRIMARY KEY,
  user_id         INTEGER NOT NULL,
  email           VARCHAR(255) NOT NULL,
  event_type      VARCHAR(100) NOT NULL,
  message_code    VARCHAR(100) NOT NULL,
  status          VARCHAR(20) DEFAULT 'pending',
  message_content TEXT,
  error_message   TEXT,
  retry_count     INTEGER DEFAULT 0,
  created_at      TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
  sent_at         TIMESTAMP WITH TIME ZONE
);

-- INDEX
CREATE INDEX IF NOT EXISTS idx_messages_code          ON messages(code);
CREATE INDEX IF NOT EXISTS idx_notifications_user_id  ON notifications(user_id);
CREATE INDEX IF NOT EXISTS idx_notifications_event_type ON notifications(event_type);
CREATE INDEX IF NOT EXISTS idx_notifications_status   ON notifications(status);
CREATE INDEX IF NOT EXISTS idx_notifications_created_at ON notifications(created_at);

-- DONNÉES INITIALES (3 templates sur 22+ événements)
INSERT INTO messages (code, message_text) VALUES
  ('ACCOUNT_CREATED', 'Bienvenue, votre compte est créé.'),
  ('PAYMENT_SUCCESS',  'Votre paiement a été confirmé.'),
  ('PASSWORD_RESET',   'Votre mot de passe a été réinitialisé.')
ON CONFLICT (code) DO NOTHING;
```

### 5.2 Divergences entre le SQL et l'ORM

| Point | seed.sql | ORM SQLAlchemy |
|-------|----------|----------------|
| `status` type | `VARCHAR(20)` | `Enum(NotificationStatus)` |
| Valeur par défaut status | `'pending'` (string) | `NotificationStatus.PENDING` (enum) |
| FK entre tables | Aucune | Aucune |
| Champ `phone` | Absent | Absent |
| `updated_at` sur notifications | Absent | Absent |

### 5.3 Table `notifications` — colonnes détaillées

| Colonne | Type SQL | ORM | Nullable | Index | Défaut |
|---------|----------|-----|----------|-------|--------|
| `id` | SERIAL | Integer PK | NON | PK | auto |
| `user_id` | INTEGER | Integer | NON | Oui | — |
| `email` | VARCHAR(255) | String(255) | NON | Non | — |
| `event_type` | VARCHAR(100) | String(100) | NON | Oui | — |
| `message_code` | VARCHAR(100) | String(100) | NON | Non | — |
| `status` | VARCHAR(20) | Enum | OUI | Oui | `'pending'` |
| `message_content` | TEXT | Text | OUI | Non | NULL |
| `error_message` | TEXT | Text | OUI | Non | NULL |
| `retry_count` | INTEGER | Integer | OUI | Non | `0` |
| `created_at` | TIMESTAMPTZ | DateTime(tz) | OUI | Oui | `NOW()` |
| `sent_at` | TIMESTAMPTZ | DateTime(tz) | OUI | Non | NULL |

### 5.4 Table `messages` — colonnes détaillées

| Colonne | Type SQL | ORM | Nullable | Index | Défaut |
|---------|----------|-----|----------|-------|--------|
| `id` | SERIAL | Integer PK | NON | PK | auto |
| `code` | VARCHAR(100) | String(100) UNIQUE | NON | Oui | — |
| `message_text` | TEXT | Text | NON | Non | — |
| `created_at` | TIMESTAMPTZ | DateTime(tz) | OUI | Non | `NOW()` |
| `updated_at` | TIMESTAMPTZ | DateTime(tz) | OUI | Non | NULL |

### 5.5 Templates en base vs templates en fichiers

| Code BDD | Fichier HTML | Fichier SMS |
|----------|-------------|-------------|
| `ACCOUNT_CREATED` | `account_created.html` | `account_created.txt` |
| `PAYMENT_SUCCESS` | `payment_success.html` | `payment_success.txt` |
| `PASSWORD_RESET` | `password_reset.html` | `password_reset.txt` |
| `DOSSIER_REJETE` | `dossier_rejet.html` | `alert.txt` |
| `ASSISTANCE_REQUEST` | `assistance.html` | `assistance.txt` |
| 17 autres codes ORM | Aucun fichier | Aucun fichier |

> Les fichiers HTML/SMS **ne sont jamais chargés** par le code applicatif.
> L'`EmailService` utilise exclusivement la table `messages` en BDD.
> La table `messages` n'a que 3 entrées en seed. Les 19 autres codes retombent sur `f"Notification for {event}"`.

---

## 6 — TEMPLATES DE NOTIFICATION

### 6.1 Templates email HTML (fichiers — non utilisés par le code)

**`account_created.html`** — Variables : `{{ user_id }}`
Lien CTA : `https://seg.guot.cg/login`

**`payment_success.html`** — Variables : `{{ payment_reference }}`, `{{ amount }}`, `{{ service_name }}`
Lien CTA : `https://seg.guot.cg/payments`

**`dossier_rejet.html`** — Variables : `{{ dossier_reference }}`, `{{ rejet_date }}`, `{{ motif_rejet }}`
Lien CTA : `https://seg.guot.cg/dossiers`

**`password_reset.html`** — Variables : `{{ reset_token }}`
Lien CTA : `https://seg.guot.cg/reset-password?token={{ reset_token }}`

**`assistance.html`** — Variables : `{{ ticket_number }}`, `{{ request_date }}`, `{{ request_type }}`, `{{ request_description }}`
Lien CTA : `https://seg.guot.cg/assistance`

### 6.2 Templates SMS texte (fichiers — potentiellement utilisés si gateway configurée)

| Fichier | Contenu brut |
|---------|-------------|
| `account_created.txt` | `GUOT: Bienvenue! Votre compte a ete cree avec succes. ID: {{ user_id }}. Accedez: https://seg.guot.cg` |
| `payment_success.txt` | `GUOT: Paiement confirme! Ref: {{ payment_reference }}. Receve disponible: https://seg.guot.cg` |
| `password_reset.txt` | `GUOT: Reinit mot passe. Code: {{ reset_token[:6] }}. Valide 24h. https://seg.guot.cg/reset` |
| `assistance.txt` | `GUOT: Demande assistance recue. Ticket: {{ ticket_number }}. Suivi: https://seg.guot.cg/assistance` |
| `alert.txt` | `GUOT: ATTENTION! Dossier {{ dossier_reference }} rejeté. Motif: {{ motif_rejet\|truncate(50) }}. Corrigez: https://seg.guot.cg` |

---

## 7 — INFRASTRUCTURE DOCKER

### 7.1 `docker-compose.yml` (fichier complet)

```yaml
version: "3.8"

services:

  db:
    image: postgres:15
    container_name: notify-db
    environment:
      POSTGRES_DB:       notifydb
      POSTGRES_USER:     postgres
      POSTGRES_PASSWORD: postgres
    ports:
      - "5432:5432"
    volumes:
      - pgdata:/var/lib/postgresql/data
    networks:
      - notify-net

  rabbitmq:
    image: rabbitmq:3-management
    container_name: notify-rabbit
    ports:
      - "5672:5672"
      - "15672:15672"
    networks:
      - notify-net

  notification:
    build: ./notification-py
    container_name: notification-py
    environment:
      DATABASE_URL: postgresql+psycopg2://postgres:postgres@db:5432/notifydb
      RABBIT_URL:   amqp://guest:guest@rabbitmq/
    depends_on:
      - db
      - rabbitmq
    ports:
      - "8000:8000"
    networks:
      - notify-net

volumes:
  pgdata:

networks:
  notify-net:
```

### 7.2 `notification-py/dockerfile` (fichier complet)

```dockerfile
FROM python:3.11-slim

WORKDIR /app

COPY ./app /app/app
COPY ./requirements.txt /app/requirements.txt

RUN pip install --no-cache-dir -r /app/requirements.txt

EXPOSE 8000

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
```

### 7.3 Problèmes Docker identifiés (faits bruts)

| N° | Problème | Localisation |
|----|----------|-------------|
| D1 | Le CMD lance `uvicorn app.main:app` → seul FastAPI démarre, le worker RabbitMQ ne démarre jamais | `dockerfile:CMD` |
| D2 | `depends_on` ne vérifie pas la santé des services (pas de `condition: service_healthy`) | `docker-compose.yml` |
| D3 | Credentials en clair dans `docker-compose.yml` (`postgres`/`postgres`, `guest`/`guest`) | `docker-compose.yml:environment` |
| D4 | Aucun `healthcheck` défini sur aucun service | `docker-compose.yml` |
| D5 | Aucun `restart: unless-stopped` / `restart: always` | `docker-compose.yml` |
| D6 | Aucun `resource limits` (cpu, memory) | `docker-compose.yml` |
| D7 | Le `.env` n'est pas copié dans l'image Docker | `dockerfile` |
| D8 | Le container tourne en `root` (pas de directive `USER`) | `dockerfile` |
| D9 | Aucun `seed.sql` monté dans l'init du conteneur PostgreSQL | `docker-compose.yml` |
| D10 | Pas de `PYTHONUNBUFFERED`, `PYTHONDONTWRITEBYTECODE` | `dockerfile` |

---

## 8 — CONFIGURATION ET VARIABLES D'ENVIRONNEMENT

### 8.1 `.env.example` (fichier complet)

```ini
# Application Settings
APP_NAME=Notification Microservice
APP_VERSION=2.0.0
DEBUG=false

# Database Configuration
DATABASE_URL=postgresql+psycopg2://postgres:postgres@localhost:5432/notifydb
DATABASE_ECHO=false

# RabbitMQ Configuration
RABBIT_URL=amqp://guest:guest@rabbitmq:5672/
RABBIT_QUEUE_NAME=notifications
RABBIT_CONNECTION_POOL_SIZE=10
RABBIT_MAX_CHANNELS_PER_CONNECTION=10

# Email Configuration (for future implementation)
SMTP_HOST=smtp.gmail.com
SMTP_PORT=587
SMTP_USERNAME=your-email@gmail.com
SMTP_PASSWORD=your-app-password
SMTP_USE_TLS=true
EMAIL_FROM=noreply@yourcompany.com

# SMS Gateway Configuration
SMS_GATEWAY_URL=https://api.sms-provider.com/send
SMS_GATEWAY_API_KEY=your-sms-api-key

# Logging Configuration
LOG_LEVEL=INFO
LOG_FORMAT=%(asctime)s - %(name)s - %(levelname)s - %(message)s

# Worker Configuration
WORKER_MAX_RETRIES=3
WORKER_RETRY_DELAY=5
WORKER_BATCH_SIZE=10

# Health Check Configuration
HEALTH_CHECK_INTERVAL=30
```

> Variables `RABBIT_DLX_NAME` et `RABBIT_DLX_ROUTING_KEY` présentes dans `settings.py` mais **absentes de `.env.example`**.

---

## 9 — DÉPENDANCES PYTHON

### 9.1 `requirements.txt` (fichier complet — sans versions épinglées)

```
fastapi
uvicorn[standard]
pydantic
aio-pika
SQLAlchemy
psycopg2-binary
python-dotenv
jinja2
httpx
```

> **Aucune version épinglée.** Aucun `requirements-lock.txt`. Aucun `pyproject.toml`.
> `pydantic` sans version → installe Pydantic v2 par défaut, incompatible avec `from pydantic import BaseSettings`.

---

## 10 — BUGS IDENTIFIÉS — INVENTAIRE BRUT

| N° | Sévérité | Fichier | Ligne | Description |
|----|----------|---------|-------|-------------|
| B1 | BLOQUANT | `email_service.py` | 5 | `from email.mime.html import MIMEHTML` — module inexistant → `ImportError` au démarrage |
| B2 | BLOQUANT | `settings.py` | 2 | `from pydantic import BaseSettings` — incompatible Pydantic v2 → `ImportError` |
| B3 | BLOQUANT | `worker.py` | 11,36 | `get_db_session()` importé et appelé — fonction inexistante dans `database.py` → `NameError` |
| B4 | BLOQUANT | `worker.py` | 28-32 | `aio_pika.pool_robust()` — fonction inexistante dans aio-pika → `AttributeError` |
| B5 | BLOQUANT | `dockerfile` | 11 | `CMD uvicorn app.main:app` — lance FastAPI uniquement, le worker RabbitMQ ne démarre jamais |
| B6 | FONCTIONNEL | `notification_service.py` | 310-315 | `_get_user_phone()` retourne toujours `None` → canal `BOTH` ne déclenche jamais de SMS |
| B7 | FONCTIONNEL | `notification_service.py` | 184 | `await self.notification_repo.create(...)` — `create()` est synchrone → comportement indéfini |
| B8 | FONCTIONNEL | `notification_service.py` | 240-244 | `template_vars` ne contient pas le payload → templates reçoivent des variables vides |
| B9 | FONCTIONNEL | `email_service.py` | 152 | Fallback silencieux `'ACCOUNT_CREATED'` pour 17 événements non mappés |
| B10 | FONCTIONNEL | `sms_service.py` | 145 | Fallback silencieux `'ACCOUNT_CREATED_SMS'` pour 17 événements non mappés |
| B11 | FONCTIONNEL | `sms_service.py` | 106-108 | `_send_via_gateway()` logue l'erreur mais ne raise pas → `send_sms()` retourne `True` en cas d'échec |
| B12 | FONCTIONNEL | `integration_service.py` | — | `IntegrationService` jamais instancié ni appelé dans le code de production |
| B13 | FONCTIONNEL | `integration_service.py` | 117,120 | `DI_CREATED`/`DE_CREATED` mappés sur `ACCOUNT_CREATED` — sémantique incorrecte |
| B14 | FONCTIONNEL | `integration_service.py` | 324-348 | `_get_signatory_details()` et `_get_admin_contacts()` : données hardcodées permanentes |
| B15 | FONCTIONNEL | `notification_repository.py` | 103-110 | `get_failed_notifications(max_retries)` : logique inversée — retourne celles `>= max_retries` (épuisées) |
| B16 | STRUCTUREL | `database.py` | 51 | `db.execute("SELECT 1")` — SQLAlchemy 2.x exige `text("SELECT 1")` → `ArgumentError` |
| B17 | STRUCTUREL | `database.py` | 38-45 | `init_db()` synchrone appelé avec `await` dans `test_worker.py` → `TypeError` |
| B18 | STRUCTUREL | `database.py` | 38-45 | `Base.metadata.create_all()` ne crée rien si les modèles ne sont pas importés avant |
| B19 | STRUCTUREL | `email_service.py` | 60 | Détection HTML par `'<' in content and '>' in content` — heuristic fragile |
| B20 | STRUCTUREL | `email_service.py` | 100-122 | `smtplib.SMTP()` synchrone dans une coroutine async — bloque la boucle d'événements |
| B21 | STRUCTUREL | `worker.py` | 77 | `async with message.process()` → ACK automatique même en cas d'échec, jamais de NACK |
| B22 | STRUCTUREL | `worker.py` | 36 | Session SQLAlchemy unique globale, non thread-safe, jamais fermée |
| B23 | STRUCTUREL | `notification_repository.py` | 58-67 | `get_pending_notifications()` sans LIMIT — full table scan en mémoire |
| B24 | STRUCTUREL | `notification_repository.py` | 72,92 | `update_status()` et `increment_retry()` : double SELECT (GET puis UPDATE) |
| B25 | STRUCTUREL | `models/notification.py` | — | Champ `phone` absent du modèle — numéro de téléphone non persisté |
| B26 | STRUCTUREL | `main.py` | 38 | RabbitMQ health check hardcodé `"healthy"` avec commentaire `TODO` |
| B27 | STRUCTUREL | `docker-compose.yml` | — | `seed.sql` non monté dans le conteneur PostgreSQL — tables non initialisées |
| B28 | SÉCURITÉ | `docker-compose.yml` | — | Credentials PostgreSQL et RabbitMQ en clair dans le fichier |
| B29 | SÉCURITÉ | `dockerfile` | — | Exécution en root, pas de directive `USER` |
| B30 | COMPATIBILITÉ | `requirements.txt` | — | Aucune version épinglée — installation non reproductible |
