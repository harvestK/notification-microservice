"""
Notification domain — core business concepts.

Pure Python: no SQLAlchemy, no FastAPI, no external framework.
These enums are the single source of truth; infrastructure layers
(ORM models, service orchestrators) import from here.
"""
from enum import Enum


class NotificationStatus(Enum):
    """Lifecycle state of a notification record."""
    PENDING  = "pending"
    SENT     = "sent"
    FAILED   = "failed"
    RETRYING = "retrying"


class NotificationChannel(Enum):
    """Delivery channel for a notification."""
    EMAIL = "email"
    SMS   = "sms"
    BOTH  = "both"


class NotificationPriority(Enum):
    """Business priority level — influences channel selection and SLA."""
    LOW      = "low"
    MEDIUM   = "medium"
    HIGH     = "high"
    CRITICAL = "critical"
