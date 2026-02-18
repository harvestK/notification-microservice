"""
Repository pattern for database operations.
"""

from .message_repository import MessageRepository
from .notification_repository import NotificationRepository

__all__ = ["MessageRepository", "NotificationRepository"]
