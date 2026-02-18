"""
Database models for the notification microservice.
"""

from .message import Message
from .notification import Notification

__all__ = ["Message", "Notification"]
