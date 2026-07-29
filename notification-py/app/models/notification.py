"""
ORM model for the notifications table.

NotificationStatus is defined in the domain layer (app/domain/notification.py)
and imported here so existing `from ..models.notification import NotificationStatus`
imports keep working without any changes in repositories.
"""
from sqlalchemy import Column, Integer, String, Text, DateTime, Enum
from sqlalchemy.sql import func

from ..database import Base
from ..domain.notification import NotificationStatus  # single source of truth

# Re-export — keeps all existing `from ..models.notification import NotificationStatus` valid
__all__ = ["Notification", "NotificationStatus"]


class Notification(Base):
    """Persistent record of every notification attempt."""
    __tablename__ = "notifications"

    id              = Column(Integer,  primary_key=True, index=True)
    user_id         = Column(Integer,  nullable=False, index=True)
    email           = Column(String(255), nullable=False)
    phone           = Column(String(20),  nullable=True)
    event_type      = Column(String(100), nullable=False, index=True)
    message_code    = Column(String(100), nullable=False)
    status          = Column(
        Enum(NotificationStatus),
        default=NotificationStatus.PENDING,
        index=True,
    )
    message_content = Column(Text)
    error_message   = Column(Text)
    retry_count     = Column(Integer, default=0)
    created_at      = Column(DateTime(timezone=True), server_default=func.now())
    sent_at         = Column(DateTime(timezone=True))

    def __repr__(self) -> str:
        return (
            f"<Notification(id={self.id}, "
            f"event='{self.event_type}', "
            f"status='{self.status.value}')>"
        )

    def to_dict(self) -> dict:
        return {
            "id":              self.id,
            "user_id":         self.user_id,
            "email":           self.email,
            "phone":           self.phone,
            "event_type":      self.event_type,
            "message_code":    self.message_code,
            "status":          self.status.value,
            "message_content": self.message_content,
            "error_message":   self.error_message,
            "retry_count":     self.retry_count,
            "created_at":      self.created_at,
            "sent_at":         self.sent_at,
        }
