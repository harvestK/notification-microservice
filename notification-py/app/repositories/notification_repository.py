import logging
from typing import Optional, List
from datetime import datetime
from sqlalchemy.orm import Session
from sqlalchemy.exc import SQLAlchemyError
from ..models.notification import Notification, NotificationStatus

logger = logging.getLogger(__name__)

class NotificationRepository:
    """Repository for Notification model operations"""

    def __init__(self, db: Session):
        self.db = db

    def create(self, user_id: int, email: str, event_type: str,
               message_code: str, message_content: str = None,
               phone: str = None) -> Optional[Notification]:
        """Create a new notification"""
        try:
            notification = Notification(
                user_id=user_id,
                email=email,
                phone=phone,
                event_type=event_type,
                message_code=message_code,
                message_content=message_content,
                status=NotificationStatus.PENDING
            )
            self.db.add(notification)
            self.db.commit()
            self.db.refresh(notification)
            logger.info(f"Created notification for user {user_id}, event {event_type}")
            return notification
        except SQLAlchemyError as e:
            logger.error(f"Error creating notification: {e}")
            self.db.rollback()
            return None

    def get_by_id(self, notification_id: int) -> Optional[Notification]:
        """Get notification by ID"""
        try:
            return self.db.query(Notification).filter(Notification.id == notification_id).first()
        except SQLAlchemyError as e:
            logger.error(f"Error getting notification by ID {notification_id}: {e}")
            return None

    def get_by_user(self, user_id: int, limit: int = 100) -> List[Notification]:
        """Get notifications by user ID"""
        try:
            return (self.db.query(Notification)
                    .filter(Notification.user_id == user_id)
                    .order_by(Notification.created_at.desc())
                    .limit(limit)
                    .all())
        except SQLAlchemyError as e:
            logger.error(f"Error getting notifications for user {user_id}: {e}")
            return []

    def get_pending_notifications(self) -> List[Notification]:
        """Get all pending notifications"""
        try:
            return (self.db.query(Notification)
                    .filter(Notification.status == NotificationStatus.PENDING)
                    .order_by(Notification.created_at)
                    .all())
        except SQLAlchemyError as e:
            logger.error(f"Error getting pending notifications: {e}")
            return []

    def update_status(self, notification_id: int, status: NotificationStatus,
                      error_message: str = None) -> bool:
        """Update notification status"""
        try:
            notification = self.get_by_id(notification_id)
            if notification:
                notification.status = status
                if error_message:
                    notification.error_message = error_message
                if status == NotificationStatus.SENT:
                    notification.sent_at = datetime.utcnow()
                self.db.commit()
                logger.info(f"Updated notification {notification_id} status to {status.value}")
                return True
            return False
        except SQLAlchemyError as e:
            logger.error(f"Error updating notification status: {e}")
            self.db.rollback()
            return False

    def increment_retry(self, notification_id: int) -> bool:
        """Increment retry count"""
        try:
            notification = self.get_by_id(notification_id)
            if notification:
                notification.retry_count += 1
                self.db.commit()
                return True
            return False
        except SQLAlchemyError as e:
            logger.error(f"Error incrementing retry count: {e}")
            self.db.rollback()
            return False

    def list_all(
        self,
        user_id: Optional[int] = None,
        status: Optional[str] = None,
        event_type: Optional[str] = None,
        limit: int = 50,
        offset: int = 0,
    ) -> List[Notification]:
        """List notifications with optional filters and pagination."""
        try:
            q = self.db.query(Notification)
            if user_id is not None:
                q = q.filter(Notification.user_id == user_id)
            if status is not None:
                q = q.filter(Notification.status == status)
            if event_type is not None:
                q = q.filter(Notification.event_type == event_type)
            return (q.order_by(Notification.created_at.desc())
                     .offset(offset)
                     .limit(limit)
                     .all())
        except SQLAlchemyError as e:
            logger.error(f"Error listing notifications: {e}")
            return []

    def get_failed_notifications(self, max_retries: int = 3) -> List[Notification]:
        """Get notifications that failed after max retries"""
        try:
            return (self.db.query(Notification)
                    .filter(Notification.status == NotificationStatus.FAILED)
                    .filter(Notification.retry_count >= max_retries)
                    .order_by(Notification.created_at.desc())
                    .all())
        except SQLAlchemyError as e:
            logger.error(f"Error getting failed notifications: {e}")
            return []
