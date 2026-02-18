import logging
from typing import Optional, List
from sqlalchemy.orm import Session
from sqlalchemy.exc import SQLAlchemyError
from ..models.message import Message

logger = logging.getLogger(__name__)

class MessageRepository:
    """Repository for Message model operations"""
    
    def __init__(self, db: Session):
        self.db = db
    
    def get_by_code(self, code: str) -> Optional[Message]:
        """Get message by code"""
        try:
            return self.db.query(Message).filter(Message.code == code).first()
        except SQLAlchemyError as e:
            logger.error(f"Error getting message by code {code}: {e}")
            return None
    
    def get_by_id(self, message_id: int) -> Optional[Message]:
        """Get message by ID"""
        try:
            return self.db.query(Message).filter(Message.id == message_id).first()
        except SQLAlchemyError as e:
            logger.error(f"Error getting message by ID {message_id}: {e}")
            return None
    
    def get_all(self) -> List[Message]:
        """Get all messages"""
        try:
            return self.db.query(Message).all()
        except SQLAlchemyError as e:
            logger.error(f"Error getting all messages: {e}")
            return []
    
    def create(self, code: str, message_text: str) -> Optional[Message]:
        """Create a new message"""
        try:
            message = Message(code=code, message_text=message_text)
            self.db.add(message)
            self.db.commit()
            self.db.refresh(message)
            logger.info(f"Created message with code: {code}")
            return message
        except SQLAlchemyError as e:
            logger.error(f"Error creating message: {e}")
            self.db.rollback()
            return None
    
    def update(self, message_id: int, **kwargs) -> Optional[Message]:
        """Update message"""
        try:
            message = self.get_by_id(message_id)
            if message:
                for key, value in kwargs.items():
                    if hasattr(message, key):
                        setattr(message, key, value)
                self.db.commit()
                self.db.refresh(message)
                logger.info(f"Updated message ID: {message_id}")
                return message
            return None
        except SQLAlchemyError as e:
            logger.error(f"Error updating message {message_id}: {e}")
            self.db.rollback()
            return None
    
    def delete(self, message_id: int) -> bool:
        """Delete message"""
        try:
            message = self.get_by_id(message_id)
            if message:
                self.db.delete(message)
                self.db.commit()
                logger.info(f"Deleted message ID: {message_id}")
                return True
            return False
        except SQLAlchemyError as e:
            logger.error(f"Error deleting message {message_id}: {e}")
            self.db.rollback()
            return False
