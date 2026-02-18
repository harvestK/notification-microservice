from sqlalchemy import Column, Integer, String, Text, DateTime
from sqlalchemy.sql import func
from ..database import Base

class Message(Base):
    """Message template model"""
    __tablename__ = "messages"
    
    id = Column(Integer, primary_key=True, index=True)
    code = Column(String(100), unique=True, nullable=False, index=True)
    message_text = Column(Text, nullable=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    updated_at = Column(DateTime(timezone=True), onupdate=func.now())
    
    def __repr__(self):
        return f"<Message(code='{self.code}', text='{self.message_text[:50]}...')>"
    
    def to_dict(self):
        """Convert to dictionary"""
        return {
            "id": self.id,
            "code": self.code,
            "message_text": self.message_text,
            "created_at": self.created_at,
            "updated_at": self.updated_at
        }
