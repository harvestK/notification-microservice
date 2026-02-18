import logging
import json
import time
from typing import Dict, Any
from datetime import datetime

class JSONFormatter(logging.Formatter):
    """Custom JSON formatter for structured logging"""
    
    def format(self, record):
        log_entry = {
            'timestamp': datetime.utcnow().isoformat(),
            'level': record.levelname,
            'logger': record.name,
            'message': record.getMessage(),
            'module': record.module,
            'function': record.funcName,
            'line': record.lineno
        }
        
        # Add extra fields if they exist
        if hasattr(record, 'notification_id'):
            log_entry['notification_id'] = record.notification_id
        if hasattr(record, 'event_type'):
            log_entry['event_type'] = record.event_type
        if hasattr(record, 'user_id'):
            log_entry['user_id'] = record.user_id
        if hasattr(record, 'channel'):
            log_entry['channel'] = record.channel
        if hasattr(record, 'priority'):
            log_entry['priority'] = record.priority
        
        # Add exception info if present
        if record.exc_info:
            log_entry['exception'] = self.formatException(record.exc_info)
        
        return json.dumps(log_entry)

def setup_logging(level: str = "INFO", format_type: str = "json"):
    """Setup structured logging for the application"""
    
    # Create root logger
    root_logger = logging.getLogger()
    root_logger.setLevel(getattr(logging, level.upper()))
    
    # Remove existing handlers
    for handler in root_logger.handlers[:]:
        root_logger.removeHandler(handler)
    
    # Create console handler
    console_handler = logging.StreamHandler()
    console_handler.setLevel(getattr(logging, level.upper()))
    
    # Set formatter
    if format_type.lower() == "json":
        formatter = JSONFormatter()
    else:
        formatter = logging.Formatter(
            '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
        )
    
    console_handler.setFormatter(formatter)
    root_logger.addHandler(console_handler)
    
    # Create specific loggers for CDC compliance
    setup_cdc_loggers()
    
    return root_logger

def setup_cdc_loggers():
    """Setup specific loggers for CDC compliance tracking"""
    
    # Notification processing logger
    notification_logger = logging.getLogger('cdc.notification')
    notification_logger.setLevel(logging.INFO)
    
    # Email sending logger
    email_logger = logging.getLogger('cdc.email')
    email_logger.setLevel(logging.INFO)
    
    # SMS sending logger
    sms_logger = logging.getLogger('cdc.sms')
    sms_logger.setLevel(logging.INFO)
    
    # Error tracking logger
    error_logger = logging.getLogger('cdc.errors')
    error_logger.setLevel(logging.ERROR)

class NotificationLogger:
    """Specialized logger for CDC notification tracking"""
    
    def __init__(self):
        self.logger = logging.getLogger('cdc.notification')
    
    def log_processing_start(self, event: str, user_id: int, notification_id: int = None):
        """Log notification processing start"""
        extra = {
            'event_type': event,
            'user_id': user_id,
            'notification_id': notification_id
        }
        self.logger.info(f"Processing CDC notification: {event}", extra=extra)
    
    def log_processing_success(self, event: str, user_id: int, notification_id: int, channel: str):
        """Log successful notification processing"""
        extra = {
            'event_type': event,
            'user_id': user_id,
            'notification_id': notification_id,
            'channel': channel
        }
        self.logger.info(f"Notification sent successfully: {event}", extra=extra)
    
    def log_processing_failure(self, event: str, user_id: int, notification_id: int, error: str):
        """Log failed notification processing"""
        extra = {
            'event_type': event,
            'user_id': user_id,
            'notification_id': notification_id
        }
        self.logger.error(f"Notification processing failed: {event} - {error}", extra=extra)
    
    def log_retry_attempt(self, notification_id: int, retry_count: int, error: str):
        """Log retry attempt"""
        extra = {
            'notification_id': notification_id,
            'retry_count': retry_count
        }
        self.logger.warning(f"Retry attempt {retry_count} for notification {notification_id}: {error}", extra=extra)

class DeliveryLogger:
    """Specialized logger for delivery tracking"""
    
    def __init__(self):
        self.email_logger = logging.getLogger('cdc.email')
        self.sms_logger = logging.getLogger('cdc.sms')
    
    def log_email_send(self, to_email: str, event: str, notification_id: int, success: bool, error: str = None):
        """Log email sending attempt"""
        extra = {
            'event_type': event,
            'notification_id': notification_id,
            'to_email': to_email
        }
        
        if success:
            self.email_logger.info(f"Email sent to {to_email} for {event}", extra=extra)
        else:
            self.email_logger.error(f"Email failed to {to_email} for {event}: {error}", extra=extra)
    
    def log_sms_send(self, to_phone: str, event: str, notification_id: int, success: bool, error: str = None):
        """Log SMS sending attempt"""
        extra = {
            'event_type': event,
            'notification_id': notification_id,
            'to_phone': to_phone
        }
        
        if success:
            self.sms_logger.info(f"SMS sent to {to_phone} for {event}", extra=extra)
        else:
            self.sms_logger.error(f"SMS failed to {to_phone} for {event}: {error}", extra=extra)

class PerformanceLogger:
    """Logger for performance metrics"""
    
    def __init__(self):
        self.logger = logging.getLogger('cdc.performance')
    
    def log_processing_time(self, event: str, processing_time: float, notification_id: int):
        """Log notification processing time"""
        extra = {
            'event_type': event,
            'notification_id': notification_id,
            'processing_time_ms': processing_time * 1000
        }
        self.logger.info(f"Notification processed in {processing_time:.3f}s", extra=extra)
    
    def log_delivery_rate(self, total_sent: int, total_failed: int, time_period: str):
        """Log delivery rate metrics"""
        delivery_rate = (total_sent / (total_sent + total_failed)) * 100 if (total_sent + total_failed) > 0 else 0
        extra = {
            'total_sent': total_sent,
            'total_failed': total_failed,
            'delivery_rate_percent': delivery_rate,
            'time_period': time_period
        }
        self.logger.info(f"Delivery rate: {delivery_rate:.2f}% ({total_sent}/{total_sent + total_failed})", extra=extra)
