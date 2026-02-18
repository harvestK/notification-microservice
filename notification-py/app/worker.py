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
            
            # Use NotificationService to process the message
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
    
    # Configure logging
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
