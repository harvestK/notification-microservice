#!/usr/bin/env python3
"""
Test script for notification worker functionality
"""

import asyncio
import json
import logging
from datetime import datetime

from app.config.settings import get_settings
from app.database import init_db
from app.repositories.notification_repository import NotificationRepository
from app.repositories.message_repository import MessageRepository
from app.services.notification_service import NotificationService
from app.utils.logging_config import setup_logging

# Setup logging
setup_logging(level="DEBUG", format_type="json")
logger = logging.getLogger(__name__)

async def test_notification_service():
    """Test notification service with sample data"""
    print("🧪 Testing Notification Service...")
    
    # Initialize database
    await init_db()
    
    # Setup repositories
    from app.database import get_db_session
    db_session = get_db_session()
    notification_repo = NotificationRepository(db_session)
    message_repo = MessageRepository(db_session)
    
    # Initialize notification service
    notification_service = NotificationService()
    notification_service.set_repositories(notification_repo, message_repo)
    
    # Test cases
    test_cases = [
        {
            "name": "Account Creation",
            "event": "ACCOUNT_CREATED",
            "payload": {
                "user_id": 12345,
                "email": "test.user@guot.cg",
                "phone": "+242123456789",
                "username": "testuser"
            }
        },
        {
            "name": "Payment Success",
            "event": "PAYMENT_SUCCESS",
            "payload": {
                "user_id": 12345,
                "email": "test.user@guot.cg",
                "payment_reference": "PAY-2025-001",
                "amount": "150000",
                "service_name": "TI Declaration"
            }
        },
        {
            "name": "Dossier Rejeté",
            "event": "DOSSIER_REJETE",
            "payload": {
                "user_id": 12345,
                "email": "test.user@guot.cg",
                "dossier_reference": "DI-2025-001",
                "motif_rejet": "Documents incomplets",
                "rejet_date": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            }
        },
        {
            "name": "Password Reset",
            "event": "PASSWORD_RESET",
            "payload": {
                "user_id": 12345,
                "email": "test.user@guot.cg",
                "reset_token": "abc123def456"
            }
        },
        {
            "name": "Assistance Request",
            "event": "ASSISTANCE_REQUEST",
            "payload": {
                "user_id": 12345,
                "email": "test.user@guot.cg",
                "ticket_number": "TKT-2025-001",
                "request_type": "Problème connexion",
                "request_description": "Impossible de se connecter à mon compte"
            }
        }
    ]
    
    # Run test cases
    results = []
    for i, test_case in enumerate(test_cases, 1):
        print(f"\n📋 Test {i}: {test_case['name']}")
        print(f"   Event: {test_case['event']}")
        print(f"   User ID: {test_case['payload']['user_id']}")
        
        try:
            success = await notification_service.process_notification(test_case)
            results.append({
                "test": test_case['name'],
                "success": success,
                "error": None
            })
            print(f"   ✅ Result: {'SUCCESS' if success else 'FAILED'}")
        except Exception as e:
            results.append({
                "test": test_case['name'],
                "success": False,
                "error": str(e)
            })
            print(f"   ❌ Error: {str(e)}")
    
    # Summary
    print(f"\n📊 Test Summary:")
    successful = sum(1 for r in results if r['success'])
    total = len(results)
    print(f"   Total: {total}")
    print(f"   Successful: {successful}")
    print(f"   Failed: {total - successful}")
    print(f"   Success Rate: {(successful/total)*100:.1f}%")
    
    return results

async def test_email_service():
    """Test email service configuration"""
    print("\n📧 Testing Email Service Configuration...")
    
    from app.services.email_service import EmailService
    from app.config.settings import get_settings
    
    settings = get_settings()
    email_service = EmailService()
    
    # Check configuration
    print(f"   SMTP Host: {settings.smtp_host}")
    print(f"   SMTP Port: {settings.smtp_port}")
    print(f"   SMTP Username: {settings.smtp_username}")
    print(f"   Email From: {settings.email_from}")
    
    if all([settings.smtp_host, settings.smtp_username, settings.smtp_password]):
        print("   ✅ Email configuration complete")
        return True
    else:
        print("   ⚠️  Email configuration incomplete (expected for testing)")
        return False

async def test_sms_service():
    """Test SMS service configuration"""
    print("\n📱 Testing SMS Service Configuration...")
    
    from app.services.sms_service import SMSService
    from app.config.settings import get_settings
    
    settings = get_settings()
    sms_service = SMSService()
    
    # Check configuration
    print(f"   SMS Gateway URL: {settings.sms_gateway_url}")
    print(f"   SMS API Key: {'SET' if settings.sms_gateway_api_key else 'NOT SET'}")
    
    if settings.sms_gateway_url:
        print("   ✅ SMS configuration complete")
        return True
    else:
        print("   ⚠️  SMS configuration incomplete (expected for testing)")
        return False

async def test_database_connection():
    """Test database connection"""
    print("\n🗄️ Testing Database Connection...")
    
    try:
        from app.database import init_db
        await init_db()
        print("   ✅ Database connection successful")
        return True
    except Exception as e:
        print(f"   ❌ Database connection failed: {str(e)}")
        return False

async def test_rabbitmq_connection():
    """Test RabbitMQ connection"""
    print("\n🐰 Testing RabbitMQ Connection...")
    
    try:
        import aio_pika
        from app.config.settings import get_settings
        
        settings = get_settings()
        connection = await aio_pika.connect_robust(
            settings.rabbit_url,
            timeout=10
        )
        await connection.close()
        print("   ✅ RabbitMQ connection successful")
        return True
    except Exception as e:
        print(f"   ❌ RabbitMQ connection failed: {str(e)}")
        return False

async def main():
    """Main test function"""
    print("🚀 Starting Notification Microservice Tests")
    print("=" * 50)
    
    # Test configurations
    config_tests = [
        ("Database", test_database_connection),
        ("RabbitMQ", test_rabbitmq_connection),
        ("Email Service", test_email_service),
        ("SMS Service", test_sms_service),
    ]
    
    config_results = []
    for test_name, test_func in config_tests:
        try:
            success = await test_func()
            config_results.append((test_name, success))
        except Exception as e:
            print(f"   ❌ {test_name} test error: {str(e)}")
            config_results.append((test_name, False))
    
    print(f"\n🔧 Configuration Test Summary:")
    for test_name, success in config_results:
        status = "✅ PASS" if success else "❌ FAIL"
        print(f"   {test_name}: {status}")
    
    # Test notification service only if basic configs work
    db_ok = any(name == "Database" and success for name, success in config_results)
    if db_ok:
        print("\n" + "=" * 50)
        await test_notification_service()
    else:
        print("\n⚠️  Skipping notification tests due to database connection issues")
    
    print("\n🏁 Tests completed!")

if __name__ == "__main__":
    asyncio.run(main())
