# 🧪 Testing Guide - Notification Microservice

## 📋 Prerequisites

### **1. Environment Setup**
```bash
# Copy test environment file
cp .env.test .env

# Edit .env with your test values
nano .env
```

### **2. Dependencies**
```bash
# Install dependencies
pip install -r requirements.txt

# Start required services
docker-compose up -d db rabbitmq
```

### **3. Database Setup**
```bash
# Wait for services to start
sleep 10

# Run database migrations/seed
python -c "
from app.database import init_db
import asyncio
asyncio.run(init_db())
"
```

## 🚀 Running Tests

### **Configuration Tests**
```bash
# Test all configurations and basic functionality
python test_worker.py
```

**Expected Output:**
```
🚀 Starting Notification Microservice Tests
==================================================
🗄️ Testing Database Connection...
   ✅ Database connection successful
🐰 Testing RabbitMQ Connection...
   ✅ RabbitMQ connection successful
📧 Testing Email Service Configuration...
   ⚠️  Email configuration incomplete (expected for testing)
📱 Testing SMS Service Configuration...
   ⚠️  SMS configuration incomplete (expected for testing)

🔧 Configuration Test Summary:
   Database: ✅ PASS
   RabbitMQ: ✅ PASS
   Email Service: ❌ FAIL
   SMS Service: ❌ FAIL
```

### **Notification Service Tests**
If database and RabbitMQ tests pass, the script will test the notification service:

**Test Cases:**
1. **Account Creation** - Tests ACCOUNT_CREATED event
2. **Payment Success** - Tests PAYMENT_SUCCESS event  
3. **Dossier Rejeté** - Tests DOSSIER_REJETE event
4. **Password Reset** - Tests PASSWORD_RESET event
5. **Assistance Request** - Tests ASSISTANCE_REQUEST event

**Expected Output:**
```
📋 Test 1: Account Creation
   Event: ACCOUNT_CREATED
   User ID: 12345
   ✅ Result: SUCCESS

📋 Test 2: Payment Success
   Event: PAYMENT_SUCCESS
   User ID: 12345
   ✅ Result: SUCCESS

📊 Test Summary:
   Total: 5
   Successful: 5
   Failed: 0
   Success Rate: 100.0%
```

## 🔍 Manual Testing

### **1. Worker Test**
```bash
# Start the worker (in background)
python -m app.worker &

# Send test message to RabbitMQ
python -c "
import asyncio
import aio_pika
import json

async def send_test_message():
    connection = await aio_pika.connect_robust('amqp://guest:guest@localhost:5672/')
    channel = await connection.channel()
    
    message = {
        'event': 'ACCOUNT_CREATED',
        'payload': {
            'user_id': 99999,
            'email': 'test@example.com',
            'username': 'testuser'
        }
    }
    
    await channel.default_exchange.publish(
        aio_pika.Message(
            json.dumps(message).encode(),
            content_type='application/json'
        ),
        routing_key='notifications'
    )
    
    await connection.close()

asyncio.run(send_test_message())
print('✅ Test message sent to RabbitMQ')
"
```

### **2. Check Logs**
```bash
# View structured logs
tail -f /var/log/notifications.log | jq .

# Expected log format:
{
  "timestamp": "2025-02-18T10:00:00.000Z",
  "level": "INFO",
  "logger": "cdc.notification",
  "message": "Processing CDC notification: ACCOUNT_CREATED",
  "user_id": 99999,
  "notification_id": 1,
  "event_type": "ACCOUNT_CREATED"
}
```

### **3. Database Verification**
```bash
# Connect to database
psql -h localhost -U postgres -d notifydb

# Check notifications table
SELECT * FROM notifications ORDER BY created_at DESC LIMIT 5;

# Check messages table
SELECT * FROM messages WHERE code IN ('ACCOUNT_CREATED', 'PAYMENT_SUCCESS');
```

## 🐛 Common Issues & Solutions

### **Issue: Database Connection Failed**
```bash
# Check PostgreSQL is running
docker ps | grep postgres

# Check connection string
echo $DATABASE_URL

# Restart database
docker-compose restart db
```

### **Issue: RabbitMQ Connection Failed**
```bash
# Check RabbitMQ is running
docker ps | grep rabbitmq

# Check connection
curl http://localhost:15672/api/overview

# Restart RabbitMQ
docker-compose restart rabbitmq
```

### **Issue: Email/SMS Not Working**
**Solution:** This is expected in testing without real credentials. Configure real SMTP/SMS settings in `.env` to test actual sending.

### **Issue: Import Errors**
```bash
# Check Python path
export PYTHONPATH=$PWD:$PYTHONPATH

# Install missing dependencies
pip install -r requirements.txt
```

## 📊 Success Criteria

### **✅ All Tests Pass**
- Database connection: ✅
- RabbitMQ connection: ✅  
- Notification processing: ✅
- Template rendering: ✅
- Logging: ✅

### **📈 Expected Metrics**
- Processing time: <100ms per notification
- Memory usage: <100MB
- No errors in logs
- 100% test success rate

## 🚀 Next Steps After Testing

1. **Fix any failing tests**
2. **Configure real SMTP/SMS credentials**
3. **Test with actual email/SMS providers**
4. **Run integration tests with other microservices**
5. **Proceed to Sprint 2 implementation**

---

**📞 For issues during testing, check:**
- Docker logs: `docker-compose logs -f`
- Application logs: Structured JSON output
- Database: PostgreSQL connection and data
- RabbitMQ: Queue status and message flow
