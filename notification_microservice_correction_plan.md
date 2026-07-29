# CORRECTION PLAN --- Notification Microservice Architecture

Date: 07 March 2026 Purpose: Provide a structured correction plan for
the Notification Microservice after architecture audit.

------------------------------------------------------------------------

# 1. Executive Summary

The audit identified several **critical issues preventing the service
from running reliably in production**.\
While the Docker infrastructure and overall functional design are solid,
the **runtime reliability, RabbitMQ handling, and idempotency mechanisms
are incomplete or incorrect**.

This document defines the **required corrections and architectural
improvements** needed before production deployment.

------------------------------------------------------------------------

# 2. Priority Levels

  Priority   Meaning
  ---------- -----------------------------------------------------
  P0         Blocking issues preventing the service from running
  P1         Reliability issues that can cause message loss
  P2         Architectural improvements
  P3         Technical debt and improvements

------------------------------------------------------------------------

# 3. P0 --- Blocking Issues

## 3.1 Fix RabbitMQ Connection Pool

### Problem

Worker uses a non-existent function:

aio_pika.pool_robust()

### Solution

Use the official aio-pika connection pattern:

``` python
connection = await aio_pika.connect_robust(settings.rabbit_url)
channel = await connection.channel()
```

------------------------------------------------------------------------

## 3.2 Fix Database Session Factory

### Problem

worker.py calls:

get_db_session()

But this function is not implemented.

### Solution

Implement in database.py:

``` python
SessionLocal = sessionmaker(bind=engine)

def get_db_session():
    return SessionLocal()
```

------------------------------------------------------------------------

## 3.3 Fix Repository Async Misuse

### Problem

NotificationService calls:

await notification_repo.create()

But repository functions are synchronous.

### Solution

Remove await:

``` python
notification = self.notification_repo.create(...)
```

------------------------------------------------------------------------

## 3.4 Fix Email MIME Import

### Problem

Incorrect import:

from email.mime.html import MIMEHTML

### Solution

``` python
from email.mime.text import MIMEText
```

------------------------------------------------------------------------

# 4. P1 --- Reliability Fixes

## 4.1 Manual ACK/NACK Handling

Replace:

``` python
async with message.process():
```

With manual control:

``` python
try:
    await process_message()
    await message.ack()
except Exception:
    await message.nack(requeue=True)
```

------------------------------------------------------------------------

## 4.2 Implement Retry Strategy

Add retry logic:

• retry_count • exponential backoff • retry queue

Retry flow:

notifications → retry queue → worker → DLQ

------------------------------------------------------------------------

## 4.3 Complete Dead Letter Queue

Create the following topology:

Exchange: notifications

Queues:

notifications\
notifications_retry\
notifications_dlq

------------------------------------------------------------------------

## 4.4 Configure Prefetch

Add:

``` python
await channel.set_qos(prefetch_count=10)
```

------------------------------------------------------------------------

# 5. P1 --- Idempotency Implementation

## Create Events Table

``` sql
CREATE TABLE events (
    id SERIAL PRIMARY KEY,
    event_id VARCHAR(255) UNIQUE NOT NULL,
    event_type VARCHAR(100),
    payload_hash CHAR(64),
    processed_at TIMESTAMP DEFAULT NOW()
);
```

## Processing Logic

1.  Check if event_id already exists
2.  If yes → ignore message
3.  If no → process notification and insert event record

------------------------------------------------------------------------

# 6. P1 --- SMS Reliability Fix

Current implementation logs errors but still returns success.

### Fix

Raise exception when gateway returns error:

``` python
if not result.get("success"):
    raise RuntimeError("SMS gateway failure")
```

------------------------------------------------------------------------

# 7. P2 --- Asynchronous Email

Replace blocking SMTP:

smtplib

With async implementation:

aiosmtplib

Example:

``` python
await aiosmtplib.send(
    message,
    hostname=settings.smtp_host,
    port=settings.smtp_port,
    username=settings.smtp_username,
    password=settings.smtp_password
)
```

------------------------------------------------------------------------

# 8. P2 --- Event Schema Improvement

Current event format:

    {
      "event": "...",
      "payload": {...}
    }

New format:

    {
      "event_id": "uuid",
      "event_type": "PAYMENT_SUCCESS",
      "event_version": "1.0",
      "source_service": "billing",
      "timestamp": "...",
      "payload": {...}
    }

Benefits:

• idempotency • tracing • debugging

------------------------------------------------------------------------

# 9. P2 --- Database Improvements

## Add Foreign Key

notifications.message_code → messages.code

## Use Alembic for migrations

Benefits:

• versioned schema • rollback capability

------------------------------------------------------------------------

# 10. P3 --- Architecture Refactor

Apply clean architecture structure:

    app/

    consumers/
    services/
    channels/
    domain/
    infrastructure/
    repositories/
    models/
    api/

This separation improves:

• maintainability • testing • scalability

------------------------------------------------------------------------

# 11. P3 --- Configuration Improvements

Pin dependency versions in requirements.txt.

Example:

fastapi==0.110.0 aio-pika==9.4.0 sqlalchemy==2.0.25

------------------------------------------------------------------------

# 12. P3 --- Observability

Add:

• Prometheus metrics • OpenTelemetry tracing • RabbitMQ queue metrics

------------------------------------------------------------------------

# 13. Expected Result

After implementing these corrections, the service will achieve:

• reliable message consumption • idempotent event processing • retry and
DLQ safety • async-safe notification delivery • production-ready
deployment

------------------------------------------------------------------------

# End of Document
