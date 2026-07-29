# Notification Microservice --- Windsurf Workplan

## 🎯 Objective

Make the Notification Microservice: - Run as a **RabbitMQ consumer
(worker)** - Interoperate with other SEG microservices - Be demo-ready
(receive → understand → decide → send → store) - Reach \~65% functional
maturity, then progress to production-readiness

------------------------------------------------------------------------

## 📌 Current Status (Observed)

-   FastAPI API is running in Docker
-   RabbitMQ is running
-   PostgreSQL is running
-   **Notification Worker is NOT running in Docker**
-   No active consumption of RabbitMQ events

👉 Impact: - Service cannot receive events - No automatic notification
triggered - No persistence after event

------------------------------------------------------------------------

## 🛠️ Priority 1 --- Run Worker in Docker

### Problem

Docker currently starts the API with:

``` yaml
command: uvicorn app.main:app --host 0.0.0.0 --port 8000
```

This runs HTTP API instead of the RabbitMQ consumer.

### Required Action

Update `docker-compose.yml`:

``` yaml
command: python app/workers/notification_worker.py
```

Then rebuild:

``` bash
docker-compose down
docker-compose up --build
```

### Expected Logs

``` text
Connected to RabbitMQ
Subscribed to queue: seg.notification.email
Waiting for messages...
```

------------------------------------------------------------------------

## 🧩 Priority 2 --- Messaging Contract (Compatibility)

All upstream microservices must publish messages in this format:

``` json
{
  "event_type": "FACTURE_PAYEE",
  "source": "billing-service",
  "timestamp": "2026-02-26T10:30:00Z",
  "correlation_id": "abc-123",
  "payload": {
      "user_email": "client@mail.com",
      "user_phone": "+242000000",
      "facture_id": "FAC-001"
  }
}
```

Worker must validate this schema before processing.

------------------------------------------------------------------------

## 📨 Priority 3 --- RabbitMQ Topology

### Exchange

    seg.events

### Queues

    seg.notification.email
    seg.notification.sms
    seg.notification.dlq

### Routing Keys

    notification.email
    notification.sms

Bind queues to exchange using routing keys above.

------------------------------------------------------------------------

## ✅ Functional Validation Checklist (65% Target)

-   [ ] Worker starts automatically in Docker
-   [ ] Worker connects to RabbitMQ
-   [ ] Worker subscribes to notification queues
-   [ ] Receives test event
-   [ ] Detects `event_type`
-   [ ] Selects notification channel
-   [ ] Sends Email or SMS
-   [ ] Stores notification in PostgreSQL
-   [ ] Logs correlation_id and delivery status

------------------------------------------------------------------------

## 🧪 Demo Scenario

### 1. Publish Test Event

``` json
{
  "event_type": "PAIEMENT_REUSSI",
  "source": "billing-service",
  "correlation_id": "demo-001",
  "payload": {
    "user_email": "test@mail.com",
    "user_phone": "+242000000"
  }
}
```

### 2. Observe Worker Logs

``` text
Message received: PAIEMENT_REUSSI
Channel selected: EMAIL
Email sent successfully
Notification saved in database
```

### 3. Verify Database

``` sql
SELECT * FROM notifications ORDER BY created_at DESC;
```

------------------------------------------------------------------------

## 🔐 Next Steps (90% Target)

-   [ ] Health endpoints: `/health`, `/ready`, `/live`
-   [ ] Prometheus metrics on `/metrics`
-   [ ] DLQ monitoring
-   [ ] JWT / API Key security
-   [ ] CI/CD pipeline
-   [ ] Kubernetes deployment
-   [ ] Redis cache
-   [ ] Connection pooling

------------------------------------------------------------------------

## ⚙️ Environment Variables

    RABBITMQ_HOST=
    RABBITMQ_PORT=
    RABBITMQ_USER=
    RABBITMQ_PASSWORD=

    POSTGRES_HOST=
    POSTGRES_PORT=
    POSTGRES_DB=
    POSTGRES_USER=
    POSTGRES_PASSWORD=

    SMTP_HOST=
    SMTP_PORT=
    SMS_GATEWAY_URL=

------------------------------------------------------------------------

## 📈 Success Criteria

Service must: - Receive RabbitMQ events - Parse event_type - Decide
Email/SMS - Send notification - Persist delivery status

Once all above are validated in Docker runtime: 👉 Functional maturity =
\~65%
