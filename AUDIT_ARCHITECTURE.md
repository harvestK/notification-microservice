# DOSSIER TECHNIQUE — AUDIT D'ARCHITECTURE
## Microservice Notification GUOT
**Date :** 07 mars 2026
**Branche auditée :** `amazing-joliot` (worktree actif)
**Auditeur :** Agent d'analyse technique
**Destinataire :** Architecte logiciel senior

---

## TABLE DES MATIÈRES

1. [Structure du projet](#1-structure-complète-du-projet)
2. [Worker RabbitMQ](#2-worker-rabbitmq-final)
3. [Architecture interne](#3-architecture-interne-du-microservice)
4. [Idempotence](#4-idempotence)
5. [Base de données](#5-base-de-données)
6. [Configuration RabbitMQ](#6-configuration-rabbitmq)
7. [Événements](#7-format-des-événements)
8. [Docker — Dockerfile](#8-docker--dockerfile)
9. [Docker Compose](#9-docker-compose-final)
10. [Déploiement Portainer](#10-déploiement-portainer)
11. [Variables d'environnement](#11-variables-denvironnement)
12. [Mécanismes de résilience](#12-mécanismes-de-résilience)
13. [Limitations connues](#13-limitations-connues)

---

## 1. STRUCTURE COMPLÈTE DU PROJET

```
notification-microservice-main/
├── .env.example                          ← Variables d'environnement (racine Portainer)
├── .gitignore
├── ARCHITECTURE.md                       ← Documentation architecture générale
├── AUDIT_ARCHITECTURE.md                 ← Ce fichier
├── IMPLEMENTATION_PLAN.md
├── cahier_charges.txt
├── docker-compose.yml                    ← Stack Portainer (3 services)
│
├── notification-py/                      ← Microservice Python principal
│   ├── Dockerfile                        ← Multi-stage build, non-root
│   ├── .dockerignore
│   ├── .env.example                      ← Variables app (copie locale)
│   ├── .env.test
│   ├── requirements.txt
│   ├── test_worker.py
│   └── app/
│       ├── __init__.py
│       ├── main.py                       ← FastAPI : /health /metrics /
│       ├── worker.py                     ← Consommateur RabbitMQ (point d'entrée)
│       ├── database.py                   ← SQLAlchemy engine + session factory
│       ├── config/
│       │   ├── __init__.py
│       │   └── settings.py               ← Pydantic BaseSettings
│       ├── models/
│       │   ├── __init__.py
│       │   ├── notification.py           ← ORM : table notifications
│       │   └── message.py                ← ORM : table messages (templates)
│       ├── repositories/
│       │   ├── __init__.py
│       │   ├── notification_repository.py
│       │   └── message_repository.py
│       ├── services/
│       │   ├── __init__.py
│       │   ├── notification_service.py   ← Orchestrateur principal
│       │   ├── email_service.py          ← Envoi SMTP
│       │   ├── sms_service.py            ← Envoi SMS via gateway HTTP
│       │   └── integration_service.py    ← Mapping events inter-microservices SEG
│       ├── utils/
│       │   ├── __init__.py
│       │   └── logging_config.py         ← Loggers JSON structurés (CDC)
│       └── templates/
│           ├── emails/
│           │   ├── account_created.html
│           │   ├── assistance.html
│           │   ├── dossier_rejet.html
│           │   ├── password_reset.html
│           │   └── payment_success.html
│           └── sms/
│               ├── account_created.txt
│               ├── alert.txt
│               ├── assistance.txt
│               ├── password_reset.txt
│               └── payment_success.txt
│
├── postgres/
│   └── seed.sql                          ← Init DB + fixtures (3 templates de base)
│
└── rabbitmq/
    └── rabbitmq.conf                     ← Heartbeat, consumer timeout, logs JSON
```

> ⚠️ **Observation critique :** Les répertoires `consumers/`, `channels/`, `domain/` et
> `infrastructure/` sont **absents** de l'arborescence réelle. La restructuration
> clean-architecture a été conçue et documentée mais **n'est pas appliquée** dans ce worktree.

---

## 2. WORKER RABBITMQ FINAL

### Code source complet — `app/worker.py`

```python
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
        # ⚠️ BUG : aio_pika.pool_robust() n'existe pas → AttributeError au runtime
        self.connection_pool = aio_pika.pool_robust(
            self.settings.rabbit_url,
            max_connections=self.settings.rabbit_connection_pool_size,
            max_channels_per_connection=self.settings.rabbit_max_channels_per_connection
        )
        # ⚠️ BUG : get_db_session() non défini dans database.py → NameError
        db_session = get_db_session()
        notification_repo = NotificationRepository(db_session)
        message_repo = MessageRepository(db_session)
        self.notification_service = NotificationService()
        self.notification_service.set_repositories(notification_repo, message_repo)

    async def process_message(self, message: Dict[str, Any]) -> bool:
        """Process a single notification message using NotificationService"""
        try:
            event = message.get("event")
            payload = message.get("payload")
            if not event or not payload:
                logger.error(f"Invalid message format: {message}")
                return False
            success = await self.notification_service.process_notification(message)
            return success
        except Exception as e:
            logger.error(f"Error processing message {message}: {str(e)}")
            return False

    async def message_handler(self, message: aio_pika.IncomingMessage):
        """Handle incoming messages from RabbitMQ"""
        async with message.process():   # ⚠️ ACK AUTOMATIQUE — dangereux
            try:
                message_body = message.body.decode()
                message_data = json.loads(message_body)
                success = await self.process_message(message_data)
                if not success:
                    logger.error("Failed to process message")
                    # ⚠️ Pas de NACK, pas de republication DLQ — message ACKé quand même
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
                queue = await channel.declare_queue(
                    self.queue_name,
                    durable=True,
                    arguments={
                        "x-dead-letter-exchange": "",
                        "x-dead-letter-routing-key": f"{self.queue_name}_dlq"
                        # ⚠️ L'exchange DLX et la queue DLQ ne sont pas créés
                    }
                )
                await queue.consume(self.message_handler)
                try:
                    await asyncio.Future()  # Run forever
                except asyncio.CancelledError:
                    await queue.cancel()

    async def stop(self):
        """Stop the worker and cleanup resources"""
        if self.connection_pool:
            await self.connection_pool.close()
        logger.info("Worker stopped")

async def main():
    """Main entry point for the worker"""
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
```

### Analyse fonctionnelle du consumer

| Mécanisme | État réel dans le code |
|-----------|------------------------|
| **ACK/NACK** | `async with message.process()` = **ACK automatique** à la sortie du bloc, même en cas d'erreur catchée à l'intérieur |
| **Retry** | **Non implémenté.** Commentaire présent : `"we might send to dead letter queue"` — aucun code de retry |
| **Dead Letter Queue** | Queue déclarée avec `x-dead-letter-routing-key: notifications_dlq` mais l'exchange DLX et la queue DLQ **ne sont pas créés** |
| **Prefetch QoS** | **Non configuré.** Aucun `channel.set_qos()` dans le code |
| **Consumers concurrents** | **Non implémenté.** Un seul `queue.consume()`, pas de parallélisme |
| **Pool de connexions** | `aio_pika.pool_robust()` → **AttributeError** (méthode inexistante dans la lib) |
| **Idempotence** | **Absente.** Aucune vérification de `event_id` avant traitement |

---

## 3. ARCHITECTURE INTERNE DU MICROSERVICE

### Flux de traitement réel

```
RabbitMQ Queue: "notifications"
        │
        │  aio_pika.queue.consume()
        ▼
NotificationWorker.message_handler()           [worker.py]
        │  json.loads() → dict
        ▼
NotificationWorker.process_message()           [worker.py]
        │
        ▼
NotificationService.process_notification()     [services/notification_service.py]
        │
        ├─► _create_notification_record()
        │       └─► NotificationRepository.create()    [repositories/]
        │               └─► INSERT INTO notifications
        │
        ├─► _determine_channel_and_priority()
        │       └─► dict statique (21 event types → canal + priorité)
        │
        └─► _send_notification()
                ├─► EmailService.send_notification_email()   [services/email_service.py]
                │       └─► _send_smtp() → smtplib.SMTP()   ⚠️ bloquant
                └─► SMSService.send_notification_sms()      [services/sms_service.py]
                        └─► _send_via_gateway() → httpx.AsyncClient()
```

### `notification_service.py` — Détermination canal + priorité

```python
event_mappings = {
    # F26.1 — Notifications automatiques et ciblées
    'ACCOUNT_CREATED':           (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
    'PAYMENT_SUCCESS':           (NotificationChannel.BOTH,  NotificationPriority.HIGH),
    'PASSWORD_RESET':            (NotificationChannel.BOTH,  NotificationPriority.HIGH),
    'DOSSIER_APPROUVE':          (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
    # F26.2 — Notifications à la demande
    'MANUAL_NOTIFICATION':       (NotificationChannel.EMAIL, NotificationPriority.LOW),
    # F30.1 / F30.2 — Assistance
    'ASSISTANCE_REQUEST':        (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
    'ASSISTANCE_RESPONSE':       (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
    # F31 — Communications interactives
    'INTERACTIVE_MESSAGE':       (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
    # Événements critiques
    'DOSSIER_REJETE':            (NotificationChannel.BOTH,  NotificationPriority.CRITICAL),
    'SYSTEM_ALERT':              (NotificationChannel.BOTH,  NotificationPriority.CRITICAL),
    'SECURITY_INCIDENT':         (NotificationChannel.BOTH,  NotificationPriority.CRITICAL),
    'PAYMENT_FAILED':            (NotificationChannel.EMAIL, NotificationPriority.HIGH),
    'ACCOUNT_SUSPENDED':         (NotificationChannel.EMAIL, NotificationPriority.HIGH),
    # Transport
    'TRANSPORT_CREATED':         (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
    'TRANSPORT_UPDATED':         (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
    'TRANSPORT_VALIDATED':       (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
    # Assurance
    'ASSURANCE_CREATED':         (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
    'ASSURANCE_APPROVED':        (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
    'ASSURANCE_EXPIRED':         (NotificationChannel.EMAIL, NotificationPriority.HIGH),
    # Facturation
    'INVOICE_CREATED':           (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
    'REFUND_PROCESSED':          (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
    # Signataires
    'SIGNATORY_ACTION_REQUIRED': (NotificationChannel.BOTH,  NotificationPriority.HIGH),
    'ACCOUNT_REACTIVATED':       (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
}
return event_mappings.get(event, (NotificationChannel.EMAIL, NotificationPriority.MEDIUM))
```

### Bug critique — `await` sur méthodes synchrones

```python
# notification_service.py — BUGUÉ
# NotificationRepository.create() est une méthode SYNCHRONE (SQLAlchemy standard)
notification = await self.notification_repo.create(
    user_id=user_id,
    email=email or "",
    event_type=event,
    message_code=message_code,
    message_content=message_content
)
# → TypeError: object NoneType can't be used in 'await' expression

await self.notification_repo.update_status(
    notification.id,
    NotificationStatus.SENT
)
# → Idem : TypeError au runtime
```

### Structure des couches (état actuel vs. cible)

```
État ACTUEL                         État CIBLE (conçu, non implémenté)
─────────────────────────────────   ─────────────────────────────────────────
app/                                app/
├── services/                       ├── consumers/
│   ├── notification_service.py     │   └── notification_consumer.py
│   ├── email_service.py            ├── services/
│   ├── sms_service.py              │   └── notification_service.py
│   └── integration_service.py      ├── channels/
├── repositories/                   │   ├── email_channel.py
│   ├── notification_repository.py  │   └── sms_channel.py
│   └── message_repository.py       ├── domain/
├── models/                         │   ├── events.py
│   ├── notification.py             │   └── notification.py
│   └── message.py                  ├── infrastructure/
└── utils/                          │   ├── rabbitmq.py
    └── logging_config.py           │   └── database.py
                                    ├── repositories/
                                    ├── models/
                                    └── api/
                                        └── health.py
```

---

## 4. IDEMPOTENCE

### État réel

> ⚠️ **L'idempotence n'est PAS implémentée dans le code source actuel.**

La conception a été réalisée et validée lors des sessions de développement, mais **aucun des fichiers suivants n'existe** dans le worktree :

| Fichier prévu | Statut |
|---------------|--------|
| `app/models/processed_event.py` | ❌ Absent |
| `app/repositories/event_repository.py` | ❌ Absent |
| `migrations/001_create_events_table.sql` | ❌ Absent |

Le `worker.py` actuel ne contient **aucune vérification d'idempotence**. Un message redelivered par RabbitMQ produira une **notification dupliquée** sans aucune détection.

### Conception prévue (non implémentée)

**Modèle SQLAlchemy :**

```python
# CONÇU — NON IMPLÉMENTÉ — app/models/processed_event.py
class ProcessedEvent(Base):
    __tablename__ = "events"

    id           = Column(Integer, primary_key=True)
    event_id     = Column(String(255), nullable=False)
    event_type   = Column(String(100), nullable=False)
    payload_hash = Column(String(64),  nullable=False)   # SHA-256 du payload
    processed_at = Column(DateTime(timezone=True), server_default=func.now())

    __table_args__ = (
        UniqueConstraint("event_id", name="uq_events_event_id"),
    )
```

**Logique de déduplication prévue :**

```python
# CONÇU — NON IMPLÉMENTÉ — app/repositories/event_repository.py
class EventRepository:
    def check_event_processed(self, event_id: str) -> bool:
        return self.db.query(ProcessedEvent)\
            .filter(ProcessedEvent.event_id == event_id)\
            .first() is not None

    def mark_event_processed(self, event_id, event_type, payload_hash) -> bool:
        try:
            record = ProcessedEvent(
                event_id=event_id,
                event_type=event_type,
                payload_hash=payload_hash
            )
            self.db.add(record)
            self.db.commit()
            return True
        except IntegrityError:
            # Contrainte UNIQUE violée → message déjà traité par un autre consumer
            self.db.rollback()
            return False

    @staticmethod
    def compute_payload_hash(payload: dict) -> str:
        import hashlib, json
        return hashlib.sha256(
            json.dumps(payload, sort_keys=True).encode()
        ).hexdigest()
```

**Migration SQL prévue :**

```sql
-- CONÇU — NON IMPLÉMENTÉ — migrations/001_create_events_table.sql
CREATE TABLE IF NOT EXISTS events (
    id           SERIAL PRIMARY KEY,
    event_id     VARCHAR(255) NOT NULL,
    event_type   VARCHAR(100) NOT NULL,
    payload_hash CHAR(64)     NOT NULL,
    processed_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE UNIQUE INDEX uq_events_event_id ON events (event_id);
CREATE INDEX        idx_events_type     ON events (event_type);
CREATE INDEX        idx_events_date     ON events (processed_at);
```

---

## 5. BASE DE DONNÉES

### Schéma SQL complet — `postgres/seed.sql`

```sql
-- ── Table des templates de messages ──────────────────────────────────────────
CREATE TABLE IF NOT EXISTS messages (
    id           SERIAL PRIMARY KEY,
    code         VARCHAR(100) UNIQUE NOT NULL,
    message_text TEXT NOT NULL,
    created_at   TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at   TIMESTAMP WITH TIME ZONE
);

-- ── Table d'historique des notifications ─────────────────────────────────────
CREATE TABLE IF NOT EXISTS notifications (
    id              SERIAL PRIMARY KEY,
    user_id         INTEGER      NOT NULL,
    email           VARCHAR(255) NOT NULL,
    event_type      VARCHAR(100) NOT NULL,
    message_code    VARCHAR(100) NOT NULL,
    status          VARCHAR(20)  DEFAULT 'pending',   -- pending|sent|failed|retrying
    message_content TEXT,
    error_message   TEXT,
    retry_count     INTEGER DEFAULT 0,
    created_at      TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    sent_at         TIMESTAMP WITH TIME ZONE
);

-- ── Index de performance ─────────────────────────────────────────────────────
CREATE INDEX IF NOT EXISTS idx_messages_code             ON messages(code);
CREATE INDEX IF NOT EXISTS idx_notifications_user_id     ON notifications(user_id);
CREATE INDEX IF NOT EXISTS idx_notifications_event_type  ON notifications(event_type);
CREATE INDEX IF NOT EXISTS idx_notifications_status      ON notifications(status);
CREATE INDEX IF NOT EXISTS idx_notifications_created_at  ON notifications(created_at);

-- ── Données initiales (fixtures) ─────────────────────────────────────────────
INSERT INTO messages (code, message_text) VALUES
    ('ACCOUNT_CREATED', 'Bienvenue, votre compte est créé.'),
    ('PAYMENT_SUCCESS',  'Votre paiement a été confirmé.'),
    ('PASSWORD_RESET',   'Votre mot de passe a été réinitialisé.')
ON CONFLICT (code) DO NOTHING;
```

### Modèles ORM SQLAlchemy

```python
# models/notification.py
class NotificationStatus(enum.Enum):
    PENDING  = "pending"
    SENT     = "sent"
    FAILED   = "failed"
    RETRYING = "retrying"

class Notification(Base):
    __tablename__ = "notifications"
    id              = Column(Integer, primary_key=True, index=True)
    user_id         = Column(Integer,      nullable=False, index=True)
    email           = Column(String(255),  nullable=False)
    event_type      = Column(String(100),  nullable=False, index=True)
    message_code    = Column(String(100),  nullable=False)
    status          = Column(Enum(NotificationStatus), default=NotificationStatus.PENDING, index=True)
    message_content = Column(Text)
    error_message   = Column(Text)
    retry_count     = Column(Integer, default=0)
    created_at      = Column(DateTime(timezone=True), server_default=func.now())
    sent_at         = Column(DateTime(timezone=True))

# models/message.py
class Message(Base):
    __tablename__ = "messages"
    id           = Column(Integer, primary_key=True, index=True)
    code         = Column(String(100), unique=True, nullable=False, index=True)
    message_text = Column(Text, nullable=False)
    created_at   = Column(DateTime(timezone=True), server_default=func.now())
    updated_at   = Column(DateTime(timezone=True), onupdate=func.now())
```

### Anomalies du schéma

| Point | Description |
|-------|-------------|
| **Migrations** | Absentes. `seed.sql` monte les tables uniquement au premier démarrage via `docker-entrypoint-initdb.d`. Aucun outil de migration (Alembic). |
| **`init_db()`** | Présente dans `database.py` (`Base.metadata.create_all()`) mais **jamais appelée** au démarrage de l'application. |
| **Table `events`** | Absente du schéma réel (idempotence non implémentée). |
| **FK manquante** | `notifications.message_code` référence `messages.code` sans contrainte FOREIGN KEY déclarée. |
| **Désynchronisation de type** | SQL : `status VARCHAR(20)` — ORM : `Enum(NotificationStatus)`. Risque de valeurs hors-enum en base. |
| **`check_db_connection()`** | `db.execute("SELECT 1")` sans `text()` → **`ArgumentError` en SQLAlchemy 2.x**. |

---

## 6. CONFIGURATION RABBITMQ

### `rabbitmq/rabbitmq.conf`

```ini
# Réseau
listeners.tcp.default = 5672
heartbeat             = 60               # secondes entre frames heartbeat

# Consumer timeout
consumer_timeout      = 1800000          # 30 min — évite les fermetures canal sur workers lents

# Gestion mémoire
vm_memory_high_watermark.relative = 0.75 # pause publishers si RAM > 75%
disk_free_limit.absolute          = 2GB  # pause publishers si disque < 2 GB

# Logs structurés (compatibles Docker json-file)
log.console           = true
log.console.level     = info
log.console.formatter = json

# Management UI
management.tcp.port   = 15672
```

### Topologie déclarée vs. topologie réelle

```python
# worker.py — start_consuming()
queue = await channel.declare_queue(
    self.queue_name,       # "notifications"
    durable=True,
    arguments={
        "x-dead-letter-exchange":    "",
        "x-dead-letter-routing-key": "notifications_dlq"
    }
)
```

| Élément | Prévu | Réel |
|---------|-------|------|
| Exchange principal | `notifications` (DIRECT) | **Non déclaré** — routing direct par queue name |
| Queue principale | `notifications` (durable) | ✅ Déclarée |
| DLX Exchange | `notifications_dlx` | **Non créé** |
| Queue DLQ | `notifications_dlq` | **Non déclarée** |
| Retry Queue + TTL | `notifications_retry` (loop-back) | **Non implémentée** |
| Prefetch QoS | `channel.set_qos(prefetch_count=10)` | **Absent** |
| Mode ACK | Manuel | **Auto** (`message.process()`) |

### Flux de messages (état réel)

```
Producteur (microservice SEG externe)
    │
    │  AMQP  amqp://rabbitmq:5672/
    ▼
Queue: notifications  (durable)
    │
    │  queue.consume(message_handler)
    ▼
NotificationWorker.message_handler()
    │
    ├── JSON parsing OK
    │       ├── Traitement réussi  → ACK automatique ✅
    │       └── Traitement échoué  → ACK quand même ⚠️ (message perdu)
    │
    └── JSON parsing KO          → ACK quand même ⚠️ (message perdu)
```

---

## 7. FORMAT DES ÉVÉNEMENTS

### Format générique d'un message RabbitMQ

```json
{
    "event":   "ACCOUNT_CREATED",
    "payload": {
        "user_id": 12345,
        "email":   "utilisateur@example.com",
        "phone":   "+242XXXXXXXXX"
    }
}
```

> **Champs absents du format actuel :** `event_id`, `event_version`, `source_service`,
> `timestamp`. Le format est minimal et **ne permet pas l'idempotence native**.

### Format pour événements inter-microservices SEG (`integration_service.py`)

```json
{
    "microservice": "DI_DE",
    "event":        "DI_APPROVED",
    "payload": {
        "importateur_id": 456,
        "email":          "importateur@example.com",
        "reference":      "DI-2026-00123",
        "type":           "DI"
    }
}
```

### Événements supportés — 23 types

| Événement | Canal | Priorité | Réf. CDC |
|-----------|-------|----------|----------|
| `ACCOUNT_CREATED` | EMAIL | MEDIUM | F26.1 |
| `PAYMENT_SUCCESS` | EMAIL + SMS | HIGH | F26.1 |
| `PASSWORD_RESET` | EMAIL + SMS | HIGH | F26.1 |
| `DOSSIER_APPROUVE` | EMAIL | MEDIUM | F26.1 |
| `DOSSIER_REJETE` | EMAIL + SMS | **CRITICAL** | F26.1 |
| `MANUAL_NOTIFICATION` | EMAIL | LOW | F26.2 |
| `ASSISTANCE_REQUEST` | EMAIL | MEDIUM | F30.1 |
| `ASSISTANCE_RESPONSE` | EMAIL | MEDIUM | F30.2 |
| `INTERACTIVE_MESSAGE` | EMAIL | MEDIUM | F31 |
| `SYSTEM_ALERT` | EMAIL + SMS | **CRITICAL** | — |
| `SECURITY_INCIDENT` | EMAIL + SMS | **CRITICAL** | — |
| `PAYMENT_FAILED` | EMAIL | HIGH | — |
| `ACCOUNT_SUSPENDED` | EMAIL | HIGH | — |
| `ACCOUNT_REACTIVATED` | EMAIL | MEDIUM | — |
| `TRANSPORT_CREATED` | EMAIL | MEDIUM | — |
| `TRANSPORT_UPDATED` | EMAIL | MEDIUM | — |
| `TRANSPORT_VALIDATED` | EMAIL | MEDIUM | — |
| `ASSURANCE_CREATED` | EMAIL | MEDIUM | — |
| `ASSURANCE_APPROVED` | EMAIL | MEDIUM | — |
| `ASSURANCE_EXPIRED` | EMAIL | HIGH | — |
| `INVOICE_CREATED` | EMAIL | MEDIUM | — |
| `REFUND_PROCESSED` | EMAIL | MEDIUM | — |
| `SIGNATORY_ACTION_REQUIRED` | EMAIL + SMS | HIGH | F26.1 |

### Mapping événements microservices SEG → notifications

```python
# integration_service.py — cdc_mapping (extrait)
MicroserviceEvent.DI_CREATED         → ("ACCOUNT_CREATED",  extract_user_from_di_de)
MicroserviceEvent.DI_APPROVED        → ("DOSSIER_APPROUVE", extract_user_from_di_de)
MicroserviceEvent.DI_REJECTED        → ("DOSSIER_REJETE",   extract_rejection_details)
MicroserviceEvent.TRANSPORT_VALIDATED→ ("TRANSPORT_VALIDATED", extract_user_from_transport)
MicroserviceEvent.AFI_EXPIRED        → ("ASSURANCE_EXPIRED",   extract_user_from_assurance)
MicroserviceEvent.PAYMENT_SUCCESS    → ("PAYMENT_SUCCESS",  extract_payment_details)
MicroserviceEvent.USER_CREATED       → ("ACCOUNT_CREATED",  extract_user_from_auth)
MicroserviceEvent.PASSWORD_RESET_REQUESTED → ("PASSWORD_RESET", extract_user_from_auth)
# ... 20 mappings au total
```

---

## 8. DOCKER — DOCKERFILE

### `notification-py/Dockerfile` complet

```dockerfile
# ═══════════════════════════════════════════════════════════════════════════
#  Stage 1 · Builder
#  Installe toutes les dépendances Python dans /install.
#  gcc et libpq-dev n'atteignent jamais l'image runtime.
# ═══════════════════════════════════════════════════════════════════════════
FROM python:3.11-slim AS builder

WORKDIR /build

RUN apt-get update && apt-get install -y --no-install-recommends \
        gcc \
        libpq-dev \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir --prefix=/install -r requirements.txt


# ═══════════════════════════════════════════════════════════════════════════
#  Stage 2 · Runtime
#  Image minimale : pas de compilateur, utilisateur non-root.
# ═══════════════════════════════════════════════════════════════════════════
FROM python:3.11-slim AS runtime

LABEL maintainer="GUOT Platform Team" \
      org.opencontainers.image.title="GUOT Notification Microservice" \
      org.opencontainers.image.description="Event-driven notification service – email & SMS" \
      org.opencontainers.image.version="2.0.0"

# Tuning Python pour les containers
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

# Packages runtime uniquement
#   libpq5   – psycopg2 au runtime
#   curl     – HEALTHCHECK
#   procps   – pgrep pour healthcheck du worker
RUN apt-get update && apt-get install -y --no-install-recommends \
        libpq5 \
        curl \
        procps \
    && rm -rf /var/lib/apt/lists/*

# Utilisateur non-root (uid/gid 1001)
RUN groupadd --gid 1001 appgroup \
    && useradd --uid 1001 --gid appgroup --no-create-home --shell /bin/false appuser

WORKDIR /app

# Copie des packages depuis le builder (sans les outils de build)
COPY --from=builder /install /usr/local

# Copie du code applicatif (propriété appuser dès le départ)
COPY --chown=appuser:appgroup app/ ./app/

USER appuser

EXPOSE 8000

# Healthcheck pour le service API (overridé en docker-compose pour le worker)
HEALTHCHECK --interval=30s --timeout=10s --start-period=20s --retries=3 \
    CMD curl -f http://localhost:8000/health || exit 1

# CMD par défaut : serveur API
# Override dans docker-compose : command: python -m app.worker
CMD ["uvicorn", "app.main:app", \
     "--host", "0.0.0.0", \
     "--port", "8000", \
     "--workers", "1", \
     "--log-level", "info"]
```

### Caractéristiques de l'image

| Propriété | Valeur |
|-----------|--------|
| Base image | `python:3.11-slim` (Debian Bookworm allégé) |
| Stages | 2 (builder + runtime) |
| Outils de build dans runtime | ❌ Absents (`gcc`, `libpq-dev` exclus) |
| Utilisateur | `appuser` uid=1001, gid=1001, shell `/bin/false` |
| Packages runtime | `libpq5`, `curl`, `procps` |
| Variables ENV | `PYTHONDONTWRITEBYTECODE=1`, `PYTHONUNBUFFERED=1`, `PIP_NO_CACHE_DIR=1` |
| HEALTHCHECK | `curl -f http://localhost:8000/health` (API) |
| CMD défaut | Uvicorn (API) — overridé pour le worker |
| Port exposé | `8000` |

---

## 9. DOCKER COMPOSE FINAL

```yaml
# ══════════════════════════════════════════════════════════════════════════════
#  GUOT Notification Microservice — Portainer Stack
#  Services : postgres | rabbitmq | notification-worker
#  Réseau   : backend_network
#  Volumes  : pgdata | rabbitmq-data
# ══════════════════════════════════════════════════════════════════════════════

services:

  # ── PostgreSQL 15 ────────────────────────────────────────────────────────────
  postgres:
    image: postgres:15-alpine
    container_name: notify-postgres
    restart: unless-stopped
    env_file: .env
    environment:
      POSTGRES_DB:       ${POSTGRES_DB:-notifydb}
      POSTGRES_USER:     ${POSTGRES_USER:-postgres}
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD:-postgres}
    volumes:
      - pgdata:/var/lib/postgresql/data
    networks:
      - backend_network
    logging:
      driver: json-file
      options:
        max-size: "10m"
        max-file: "3"
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U ${POSTGRES_USER:-postgres} -d ${POSTGRES_DB:-notifydb}"]
      interval: 10s
      timeout: 5s
      retries: 5
      start_period: 10s
    deploy:
      resources:
        limits:
          memory: 512m
          cpus: "0.50"
        reservations:
          memory: 128m

  # ── RabbitMQ 3.13 + Management UI ────────────────────────────────────────────
  rabbitmq:
    image: rabbitmq:3.13-management-alpine
    container_name: notify-rabbitmq
    restart: unless-stopped
    env_file: .env
    environment:
      RABBITMQ_DEFAULT_USER:  ${RABBIT_USER:-guest}
      RABBITMQ_DEFAULT_PASS:  ${RABBIT_PASSWORD:-guest}
      RABBITMQ_DEFAULT_VHOST: /
    volumes:
      - rabbitmq-data:/var/lib/rabbitmq
    ports:
      - "${RABBIT_MGMT_PORT:-15672}:15672"   # Management UI uniquement
    networks:
      - backend_network
    logging:
      driver: json-file
      options:
        max-size: "10m"
        max-file: "3"
    healthcheck:
      test: ["CMD", "rabbitmq-diagnostics", "ping"]
      interval: 15s
      timeout: 10s
      retries: 5
      start_period: 30s
    deploy:
      resources:
        limits:
          memory: 512m
          cpus: "0.50"
        reservations:
          memory: 256m

  # ── Notification Worker (consommateur RabbitMQ) ───────────────────────────────
  notification-worker:
    image: notification-worker:latest    # pré-builder : docker build -t notification-worker:latest ./notification-py
    container_name: notify-worker
    restart: unless-stopped
    command: python -m app.worker
    env_file: .env
    environment:
      DATABASE_URL: ${DATABASE_URL:-postgresql+psycopg2://postgres:postgres@postgres:5432/notifydb}
      RABBIT_URL:   ${RABBIT_URL:-amqp://guest:guest@rabbitmq:5672/}
    networks:
      - backend_network
    logging:
      driver: json-file
      options:
        max-size: "10m"
        max-file: "3"
    healthcheck:
      test: ["CMD-SHELL", "pgrep -f 'app.worker' > /dev/null || exit 1"]
      interval: 30s
      timeout: 10s
      retries: 3
      start_period: 20s
    depends_on:
      postgres:  { condition: service_healthy }
      rabbitmq:  { condition: service_healthy }
    deploy:
      resources:
        limits:
          memory: 256m
          cpus: "1.00"
        reservations:
          memory: 64m

# ── Volumes persistants ───────────────────────────────────────────────────────
volumes:
  pgdata:        { driver: local }
  rabbitmq-data: { driver: local }

# ── Réseau partagé ────────────────────────────────────────────────────────────
networks:
  backend_network:
    driver: bridge
```

### Points clés du compose

| Feature | Valeur |
|---------|--------|
| Réseau | `backend_network` (bridge) |
| Volume PostgreSQL | `pgdata` (persistant) |
| Volume RabbitMQ | `rabbitmq-data` (persistant) |
| Port AMQP (5672) | **Interne uniquement** — non exposé sur l'hôte |
| Port Management | `15672` exposé sur l'hôte |
| Restart policy | `unless-stopped` sur les 3 services |
| Logging | `json-file` avec rotation 10 MB × 3 fichiers |
| Healthcheck worker | `pgrep -f 'app.worker'` (via `procps` installé dans le Dockerfile) |
| Ordre de démarrage | Worker attend `service_healthy` de postgres ET rabbitmq |
| Resource limits | Définis via `deploy.resources.limits` |

---

## 10. DÉPLOIEMENT PORTAINER

### Option A — Web Editor (image pré-construite)

```bash
# 1. Sur le serveur Docker hôte
cd /opt/notification-microservice
cp .env.example .env
nano .env    # Remplir : POSTGRES_PASSWORD, RABBIT_PASSWORD, DATABASE_URL, RABBIT_URL

# 2. Build de l'image worker
docker build -t notification-worker:latest ./notification-py

# 3. Dans Portainer
#    Stacks → Add Stack → Web editor
#    Name          : guot-notification
#    Web editor    : coller le contenu de docker-compose.yml
#    Env variables : Load variables from .env file (ou saisir manuellement)
#    → Deploy the stack
```

### Option B — Repository (déploiement git automatisé)

```
Stacks → Add Stack → Repository
  Repository URL : https://github.com/org/notification-microservice
  Branch         : main
  Compose path   : docker-compose.yml
  ☑ Automatic updates (webhook ou polling)

Environment variables → Add (ou charger .env)
→ Deploy the stack
```

> En mode Repository, Portainer clone le dépôt sur le serveur Docker.
> La directive `build:` du compose devient opérationnelle.

### Paramètres de la stack Portainer

| Paramètre | Valeur |
|-----------|--------|
| Stack name | `guot-notification` |
| Réseau Docker | `backend_network` (bridge, créé par la stack) |
| Volume PostgreSQL | `guot-notification_pgdata` |
| Volume RabbitMQ | `guot-notification_rabbitmq-data` |
| Port exposé | `15672` (RabbitMQ Management UI) |

### Variables obligatoires dans Portainer

| Variable | Description |
|----------|-------------|
| `POSTGRES_PASSWORD` | Mot de passe PostgreSQL |
| `RABBIT_PASSWORD` | Mot de passe RabbitMQ |
| `DATABASE_URL` | URL complète avec host = `postgres` |
| `RABBIT_URL` | URL complète avec host = `rabbitmq` |
| `SMTP_PASSWORD` | Mot de passe SMTP (si email activé) |
| `SMS_GATEWAY_API_KEY` | Clé API SMS (si SMS activé) |

### Vérification post-déploiement

```bash
# Status des containers
docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"

# Logs du worker en temps réel
docker logs -f notify-worker

# Healthcheck status
docker inspect --format='{{.State.Health.Status}}' notify-worker
docker inspect --format='{{.State.Health.Status}}' notify-postgres
docker inspect --format='{{.State.Health.Status}}' notify-rabbitmq

# Management RabbitMQ
# http://<serveur>:15672  →  guest / RABBIT_PASSWORD
```

---

## 11. VARIABLES D'ENVIRONNEMENT

### `.env.example` complet

```env
# ── Application ───────────────────────────────────────────────────────────────
APP_NAME=Notification Microservice
APP_VERSION=2.0.0
DEBUG=false

# ── PostgreSQL ────────────────────────────────────────────────────────────────
# L'hôte dans DATABASE_URL doit correspondre au nom du service : "postgres"
POSTGRES_DB=notifydb
POSTGRES_USER=postgres
POSTGRES_PASSWORD=change-me-in-production
DATABASE_URL=postgresql+psycopg2://postgres:change-me-in-production@postgres:5432/notifydb
DATABASE_ECHO=false

# ── RabbitMQ ──────────────────────────────────────────────────────────────────
# L'hôte dans RABBIT_URL doit correspondre au nom du service : "rabbitmq"
RABBIT_USER=guest
RABBIT_PASSWORD=change-me-in-production
RABBIT_MGMT_PORT=15672
RABBIT_URL=amqp://guest:change-me-in-production@rabbitmq:5672/
RABBIT_QUEUE_NAME=notifications
RABBIT_CONNECTION_POOL_SIZE=10
RABBIT_MAX_CHANNELS_PER_CONNECTION=10

# ── Worker ────────────────────────────────────────────────────────────────────
WORKER_MAX_RETRIES=3
WORKER_RETRY_DELAY=5
WORKER_BATCH_SIZE=10
WORKER_CONCURRENT_CONSUMERS=3     # ⚠️ Absent de settings.py
WORKER_PREFETCH_COUNT=10          # ⚠️ Absent de settings.py

# ── Email SMTP ────────────────────────────────────────────────────────────────
SMTP_HOST=smtp.gmail.com
SMTP_PORT=587
SMTP_USERNAME=your-email@gmail.com
SMTP_PASSWORD=your-app-password
SMTP_USE_TLS=true
EMAIL_FROM=noreply@yourcompany.com

# ── SMS Gateway ───────────────────────────────────────────────────────────────
SMS_GATEWAY_URL=https://api.sms-provider.com/send
SMS_GATEWAY_API_KEY=your-sms-api-key

# ── Logging ───────────────────────────────────────────────────────────────────
LOG_LEVEL=INFO
LOG_FORMAT=%(asctime)s - %(name)s - %(levelname)s - %(message)s

# ── Health check ─────────────────────────────────────────────────────────────
HEALTH_CHECK_INTERVAL=30
```

### Tableau des variables

| Variable | Obligatoire | Valeur par défaut (code) | Remarque |
|----------|-------------|--------------------------|----------|
| `DATABASE_URL` | ✅ | `postgres:postgres@localhost:5432/notifydb` | Host = `postgres` en Docker |
| `RABBIT_URL` | ✅ | `amqp://guest:guest@rabbitmq:5672/` | Host = `rabbitmq` en Docker |
| `POSTGRES_PASSWORD` | ✅ (stack) | `postgres` | Secret à changer |
| `RABBIT_PASSWORD` | ✅ (stack) | `guest` | Secret à changer |
| `SMTP_HOST` | ⚠️ Semi | `None` | Email silencieux si absent |
| `SMTP_PASSWORD` | ⚠️ Semi | `None` | Email silencieux si absent |
| `SMS_GATEWAY_URL` | ⚠️ Semi | `None` | Mode mock si absent |
| `SMS_GATEWAY_API_KEY` | ⚠️ Semi | `None` | Mode mock si absent |
| `WORKER_CONCURRENT_CONSUMERS` | ❌ | N/A | Défini en `.env.example` mais **absent de `settings.py`** |
| `WORKER_PREFETCH_COUNT` | ❌ | N/A | Défini en `.env.example` mais **absent de `settings.py`** |
| `DEBUG` | ❌ | `false` | |
| `LOG_LEVEL` | ❌ | `INFO` | |

---

## 12. MÉCANISMES DE RÉSILIENCE

### État réel vs. état conçu

| Mécanisme | Conçu | Implémenté | Preuve code |
|-----------|:-----:|:----------:|-------------|
| Manual ACK/NACK | ✅ | ❌ | `async with message.process()` — auto-ACK |
| Retry exponential back-off | ✅ | ❌ | Aucun code de retry |
| Dead Letter Queue effective | ✅ | ❌ | Argument `x-dead-letter-routing-key` présent, topologie incomplète |
| Idempotence `event_id` | ✅ | ❌ | Aucune vérification dans `worker.py` |
| Pool connexions RabbitMQ | ✅ | ❌ | `aio_pika.pool_robust()` inexistant |
| Prefetch QoS | ✅ | ❌ | Aucun `channel.set_qos()` |
| Consumers concurrents | ✅ | ❌ | Un seul `queue.consume()` |
| `pool_pre_ping` PostgreSQL | — | ✅ | `create_engine(..., pool_pre_ping=True)` |
| `pool_recycle` PostgreSQL | — | ✅ | `pool_recycle=300` |
| `restart: unless-stopped` | — | ✅ | docker-compose.yml |
| `depends_on: service_healthy` | — | ✅ | docker-compose.yml |
| Logs JSON structurés | — | ✅ | `utils/logging_config.py` — `JSONFormatter` |

### Bug résilience SMS — `sms_service.py`

```python
async def _send_via_gateway(self, to_phone: str, message: str):
    async with httpx.AsyncClient() as client:
        response = await client.post(self.settings.sms_gateway_url, json=payload, timeout=30.0)

        if response.status_code == 200:
            result = response.json()
            if result.get('success', False):
                logger.info(f"SMS sent via gateway to {to_phone}")
            else:
                logger.error(f"SMS Gateway error: {result.get('error', 'Unknown error')}")
                # ⚠️ Pas de raise → send_sms() retourne True malgré l'échec
        else:
            logger.error(f"SMS Gateway HTTP error: {response.status_code}")
            # ⚠️ Pas de raise → send_sms() retourne True malgré l'erreur HTTP
```

### Bug résilience DB — `database.py`

```python
def check_db_connection():
    try:
        db = SessionLocal()
        db.execute("SELECT 1")   # ⚠️ SQLAlchemy 2.x exige text() → ArgumentError
        db.close()
        return True
    except Exception as e:
        logger.error(f"Database connection failed: {e}")
        return False
```

### Healthcheck RabbitMQ hardcodé — `main.py`

```python
@app.get("/health", response_model=HealthResponse)
async def health_check():
    db_status = "healthy" if check_db_connection() else "unhealthy"
    rabbitmq_status = "healthy"  # TODO: Add RabbitMQ health check ⚠️ HARDCODÉ
    return {
        "status": "healthy" if db_status == "healthy" and rabbitmq_status == "healthy" else "unhealthy",
        ...
    }
```

---

## 13. LIMITATIONS CONNUES

### 🔴 Bugs bloquants — Priorité P0

| # | Fichier | Ligne | Bug | Impact |
|---|---------|-------|-----|--------|
| 1 | `worker.py` | 28 | `aio_pika.pool_robust()` → `AttributeError` | **Worker ne démarre pas** |
| 2 | `worker.py` | 36 | `get_db_session()` non défini dans `database.py` | **Worker ne démarre pas** |
| 3 | `email_service.py` | 6 | `from email.mime.html import MIMEHTML` → `ImportError` | **Aucun email envoyé** |
| 4 | `email_service.py` | 110 | `smtplib.SMTP()` bloquant dans contexte async | Blocage event loop |
| 5 | `notification_service.py` | 93 | `await notification_repo.create()` sur méthode sync | `TypeError` au runtime |
| 6 | `notification_service.py` | 99 | `await notification_repo.update_status()` sur méthode sync | `TypeError` au runtime |
| 7 | `database.py` | 52 | `db.execute("SELECT 1")` sans `text()` | `ArgumentError` (SQLAlchemy 2.x) |
| 8 | `sms_service.py` | 106 | Gateway error non levée → retour `True` implicite | Faux positifs d'envoi |

### 🟡 Fonctionnalités conçues, non implémentées — Priorité P1

| Fonctionnalité | État | Impact |
|----------------|------|--------|
| **Idempotence** (table `events`, `check_event_processed`) | Conçue, absente | Doublons sur redelivery |
| **Architecture clean** (`consumers/`, `channels/`, `domain/`, `infrastructure/`) | Conçue, absente | Dette structurelle |
| **Manual ACK/NACK + retry exponentiel** | Conçu, absent | Perte de messages |
| **DLQ effective** | Argument déclaré, topologie incomplète | DLQ non fonctionnelle |
| **Phone lookup** (`_get_user_phone()` → `None`) | Placeholder | SMS jamais envoyé |
| **Healthcheck RabbitMQ** dans `/health` | `TODO` en commentaire | Monitoring incorrect |

### 🟠 Dette technique — Priorité P2

| Point | Description |
|-------|-------------|
| `pydantic.BaseSettings` | Déprécié en Pydantic v2 → migrer vers `pydantic-settings` |
| `requirements.txt` sans versions | `fastapi`, `aio-pika` sans pinning → builds non reproductibles |
| Alembic absent | Évolution du schéma uniquement via `seed.sql` — pas de migration versionnée |
| Double source de vérité templates | Templates en base (`messages`) ET fichiers HTML/TXT dans `templates/` |
| `_get_admin_contacts()` | Données mockées en dur (`admin1@guot.cg`) — non connecté à un service |
| `_get_signatory_details()` | Données mockées en dur — non connecté à un service |
| FK manquante | `notifications.message_code` → `messages.code` sans FOREIGN KEY |
| Désynchronisation type `status` | SQL : `VARCHAR(20)` — ORM : `Enum(NotificationStatus)` |
| `WORKER_CONCURRENT_CONSUMERS` | Dans `.env.example`, absent de `settings.py` — variable morte |
| `WORKER_PREFETCH_COUNT` | Dans `.env.example`, absent de `settings.py` — variable morte |
| Tests | `test_worker.py` présent mais couverture inconnue — aucun CI configuré |

---

## SYNTHÈSE POUR L'ARCHITECTE

### Évaluation globale

| Dimension | Note | Commentaire |
|-----------|------|-------------|
| **Infrastructure Docker** | 🟢 Bon | Multi-stage, non-root, healthchecks, Portainer-ready |
| **Schéma de données** | 🟡 Partiel | Tables créées, pas de migrations, FK manquantes |
| **Logique métier** | 🟡 Partiel | Mapping événements complet, mais bugs d'`await` bloquants |
| **Fiabilité RabbitMQ** | 🔴 Critique | ACK auto, pas de retry, pool inexistant, DLQ incomplète |
| **Idempotence** | 🔴 Critique | Absente — doublons garantis sur redelivery |
| **Architecture** | 🟡 Partiel | Clean arch conçue mais non appliquée — monolithe services |
| **Sécurité** | 🟡 Partiel | Non-root Docker ✅, secrets via .env ✅, pas de TLS inter-services |
| **Observabilité** | 🟡 Partiel | Loggers JSON CDC ✅, métriques basiques ✅, pas de tracing distribué |

### Ordre de priorité recommandé

```
P0 — Corriger les 8 bugs bloquants (worker ne démarre pas)
P1 — Implémenter manual ACK/NACK + retry
P1 — Compléter la topologie DLQ dans RabbitMQ
P1 — Implémenter l'idempotence (table events + check_event_processed)
P1 — Corriger le phone lookup (SMS non fonctionnel)
P2 — Appliquer la restructuration clean architecture
P2 — Ajouter Alembic pour les migrations
P2 — Pinner les versions dans requirements.txt
P2 — Migrer de pydantic.BaseSettings vers pydantic-settings
P3 — Connecter admin/signatory aux vrais services
P3 — Ajouter tracing distribué (OpenTelemetry)
P3 — Configurer pipeline CI/CD
```

---

*Ce dossier reflète l'état exact du code source analysé dans le worktree `amazing-joliot`
au 07 mars 2026. Toute divergence avec une version ultérieure du code doit être re-auditée.*
