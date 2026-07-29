# Architecture du Microservice de Notification

## Table des matières

1. [Vue d'ensemble](#1-vue-densemble)
2. [Stack technologique](#2-stack-technologique)
3. [Structure du projet](#3-structure-du-projet)
4. [Architecture en couches](#4-architecture-en-couches)
5. [Flux de traitement des messages](#5-flux-de-traitement-des-messages)
6. [Composants détaillés](#6-composants-détaillés)
   - [Worker RabbitMQ](#61-worker-rabbitmq--appworkerpy)
   - [NotificationService](#62-notificationservice--appservicesnotification_servicepy)
   - [EmailService](#63-emailservice--appservicesemail_servicepy)
   - [SMSService](#64-smsservice--appservicessms_servicepy)
   - [IntegrationService](#65-integrationservice--appservicesintegration_servicepy)
   - [Repositories](#66-repositories)
   - [Modèles de données](#67-modèles-de-données)
   - [Configuration](#68-configuration--appconfigsettingspy)
   - [Logging](#69-logging--apputilslogging_configpy)
   - [API REST](#610-api-rest--appmainpy)
7. [Schéma de la base de données](#7-schéma-de-la-base-de-données)
8. [Mapping des événements CDC](#8-mapping-des-événements-cdc)
9. [Intégrations avec les microservices SEG](#9-intégrations-avec-les-microservices-seg)
10. [Templates de notification](#10-templates-de-notification)
11. [Infrastructure Docker](#11-infrastructure-docker)
12. [Configuration et variables d'environnement](#12-configuration-et-variables-denvironnement)
13. [Démarrage et déploiement](#13-démarrage-et-déploiement)
14. [État d'avancement](#14-état-davancement)

---

## 1. Vue d'ensemble

Le **Microservice de Notification** est un composant du système **GUOT** (Guichet Unique des Opérations Transfrontalières), une plateforme gouvernementale de gestion douanière et des transports. Il est responsable de l'acheminement de toutes les notifications vers les utilisateurs du système via email et SMS.

### Rôle dans l'écosystème SEG

```
┌─────────────────────────────────────────────────────────────────┐
│                      Écosystème SEG GUOT                        │
│                                                                 │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────────┐   │
│  │  DI/DE   │  │Transport │  │Assurance │  │Facturation   │   │
│  │Microserv.│  │(TI/TE)   │  │  (AFI)   │  │              │   │
│  └────┬─────┘  └────┬─────┘  └────┬─────┘  └──────┬───────┘   │
│       │              │              │               │           │
│       └──────────────┴──────────────┴───────────────┘           │
│                              │                                  │
│                              ▼                                  │
│                      ┌──────────────┐                           │
│                      │  RabbitMQ    │                           │
│                      │  (Queue:     │                           │
│                      │notifications)│                           │
│                      └──────┬───────┘                           │
│                             │                                   │
│                             ▼                                   │
│                  ┌──────────────────────┐                       │
│                  │ Notification         │                       │
│                  │ Microservice         │──► Email (SMTP)       │
│                  │ (ce service)         │──► SMS (Passerelle)   │
│                  └──────────────────────┘                       │
│                             │                                   │
│                             ▼                                   │
│                      ┌──────────────┐                           │
│                      │  PostgreSQL  │                           │
│                      │(Historique)  │                           │
│                      └──────────────┘                           │
└─────────────────────────────────────────────────────────────────┘
```

### Caractéristiques principales

- **Architecture événementielle** : consommation asynchrone de messages RabbitMQ
- **Multi-canal** : notifications par email (SMTP) et SMS (passerelle HTTP)
- **Conformité CDC** : implémente les exigences F26.1, F26.2, F30.1, F30.2, F31
- **Traçabilité** : historique complet des notifications en base de données
- **Observabilité** : logging JSON structuré avec métriques de performance

---

## 2. Stack technologique

| Catégorie | Technologie | Version | Rôle |
|-----------|-------------|---------|------|
| Langage | Python | 3.11 | Langage principal |
| Framework web | FastAPI | latest | Health checks et métriques |
| Serveur ASGI | Uvicorn | latest | Serveur d'application |
| Message broker | RabbitMQ | 3.x | File de messages événementiels |
| Client AMQP | aio-pika | latest | Client async pour RabbitMQ |
| Base de données | PostgreSQL | 15 | Persistance et historique |
| ORM | SQLAlchemy | latest | Accès aux données |
| Driver PostgreSQL | psycopg2-binary | latest | Connecteur BDD |
| Validation | Pydantic | latest | Validation config et données |
| Templates | Jinja2 | latest | Rendu des templates email/SMS |
| Client HTTP | httpx | latest | Appels async vers passerelle SMS |
| Conteneurisation | Docker | latest | Packaging |
| Orchestration | Docker Compose | 3.8 | Stack de développement local |

---

## 3. Structure du projet

```
notification-microservice/
│
├── docker-compose.yml              # Orchestration des services (dev)
├── IMPLEMENTATION_PLAN.md          # Plan d'implémentation
├── cahier_charges.txt              # Cahier des charges (CDC)
│
├── postgres/
│   └── seed.sql                    # Données initiales en BDD
│
└── notification-py/                # Code source du microservice
    │
    ├── dockerfile                  # Image Docker
    ├── requirements.txt            # Dépendances Python
    ├── .env.example                # Template de configuration
    ├── .env.test                   # Config pour les tests
    ├── README_TEST.md              # Guide de tests
    ├── test_worker.py              # Tests d'intégration
    │
    └── app/                        # Code applicatif
        │
        ├── __init__.py
        ├── main.py                 # Application FastAPI (health/métriques)
        ├── worker.py               # Consommateur RabbitMQ (point d'entrée)
        ├── database.py             # Configuration SQLAlchemy
        │
        ├── config/
        │   └── settings.py         # Gestion centralisée de la configuration
        │
        ├── models/
        │   ├── notification.py     # Modèle ORM : historique notifications
        │   └── message.py          # Modèle ORM : templates de messages
        │
        ├── repositories/
        │   ├── notification_repository.py  # CRUD notifications
        │   └── message_repository.py       # CRUD templates
        │
        ├── services/
        │   ├── notification_service.py     # Logique métier principale (CDC)
        │   ├── email_service.py            # Envoi email via SMTP
        │   ├── sms_service.py              # Envoi SMS via passerelle HTTP
        │   └── integration_service.py      # Traduction événements SEG → CDC
        │
        ├── utils/
        │   └── logging_config.py           # Logging JSON structuré (CDC)
        │
        └── templates/
            ├── emails/                     # Templates HTML email
            │   ├── account_created.html
            │   ├── assistance.html
            │   ├── dossier_rejet.html
            │   ├── password_reset.html
            │   └── payment_success.html
            └── sms/                        # Templates texte SMS (160 car. max)
                ├── account_created.txt
                ├── alert.txt
                ├── assistance.txt
                ├── password_reset.txt
                └── payment_success.txt
```

---

## 4. Architecture en couches

Le microservice suit une architecture en couches strictement séparées :

```
┌─────────────────────────────────────────────────────────────┐
│                    COUCHE INFRASTRUCTURE                     │
│          RabbitMQ ◄──────────────────────► PostgreSQL       │
└───────────────────────────┬─────────────────────────────────┘
                            │
┌───────────────────────────▼─────────────────────────────────┐
│                     COUCHE WORKER                            │
│                   app/worker.py                              │
│        Consommation des messages, pool de connexions         │
└───────────────────────────┬─────────────────────────────────┘
                            │
┌───────────────────────────▼─────────────────────────────────┐
│                    COUCHE SERVICE                            │
│   NotificationService  │  EmailService  │  SMSService       │
│   IntegrationService (traduction événements SEG)            │
└─────────────┬─────────────────────────────┬─────────────────┘
              │                             │
┌─────────────▼──────────┐   ┌─────────────▼─────────────────┐
│   COUCHE REPOSITORY    │   │     COUCHE TEMPLATES           │
│  NotificationRepository│   │  Jinja2 (HTML emails + SMS)    │
│  MessageRepository     │   └───────────────────────────────┘
└─────────────┬──────────┘
              │
┌─────────────▼──────────────────────────────────────────────┐
│                    COUCHE MODÈLE (ORM)                      │
│             Notification  │  Message                        │
└─────────────────────────────────────────────────────────────┘
```

### Principes architecturaux

- **Séparation des responsabilités** : chaque couche a un rôle unique et précis
- **Injection de dépendances** : les repositories sont injectés dans les services
- **Async/await généralisé** : toutes les opérations I/O sont non-bloquantes
- **Singleton de configuration** : `get_settings()` retourne toujours la même instance
- **Pool de connexions** : RabbitMQ et SQLAlchemy utilisent des pools configurables

---

## 5. Flux de traitement des messages

### Flux principal (événement entrant)

```
Microservice SEG
      │
      │  Publie JSON sur RabbitMQ
      │  {"event": "PAYMENT_SUCCESS", "payload": {...}}
      ▼
┌─────────────────────────────────────────────────────┐
│  RabbitMQ - Queue: "notifications"                  │
│  (durable=True, dead-letter-queue configurée)       │
└─────────────────────┬───────────────────────────────┘
                      │
                      ▼
┌─────────────────────────────────────────────────────┐
│  NotificationWorker.message_handler()               │
│  1. Décode le corps JSON du message                 │
│  2. Appelle process_message()                       │
└─────────────────────┬───────────────────────────────┘
                      │
                      ▼
┌─────────────────────────────────────────────────────┐
│  NotificationWorker.process_message()               │
│  1. Valide la présence de "event" et "payload"      │
│  2. Délègue à NotificationService                   │
└─────────────────────┬───────────────────────────────┘
                      │
                      ▼
┌─────────────────────────────────────────────────────┐
│  NotificationService.process_notification()         │
│                                                     │
│  1. _create_notification_record()                   │
│     └─ INSERT en BDD (statut: PENDING)              │
│                                                     │
│  2. log_processing_start() [CDC]                    │
│                                                     │
│  3. _determine_channel_and_priority()               │
│     └─ Retourne (canal, priorité) selon event_type  │
│                                                     │
│  4. _send_notification(canal, priorité)             │
│     ├─ EMAIL → EmailService.send_notification_email()│
│     ├─ SMS   → SMSService.send_notification_sms()   │
│     └─ BOTH  → Email + SMS                         │
│                                                     │
│  5. UPDATE statut BDD (SENT ou FAILED)              │
│  6. log_processing_success/failure() [CDC]          │
│  7. log_processing_time() [performance]             │
└─────────────────────────────────────────────────────┘
                      │
          ┌───────────┴───────────┐
          ▼                       ▼
┌──────────────────┐   ┌───────────────────────┐
│  EmailService    │   │  SMSService            │
│  SMTP + Jinja2   │   │  HTTP Gateway + Jinja2 │
└──────────────────┘   └───────────────────────┘
          │                       │
          ▼                       ▼
    Serveur SMTP            Passerelle SMS
```

### Gestion des échecs

```
Message en échec
      │
      ├─ Erreur JSON → Rejet immédiat (log d'erreur)
      │
      ├─ Erreur de traitement → statut FAILED en BDD
      │                         (Dead Letter Queue préparée)
      │
      └─ Exception imprévue → Log d'erreur + message rejeté
```

---

## 6. Composants détaillés

### 6.1 Worker RabbitMQ — `app/worker.py`

Point d'entrée principal du microservice. Gère la connexion à RabbitMQ et l'initialisation de tous les services.

**Classe `NotificationWorker`**

| Méthode | Description |
|---------|-------------|
| `initialize()` | Crée le pool de connexions RabbitMQ et instancie les services |
| `start_consuming()` | Déclare la queue et démarre la boucle de consommation infinie |
| `message_handler()` | Callback RabbitMQ : décode le JSON et appelle `process_message()` |
| `process_message()` | Valide le format du message et délègue à `NotificationService` |
| `stop()` | Ferme proprement le pool de connexions |

**Configuration de la queue RabbitMQ :**
```python
queue = await channel.declare_queue(
    "notifications",
    durable=True,                                        # Survit aux redémarrages
    arguments={
        "x-dead-letter-exchange": "",
        "x-dead-letter-routing-key": "notifications_dlq" # Dead Letter Queue
    }
)
```

**Pool de connexions :**
- Taille maximale : `RABBIT_CONNECTION_POOL_SIZE` (défaut : 10)
- Canaux max par connexion : `RABBIT_MAX_CHANNELS_PER_CONNECTION` (défaut : 10)

---

### 6.2 NotificationService — `app/services/notification_service.py`

Cœur de la logique métier. Implémente toutes les exigences du CDC.

**Enumerations**

```python
class NotificationChannel(Enum):
    EMAIL = "email"   # Email uniquement
    SMS   = "sms"     # SMS uniquement
    BOTH  = "both"    # Email ET SMS simultanément

class NotificationPriority(Enum):
    LOW      = "low"
    MEDIUM   = "medium"
    HIGH     = "high"
    CRITICAL = "critical"
```

**Mapping événements → canal + priorité**

| Événement | Canal | Priorité | Exigence CDC |
|-----------|-------|----------|--------------|
| `ACCOUNT_CREATED` | EMAIL | MEDIUM | F26.1 |
| `PASSWORD_RESET` | BOTH | HIGH | F26.1 |
| `PAYMENT_SUCCESS` | BOTH | HIGH | F26.1 |
| `PAYMENT_FAILED` | EMAIL | HIGH | — |
| `DOSSIER_APPROUVE` | EMAIL | MEDIUM | F26.1 |
| `DOSSIER_REJETE` | BOTH | CRITICAL | F26.1 |
| `SYSTEM_ALERT` | BOTH | CRITICAL | — |
| `SECURITY_INCIDENT` | BOTH | CRITICAL | — |
| `TRANSPORT_CREATED` | EMAIL | MEDIUM | — |
| `TRANSPORT_VALIDATED` | EMAIL | MEDIUM | — |
| `ASSURANCE_CREATED` | EMAIL | MEDIUM | — |
| `ASSURANCE_EXPIRED` | EMAIL | HIGH | — |
| `ASSISTANCE_REQUEST` | EMAIL | MEDIUM | F30.1 |
| `ASSISTANCE_RESPONSE` | EMAIL | MEDIUM | F30.2 |
| `SIGNATORY_ACTION_REQUIRED` | BOTH | HIGH | F26.1 |
| `MANUAL_NOTIFICATION` | EMAIL | LOW | F26.2 |

**Pipeline de traitement `process_notification()`**

```
1. Extraction event + payload
2. Création enregistrement BDD (statut PENDING)
3. Log CDC : début de traitement
4. Détermination canal + priorité
5. Envoi via canal(ux) approprié(s)
6. Mise à jour statut BDD (SENT / FAILED)
7. Log CDC : succès ou échec
8. Log performance : temps de traitement
```

**Notification manuelle `send_manual_notification()` (F26.2)**

Permet l'envoi d'une notification ad hoc avec un message personnalisé, sans template prédéfini.

---

### 6.3 EmailService — `app/services/email_service.py`

Gère l'envoi d'emails via SMTP avec support des templates Jinja2.

**Fonctionnement**

```
event_type + template_vars
          │
          ▼
send_notification_email()
          │
          ├─ Recherche template HTML dans app/templates/emails/
          │  (via Jinja2 FileSystemLoader)
          │
          ├─ Rendu du template avec les variables du payload
          │
          ├─ Construction message MIME multipart
          │  (text/html + text/plain fallback)
          │
          └─ Envoi SMTP (TLS, auth optionnelle)
```

**Mapping événement → sujet email**

| Événement | Sujet |
|-----------|-------|
| `ACCOUNT_CREATED` | Bienvenue sur GUOT |
| `PASSWORD_RESET` | Réinitialisation de votre mot de passe |
| `PAYMENT_SUCCESS` | Confirmation de paiement |
| `DOSSIER_REJETE` | Votre dossier a été rejeté |
| `DOSSIER_APPROUVE` | Votre dossier a été approuvé |
| `ASSISTANCE_REQUEST` | Demande d'assistance reçue |
| `SIGNATORY_ACTION_REQUIRED` | Action requise - Signature |

---

### 6.4 SMSService — `app/services/sms_service.py`

Gère l'envoi de SMS via une passerelle HTTP tierce.

**Contraintes**
- Messages limités à **160 caractères** (troncature automatique)
- Rendu des templates depuis `app/templates/sms/`
- Fallback en mode mock si la passerelle n'est pas configurée

**Fonctionnement**

```
send_notification_sms(to_phone, event_type, template_vars)
          │
          ├─ Rendu template Jinja2 (fichier .txt)
          ├─ Troncature à 160 caractères
          │
          ├─ Si SMS_GATEWAY_URL configuré :
          │    POST HTTP → passerelle SMS
          │    Body: {"to": phone, "message": text, "api_key": ...}
          │
          └─ Sinon : mock_send_sms() (log seulement, dev)
```

---

### 6.5 IntegrationService — `app/services/integration_service.py`

Traduit les événements des autres microservices SEG en notifications CDC.

**Microservices SEG supportés**

| Microservice | Événements entrants | Notification CDC déclenchée |
|-------------|--------------------|-----------------------------|
| **DI** (Décl. Import) | `DI_CREATED`, `DI_APPROVED`, `DI_REJECTED` | `ACCOUNT_CREATED`, `DOSSIER_APPROUVE`, `DOSSIER_REJETE` |
| **DE** (Décl. Export) | `DE_CREATED`, `DE_APPROVED`, `DE_REJECTED` | `ACCOUNT_CREATED`, `DOSSIER_APPROUVE`, `DOSSIER_REJETE` |
| **TI/TE** (Transport) | `TI_CREATED`, `TE_CREATED`, `TRANSPORT_VALIDATED`, `TRANSPORT_REJECTED` | `TRANSPORT_CREATED`, `TRANSPORT_VALIDATED`, `DOSSIER_REJETE` |
| **AFI** (Assurance) | `AFI_CREATED`, `AFI_APPROVED`, `AFI_REJECTED`, `AFI_EXPIRED` | `ASSURANCE_CREATED`, `ASSURANCE_APPROVED`, `DOSSIER_REJETE`, `ASSURANCE_EXPIRED` |
| **Facturation** | `INVOICE_CREATED`, `PAYMENT_SUCCESS`, `PAYMENT_FAILED`, `REFUND_PROCESSED` | `INVOICE_CREATED`, `PAYMENT_SUCCESS`, `PAYMENT_FAILED`, `REFUND_PROCESSED` |
| **Authentification** | `USER_CREATED`, `USER_SUSPENDED`, `USER_REACTIVATED`, `PASSWORD_RESET_REQUESTED` | `ACCOUNT_CREATED`, `ACCOUNT_SUSPENDED`, `ACCOUNT_REACTIVATED`, `PASSWORD_RESET` |

**Fonctions d'extraction (payload normalization)**

Chaque microservice a ses propres noms de champs. L'IntegrationService normalise ces données :

```python
# DI/DE → user_id peut être importateur_id ou exportateur_id
_extract_user_from_di_de()

# Transport → user_id peut être transporteur_id ou importateur_id
_extract_user_from_transport()

# Assurance → user_id peut être assure_id ou importateur_id
_extract_user_from_assurance()

# Facturation → user_id = client_id
_extract_user_from_facturation()

# Paiement → user_id = payer_id + montant + référence
_extract_payment_details()

# Rejet → motif_rejet + date rejet normalisés
_extract_rejection_details()
```

**Notifications spéciales**

- `send_signatory_notification()` : alerte un signataire qu'une action est requise sur un dossier (F26.1)
- `send_admin_alert()` : envoie une alerte à tous les administrateurs GUOT (SYSTEM_ALERT, SECURITY_INCIDENT)

---

### 6.6 Repositories

#### `NotificationRepository`

Couche d'accès aux données pour l'historique des notifications.

| Méthode | Description |
|---------|-------------|
| `create(user_id, email, event_type, ...)` | Crée un enregistrement (statut PENDING) |
| `get_by_id(id)` | Récupère une notification par ID |
| `get_by_user(user_id)` | Liste les notifications d'un utilisateur |
| `get_pending_notifications()` | Notifications en attente de traitement |
| `get_failed_notifications()` | Notifications en échec (pour reprise) |
| `update_status(id, status, error_msg)` | Met à jour le statut + horodatage |
| `increment_retry(id)` | Incrémente le compteur de tentatives |

#### `MessageRepository`

Couche d'accès aux données pour les templates de messages.

| Méthode | Description |
|---------|-------------|
| `get_by_code(code)` | Récupère un template par son code unique |
| `get_by_id(id)` | Récupère par ID |
| `get_all()` | Liste tous les templates |
| `create(code, message_text)` | Crée un nouveau template |
| `update(id, message_text)` | Modifie un template existant |
| `delete(id)` | Supprime un template |

---

### 6.7 Modèles de données

#### Table `notifications`

```
notifications
├── id              INTEGER     PK, auto-increment
├── user_id         INTEGER     NOT NULL, indexed
├── email           VARCHAR(255) NOT NULL
├── event_type      VARCHAR(100) NOT NULL, indexed
├── message_code    VARCHAR(100) NOT NULL
├── status          ENUM        indexed
│                               ('pending', 'sent', 'failed', 'retrying')
├── message_content TEXT        Contenu de la notification
├── error_message   TEXT        Message d'erreur si échec
├── retry_count     INTEGER     Défaut: 0
├── created_at      TIMESTAMPTZ Défaut: now()
└── sent_at         TIMESTAMPTZ Horodatage d'envoi effectif
```

#### Table `messages`

```
messages
├── id           INTEGER      PK, auto-increment
├── code         VARCHAR      UNIQUE, code du template (ex: "ACCOUNT_CREATED")
├── message_text TEXT         Contenu du template
├── created_at   TIMESTAMPTZ  Défaut: now()
└── updated_at   TIMESTAMPTZ  Mis à jour automatiquement
```

---

### 6.8 Configuration — `app/config/settings.py`

Gestion centralisée via **Pydantic BaseSettings** (singleton).

```python
get_settings()  # Retourne toujours la même instance (pattern singleton)
```

**Sections de configuration**

| Groupe | Variables | Défaut |
|--------|-----------|--------|
| **Application** | `APP_NAME`, `APP_VERSION`, `DEBUG` | `Notification Microservice`, `2.0.0`, `false` |
| **Base de données** | `DATABASE_URL`, `DATABASE_ECHO` | `postgresql+psycopg2://...`, `false` |
| **RabbitMQ** | `RABBIT_URL`, `RABBIT_QUEUE_NAME`, `RABBIT_CONNECTION_POOL_SIZE`, `RABBIT_MAX_CHANNELS_PER_CONNECTION` | `amqp://...`, `notifications`, `10`, `10` |
| **Email SMTP** | `SMTP_HOST`, `SMTP_PORT`, `SMTP_USERNAME`, `SMTP_PASSWORD`, `SMTP_USE_TLS`, `EMAIL_FROM` | `None`, `587`, `None`, `None`, `true`, `None` |
| **SMS** | `SMS_GATEWAY_URL`, `SMS_GATEWAY_API_KEY` | `None`, `None` |
| **Logging** | `LOG_LEVEL`, `LOG_FORMAT` | `INFO`, format standard |
| **Worker** | `WORKER_MAX_RETRIES`, `WORKER_RETRY_DELAY`, `WORKER_BATCH_SIZE` | `3`, `5s`, `10` |
| **Health** | `HEALTH_CHECK_INTERVAL` | `30s` |

**Validations Pydantic**
- URL PostgreSQL : doit commencer par `postgresql://` ou `postgresql+psycopg2://`
- URL RabbitMQ : doit commencer par `amqp://` ou `amqps://`
- Log level : doit être parmi `DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL`
- SMTP : si un champ est renseigné, tous les champs SMTP doivent l'être
- SMS : si un champ est renseigné, les deux champs SMS doivent l'être

---

### 6.9 Logging — `app/utils/logging_config.py`

Infrastructure de logging structuré conforme au CDC avec 4 loggers spécialisés.

#### `JSONFormatter`

Formate chaque entrée de log en JSON structuré :

```json
{
  "timestamp": "2026-03-05T10:23:45.123456",
  "level": "INFO",
  "logger": "cdc.notification",
  "message": "Notification sent successfully: PAYMENT_SUCCESS",
  "module": "notification_service",
  "function": "process_notification",
  "line": 97,
  "notification_id": 42,
  "event_type": "PAYMENT_SUCCESS",
  "user_id": 123,
  "channel": "both"
}
```

#### Loggers CDC spécialisés

| Logger | Namespace | Rôle |
|--------|-----------|------|
| `NotificationLogger` | `cdc.notification` | Suivi du cycle de vie des notifications |
| `DeliveryLogger` | `cdc.email` / `cdc.sms` | Suivi des envois email et SMS |
| `PerformanceLogger` | `cdc.performance` | Métriques de temps de traitement |
| Erreurs | `cdc.errors` | Erreurs uniquement (niveau ERROR) |

**Méthodes de `NotificationLogger`**

```python
log_processing_start(event, user_id, notification_id)   # Début du traitement
log_processing_success(event, user_id, notification_id, channel)  # Succès
log_processing_failure(event, user_id, notification_id, error)    # Échec
log_retry_attempt(notification_id, retry_count, error)            # Tentative de reprise
```

**Métriques de `PerformanceLogger`**

```python
log_processing_time(event, processing_time_s, notification_id)   # Temps par notification
log_delivery_rate(total_sent, total_failed, time_period)          # Taux de livraison
```

---

### 6.10 API REST — `app/main.py`

Interface HTTP minimale pour la supervision du service.

| Endpoint | Méthode | Description |
|----------|---------|-------------|
| `/` | GET | Informations de base (nom, version) |
| `/health` | GET | État de santé (BDD + RabbitMQ) |
| `/metrics` | GET | Métriques basiques (mode, statut) |

**Réponse `/health`**

```json
{
  "status": "healthy",
  "service": "Notification Microservice",
  "version": "2.0.0",
  "database": "healthy",
  "rabbitmq": "healthy"
}
```

> **Note :** Le health check RabbitMQ est actuellement un stub (`TODO`). Seul le check PostgreSQL est implémenté.

---

## 7. Schéma de la base de données

```
┌──────────────────────────────────────┐
│             notifications            │
├──────────────┬───────────────────────┤
│ id           │ INTEGER (PK)          │
│ user_id      │ INTEGER (NOT NULL)    │◄── Référence utilisateur SEG
│ email        │ VARCHAR(255)          │
│ event_type   │ VARCHAR(100)          │◄── 'PAYMENT_SUCCESS', etc.
│ message_code │ VARCHAR(100)          │◄── Lien vers messages.code
│ status       │ ENUM                  │◄── pending/sent/failed/retrying
│ message_content │ TEXT              │
│ error_message │ TEXT                │
│ retry_count  │ INTEGER (défaut: 0)  │
│ created_at   │ TIMESTAMPTZ          │
│ sent_at      │ TIMESTAMPTZ          │
└──────────────┴───────────────────────┘

┌──────────────────────────────────────┐
│               messages               │
├──────────────┬───────────────────────┤
│ id           │ INTEGER (PK)          │
│ code         │ VARCHAR (UNIQUE)      │◄── 'ACCOUNT_CREATED', etc.
│ message_text │ TEXT                  │◄── Contenu du template
│ created_at   │ TIMESTAMPTZ          │
│ updated_at   │ TIMESTAMPTZ          │
└──────────────┴───────────────────────┘
```

---

## 8. Mapping des événements CDC

Les exigences du Cahier des Charges (CDC) sont couvertes par les événements suivants :

### F26.1 — Notifications automatiques et ciblées

Déclenchées automatiquement lors d'actions sur les dossiers :

```
ACCOUNT_CREATED          → EMAIL (MEDIUM)
ACCOUNT_SUSPENDED        → EMAIL (HIGH)
ACCOUNT_REACTIVATED      → EMAIL (MEDIUM)
PAYMENT_SUCCESS          → EMAIL + SMS (HIGH)
PASSWORD_RESET           → EMAIL + SMS (HIGH)
DOSSIER_APPROUVE         → EMAIL (MEDIUM)
DOSSIER_REJETE           → EMAIL + SMS (CRITICAL)
SIGNATORY_ACTION_REQUIRED → EMAIL + SMS (HIGH)
TRANSPORT_*              → EMAIL (MEDIUM)
ASSURANCE_*              → EMAIL (MEDIUM à HIGH)
```

### F26.2 — Notifications à la demande

```
MANUAL_NOTIFICATION      → EMAIL (LOW)
```
Via `NotificationService.send_manual_notification()`.

### F30.1 / F30.2 — Assistance

```
ASSISTANCE_REQUEST       → EMAIL (MEDIUM)
ASSISTANCE_RESPONSE      → EMAIL (MEDIUM)
```

### F31 — Communications interactives

```
INTERACTIVE_MESSAGE      → EMAIL (MEDIUM)
```

---

## 9. Intégrations avec les microservices SEG

### Format d'un message entrant (depuis un microservice SEG)

```json
{
  "microservice": "facturation",
  "event": "PAYMENT_SUCCESS",
  "payload": {
    "payer_id": 123,
    "email": "utilisateur@guot.cg",
    "phone": "+24212345678",
    "payment_reference": "PAY-2026-001",
    "amount": 150000,
    "payment_method": "virement",
    "service_name": "Déclaration d'import"
  }
}
```

### Format d'un message direct (notification simple)

```json
{
  "event": "PASSWORD_RESET",
  "payload": {
    "user_id": 456,
    "email": "utilisateur@guot.cg",
    "phone": "+24298765432",
    "reset_token": "abc123xyz",
    "username": "jean.dupont"
  }
}
```

### Champs obligatoires dans le payload

| Champ | Type | Requis | Description |
|-------|------|--------|-------------|
| `user_id` | integer | **Oui** | Identifiant de l'utilisateur |
| `email` | string | **Oui** | Adresse email de destination |
| `phone` | string | Non | Numéro de téléphone (pour SMS) |

---

## 10. Templates de notification

### Templates email (HTML — Jinja2)

Situés dans `app/templates/emails/` :

| Fichier | Événement(s) associé(s) |
|---------|------------------------|
| `account_created.html` | `ACCOUNT_CREATED` |
| `password_reset.html` | `PASSWORD_RESET` |
| `payment_success.html` | `PAYMENT_SUCCESS` |
| `dossier_rejet.html` | `DOSSIER_REJETE` |
| `assistance.html` | `ASSISTANCE_REQUEST`, `ASSISTANCE_RESPONSE` |

### Templates SMS (texte brut — Jinja2)

Situés dans `app/templates/sms/` — limités à 160 caractères :

| Fichier | Événement(s) associé(s) |
|---------|------------------------|
| `account_created.txt` | `ACCOUNT_CREATED` |
| `password_reset.txt` | `PASSWORD_RESET` |
| `payment_success.txt` | `PAYMENT_SUCCESS` |
| `assistance.txt` | `ASSISTANCE_REQUEST` |
| `alert.txt` | `SYSTEM_ALERT`, `SECURITY_INCIDENT` |

### Variables de template disponibles

Les templates Jinja2 reçoivent les variables du `payload` de l'événement, augmentées de :

```python
{
    'user_id': notification.user_id,
    'notification_id': notification.id,
    'event_type': notification.event_type,
    # + tous les champs du payload original
}
```

---

## 11. Infrastructure Docker

### Services Docker Compose

```yaml
services:
  db:           # PostgreSQL 15
  rabbitmq:     # RabbitMQ 3 + Management UI
  notification: # Microservice Python
```

### Ports exposés

| Service | Port | Usage |
|---------|------|-------|
| PostgreSQL | 5432 | BDD |
| RabbitMQ AMQP | 5672 | Protocol AMQP |
| RabbitMQ Management | 15672 | Interface web d'administration |
| Notification Service | 8000 | API REST (health, métriques) |

### Réseau

Tous les services partagent le réseau `notify-net` (bridge Docker). Le volume `pgdata` assure la persistance des données PostgreSQL.

### Ordre de démarrage

```
PostgreSQL → RabbitMQ → Notification Microservice
```

---

## 12. Configuration et variables d'environnement

Fichier de référence : `notification-py/.env.example`

```ini
# Application
APP_NAME=Notification Microservice
APP_VERSION=2.0.0
DEBUG=false

# Base de données PostgreSQL
DATABASE_URL=postgresql+psycopg2://postgres:postgres@localhost:5432/notifydb
DATABASE_ECHO=false

# RabbitMQ
RABBIT_URL=amqp://guest:guest@rabbitmq:5672/
RABBIT_QUEUE_NAME=notifications
RABBIT_DLX_NAME=notifications_dlx
RABBIT_DLX_ROUTING_KEY=notifications_dlq
RABBIT_CONNECTION_POOL_SIZE=10
RABBIT_MAX_CHANNELS_PER_CONNECTION=10

# Email SMTP (tous les champs sont requis ensemble)
SMTP_HOST=smtp.example.com
SMTP_PORT=587
SMTP_USERNAME=notifications@guot.cg
SMTP_PASSWORD=motdepasse
SMTP_USE_TLS=true
EMAIL_FROM=no-reply@guot.cg

# SMS Gateway (les deux champs sont requis ensemble)
SMS_GATEWAY_URL=https://sms.gateway.example.com/send
SMS_GATEWAY_API_KEY=votre_cle_api

# Logging
LOG_LEVEL=INFO        # DEBUG | INFO | WARNING | ERROR | CRITICAL
LOG_FORMAT=%(asctime)s - %(name)s - %(levelname)s - %(message)s

# Worker
WORKER_MAX_RETRIES=3
WORKER_RETRY_DELAY=5
WORKER_BATCH_SIZE=10

# Health Check
HEALTH_CHECK_INTERVAL=30
```

---

## 13. Démarrage et déploiement

### Développement local (Docker Compose)

```bash
# Démarrer toute la stack
docker-compose up -d

# Voir les logs du microservice
docker-compose logs -f notification

# Arrêter la stack
docker-compose down
```

### Développement sans Docker

```bash
cd notification-py

# Installer les dépendances
pip install -r requirements.txt

# Copier et adapter la configuration
cp .env.example .env

# Initialiser la base de données
python -c "from app.database import init_db; init_db()"

# Démarrer le serveur FastAPI (health checks)
uvicorn app.main:app --reload --port 8000

# Démarrer le worker RabbitMQ (dans un autre terminal)
python -m app.worker
```

### Tests d'intégration

```bash
cd notification-py

# Configurer l'environnement de test
cp .env.test .env

# Lancer les tests
python test_worker.py
```

Les tests couvrent 5 scénarios :
1. Création de compte
2. Paiement réussi
3. Rejet de dossier
4. Réinitialisation de mot de passe
5. Demande d'assistance

### Publication d'un message de test (RabbitMQ)

Via la console RabbitMQ (`http://localhost:15672`) ou via Python :

```python
import aio_pika, json, asyncio

async def publish_test():
    connection = await aio_pika.connect_robust("amqp://guest:guest@localhost/")
    async with connection:
        channel = await connection.channel()
        message = {
            "event": "PAYMENT_SUCCESS",
            "payload": {
                "user_id": 1,
                "email": "test@guot.cg",
                "phone": "+242123456789",
                "amount": 50000
            }
        }
        await channel.default_exchange.publish(
            aio_pika.Message(json.dumps(message).encode()),
            routing_key="notifications"
        )

asyncio.run(publish_test())
```

---

## 14. État d'avancement

### Sprints réalisés

| Sprint | Objectif | Statut |
|--------|----------|--------|
| **0** | Architecture, BDD, configuration, modèles | Complet |
| **1** | EmailService, SMSService, NotificationService, templates | Complet |
| **2** | Logging structuré, historique BDD, intégrations SEG | Partiel |
| **3** | Sécurité (OAuth2/mTLS), CI/CD, Kubernetes | Non démarré |

### Fonctionnalités implémentées

- Worker RabbitMQ async avec pool de connexions
- Envoi email via SMTP avec templates HTML Jinja2
- Envoi SMS via passerelle HTTP avec templates texte
- Logique métier CDC (F26.1, F26.2, F30.1, F30.2, F31)
- Historique des notifications en base de données
- Logging JSON structuré conforme CDC
- Intégration avec 6 microservices SEG (DI, DE, Transport, AFI, Facturation, Auth)
- Notifications aux signataires et alertes administrateurs
- API REST pour health checks et métriques
- Stack Docker Compose complète
- Tests d'intégration (5 scénarios)

### Points à compléter (Sprint 3)

- Mécanisme de reprise des notifications en échec (DLQ processing)
- Backoff exponentiel sur les tentatives de relance
- Health check RabbitMQ (actuellement stub)
- Résolution du numéro de téléphone via le service utilisateur
- Authentification OAuth2 / JWT
- Communication mTLS entre microservices
- Pipeline CI/CD (GitHub Actions)
- Manifests Kubernetes
- Tests unitaires (actuellement : tests d'intégration uniquement)
- Intégration Prometheus / Grafana
