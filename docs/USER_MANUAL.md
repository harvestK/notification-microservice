# Manuel d'utilisation — Notification Microservice

**Version** : 2.0.0
**Dernière mise à jour** : 2026-03-27

---

## Table des matières

1. [Vue d'ensemble](#1-vue-densemble)
2. [Démarrage et arrêt](#2-démarrage-et-arrêt)
3. [Endpoints HTTP](#3-endpoints-http)
4. [Interface de statut — /health/ui](#4-interface-de-statut--healthui)
5. [Interface Admin — /admin](#5-interface-admin--admin)
6. [Tableau de bord Grafana](#6-tableau-de-bord-grafana)
7. [Alertes Grafana](#7-alertes-grafana)
8. [Interface RabbitMQ](#8-interface-rabbitmq)
9. [Variables d'environnement](#9-variables-denvironnement)
10. [Canaux de livraison](#10-canaux-de-livraison)
11. [Templates d'email](#11-templates-demail)
12. [Templates SMS](#12-templates-sms)
13. [Mécanisme de retry et Dead Letter Queue](#13-mécanisme-de-retry-et-dead-letter-queue)
14. [Idempotence](#14-idempotence)
15. [Base de données](#15-base-de-données)
16. [Migrations de base de données](#16-migrations-de-base-de-données)

---

## 1. Vue d'ensemble

Le Notification Microservice est un service Python asynchrone qui consomme des événements depuis RabbitMQ et envoie des notifications par **email** et/ou **SMS** aux utilisateurs de la plateforme GUOT.

### Architecture

```
Autres microservices
       │
       ▼ (message JSON)
  RabbitMQ ──► notifications (queue principale)
                    │
              [3 consumers simultanés]
                    │
         ┌──────────┴──────────┐
         ▼                     ▼
  EmailChannel           SMSChannel
  (SMTP ou mock)   (HTTP Gateway ou mock)
         │                     │
         └──────────┬──────────┘
                    ▼
             PostgreSQL (historique)
                    │
             Prometheus (métriques)
                    │
              Grafana (dashboard)
```

### Composants Docker

| Service | Container | Port |
|---------|-----------|------|
| Python worker | `notification-py` | 8000 |
| PostgreSQL | `notify-db` | 5432 |
| RabbitMQ | `notify-rabbit` | 5672 (AMQP), 15672 (UI), 15692 (Prometheus) |
| Prometheus | `notify-prometheus` | 9090 |
| Grafana | `notify-grafana` | 3000 |

---

## 2. Démarrage et arrêt

### Démarrer tous les services

```bash
docker compose up -d
```

### Vérifier que tout est opérationnel

```bash
docker compose ps
curl http://localhost:8000/health
```

Réponse attendue :
```json
{
  "status": "healthy",
  "service": "Notification Microservice",
  "version": "2.0.0",
  "database": "healthy",
  "rabbitmq": "healthy"
}
```

### Arrêter les services

```bash
docker compose down
```

### Arrêter sans perdre les données

```bash
docker compose stop
```

### Redémarrer uniquement le worker

```bash
docker compose restart notification
```

### Consulter les logs

```bash
# Tous les services
docker compose logs -f

# Worker uniquement
docker compose logs -f notification

# 100 dernières lignes
docker compose logs --tail=100 notification
```

---

## 3. Endpoints HTTP

Tous les endpoints sont disponibles sur `http://localhost:8000`.

### GET /

Identification du service.

```bash
curl http://localhost:8000/
```

```json
{
  "message": "Notification Microservice — Worker Mode",
  "version": "2.0.0"
}
```

---

### GET /health

Vérification de santé avec probe sur PostgreSQL et RabbitMQ.

```bash
curl http://localhost:8000/health
```

| Champ | Description |
|-------|-------------|
| `status` | `healthy` si DB et RabbitMQ sont joignables, sinon `unhealthy` |
| `database` | `healthy` / `unhealthy` |
| `rabbitmq` | `healthy` / `unhealthy` |

**Codes HTTP** : `200` (sain), `200` (non sain — le corps contient les détails)

---

### GET /health/ui

Page HTML de statut avec badges colorés. Auto-actualisation toutes les 30 secondes.

Ouvrir dans un navigateur : `http://localhost:8000/health/ui`

Affiche :
- Statut global (HEALTHY / UNHEALTHY) en vert/rouge
- Statut PostgreSQL
- Statut RabbitMQ
- Uptime du service

---

### GET /metrics

Métriques Prometheus au format texte. Scrapé automatiquement toutes les 15 secondes par Prometheus.

```bash
curl http://localhost:8000/metrics
```

Métriques exposées :

| Métrique | Type | Description |
|----------|------|-------------|
| `notifications_processed_total` | Counter | Notifications traitées par statut (`success`, `retry`, `dlq`, `invalid_json`) et `event_type` |
| `notification_processing_duration_seconds` | Histogram | Temps de traitement end-to-end |
| `notification_active_consumers` | Gauge | Nombre de consumers RabbitMQ actifs |
| `channel_delivery_total` | Counter | Tentatives de livraison par canal (`email`/`sms`), `event_type`, et statut (`success`/`failure`) |

---

### GET /admin

Interface admin de notification manuelle (formulaire HTML).

**Authentification requise** : HTTP Basic Auth

```bash
curl -u admin:MOT_DE_PASSE http://localhost:8000/admin
```

**Codes HTTP** :
- `200` — formulaire affiché
- `401` — identifiants incorrects
- `503` — admin désactivé (variable `ADMIN_PASSWORD` non définie)

---

### POST /admin/notify

Soumettre une notification manuelle.

```bash
curl -u admin:MOT_DE_PASSE \
  -X POST http://localhost:8000/admin/notify \
  -d "user_id=42&email=test@example.com&message=Test&event_type=SYSTEM_ALERT"
```

Paramètres de formulaire :

| Paramètre | Obligatoire | Description |
|-----------|-------------|-------------|
| `user_id` | Oui | Identifiant numérique de l'utilisateur |
| `email` | Oui | Adresse email de destination |
| `message` | Oui | Contenu de la notification |
| `phone` | Non | Numéro de téléphone pour SMS (ex: `+242XXXXXXXXX`) |
| `event_type` | Non | Type d'événement (défaut: `MANUAL_NOTIFICATION`) |

---

## 4. Interface de statut — /health/ui

Ouvrir `http://localhost:8000/health/ui` dans un navigateur pour une vue visuelle du statut du service.

La page affiche :
- Un badge **HEALTHY** (vert) ou **UNHEALTHY** (rouge) pour l'état global
- L'état de chaque dépendance (PostgreSQL, RabbitMQ)
- L'uptime du processus worker
- Actualisation automatique toutes les 30 secondes

Utile pour les opérations et le monitoring humain sans avoir besoin d'outils CLI.

---

## 5. Interface Admin — /admin

### Activation

L'interface admin est **désactivée par défaut**. Pour l'activer, définir la variable d'environnement `ADMIN_PASSWORD` dans `.env.local` :

```env
ADMIN_USER=admin
ADMIN_PASSWORD=votre_mot_de_passe_securise
```

Puis redémarrer le worker :
```bash
docker compose restart notification
```

### Utilisation

1. Ouvrir `http://localhost:8000/admin` dans un navigateur
2. Saisir les identifiants Basic Auth (`admin` / valeur de `ADMIN_PASSWORD`)
3. Remplir le formulaire :
   - **User ID** : identifiant numérique de l'utilisateur cible
   - **Email** : adresse de destination
   - **Téléphone** (optionnel) : numéro au format international (`+242...`)
   - **Type d'événement** : choisir parmi `MANUAL_NOTIFICATION`, `SYSTEM_ALERT`, `PAYMENT_FAILED`, `ACCOUNT_SUSPENDED`
   - **Message** : contenu libre de la notification
4. Cliquer sur **Envoyer la notification**

Un badge vert (succès) ou rouge (échec) s'affiche après la soumission.

> **Attention** : cet outil envoie des emails/SMS réels si SMTP et SMS Gateway sont configurés.

---

## 6. Tableau de bord Grafana

Accès : `http://localhost:3000`
Identifiants : `admin` / `admin`
Dashboard : **Notification Microservice**

### Panneaux disponibles

#### Ligne 1 — Vue globale (y=0)

| # | Titre | Type | Description |
|---|-------|------|-------------|
| 1 | Notifications traitées (total) | Stat | Total cumulé de notifications envoyées avec succès |
| 2 | Notifications en erreur (total) | Stat | Total cumulé des notifications routées vers la DLQ |
| 3 | Consumers actifs | Stat | Nombre de consumers RabbitMQ en écoute (attendu : 3) |
| 4 | Temps de traitement moyen (ms) | Stat | Temps moyen end-to-end sur les 5 dernières minutes |

#### Ligne 2 — Flux et taux (y=4)

| # | Titre | Type | Description |
|---|-------|------|-------------|
| 5 | Notifications par type d'événement | Time series | Évolution par `event_type` au fil du temps |
| 6 | Taux de succès (%) | Gauge | Pourcentage de succès. Rouge < 80%, orange 80-95%, vert ≥ 95% |
| 7 | Distribution du temps de traitement | Bar gauge | Répartition des temps par bucket de l'histogramme |

#### Ligne 3 — Canaux email/SMS (y=12)

| # | Titre | Type | Description |
|---|-------|------|-------------|
| 8 | Email — envoyés vs échoués | Stat | Compteurs de livraison email |
| 9 | SMS — envoyés vs échoués | Stat | Compteurs de livraison SMS |

#### Ligne 4 — Statuts empilés (y=16)

| # | Titre | Type | Description |
|---|-------|------|-------------|
| 10 | Notifications par statut | Time series | Graphe empilé : success (vert), retry (orange), dlq (rouge), invalid_json (violet) |
| 11 | Messages en DLQ (total cumulé) | Stat | Compteur total des messages passés en DLQ — rouge si > 0 |

#### Ligne 5 — Latences (y=24)

| # | Titre | Type | Description |
|---|-------|------|-------------|
| 12 | Latence P95 | Stat | 95e percentile du temps de traitement (ms) |
| 13 | Latence P99 | Stat | 99e percentile du temps de traitement (ms) |

#### Ligne 6 — Profondeur des queues (y=28)

| # | Titre | Type | Description |
|---|-------|------|-------------|
| 14 | Profondeur de queue | Time series | Évolution du nombre de messages dans `notifications`, `notifications_retry`, `notifications_dlq` |
| 15 | Profondeur DLQ (actuelle) | Stat | Nombre de messages actuellement en DLQ — rouge si > 0 |

### Seuils des indicateurs

| Indicateur | Vert | Orange | Rouge |
|-----------|------|--------|-------|
| Taux de succès | ≥ 95% | 80-95% | < 80% |
| Temps de traitement moyen | < 500ms | 500ms-1s | > 1s |
| Latence P95 | < 500ms | 500ms-1s | > 1s |
| Latence P99 | < 1s | 1s-2.5s | > 2.5s |
| Consumers actifs | 3 | 1-2 | 0 |
| Messages DLQ | 0 | — | ≥ 1 |

---

## 7. Alertes Grafana

Trois règles d'alerte sont préconfigurées dans le dossier **Notification MS**.

### Alerte 1 : Taux de succès < 95%

- **Sévérité** : `critical`
- **Condition** : taux de succès passe sous 95% pendant 5 minutes
- **Action** : email à `ops@guot.cg` (à remplacer par une vraie adresse)

### Alerte 2 : Messages bloqués en DLQ

- **Sévérité** : `warning`
- **Condition** : plus d'un message présent dans la DLQ RabbitMQ pendant 1 minute
- **Action** : email d'alerte

### Alerte 3 : Consumers actifs < 3

- **Sévérité** : `critical`
- **Condition** : moins de 3 consumers actifs pendant 2 minutes
- **Action** : email d'alerte

### Configuration du destinataire des alertes

Éditer `grafana/provisioning/alerting/notification-alerts.yml` :

```yaml
contactPoints:
  - orgId: 1
    name: ops-contact
    receivers:
      - uid: ops-email-receiver
        type: email
        settings:
          addresses: "votre-email@domaine.com"
```

Puis redémarrer Grafana :
```bash
docker compose restart grafana
```

---

## 8. Interface RabbitMQ

Accès : `http://localhost:15672`
Identifiants : `guest` / `guest`

### Queues surveillées

| Queue | Rôle |
|-------|------|
| `notifications` | Queue principale — messages entrants |
| `notifications_retry` | Messages en attente de ré-essai (backoff exponentiel) |
| `notifications_dlq` | Dead Letter Queue — messages ayant échoué définitivement |

### Inspecter les messages bloqués en DLQ

1. Aller dans **Queues** → `notifications_dlq`
2. Cliquer sur **Get messages**
3. Inspecter le payload JSON pour identifier la cause d'échec

---

## 9. Variables d'environnement

Configurer dans `.env.local` (non commité). Exemple complet :

```env
# Application
APP_NAME=Notification Microservice
APP_VERSION=2.0.0
DEBUG=false
BASE_URL=https://seg.guot.cg
SUPPORT_PHONE=+242 XX XXX XXXX

# Base de données
DATABASE_URL=postgresql+psycopg2://postgres:postgres@db:5432/notifydb

# RabbitMQ
RABBIT_URL=amqp://guest:guest@rabbitmq:5672/
RABBIT_QUEUE_NAME=notifications

# SMTP (email)
SMTP_HOST=smtp.example.com
SMTP_PORT=587
SMTP_USERNAME=notifications@guot.cg
SMTP_PASSWORD=mot_de_passe_smtp
SMTP_USE_TLS=true
EMAIL_FROM=notifications@guot.cg

# SMS Gateway
SMS_GATEWAY_URL=https://gateway.sms-provider.com/send
SMS_GATEWAY_API_KEY=votre_cle_api

# Admin UI
ADMIN_USER=admin
ADMIN_PASSWORD=mot_de_passe_securise

# Worker
WORKER_CONCURRENT_CONSUMERS=3
WORKER_MAX_RETRIES=3
WORKER_RETRY_DELAY=5
```

### Comportement sans configuration

| Variable manquante | Comportement |
|-------------------|--------------|
| `SMTP_HOST` (ou autres SMTP) | Emails simulés (log uniquement, pas d'envoi réel) |
| `SMS_GATEWAY_URL` | SMS simulés (log `MOCK SMS → ...`) |
| `ADMIN_PASSWORD` | Interface `/admin` retourne 503 |

---

## 10. Canaux de livraison

### Routage par type d'événement

| Type d'événement | Canal | Priorité |
|-----------------|-------|----------|
| `ACCOUNT_CREATED` | Email | Normale |
| `PAYMENT_SUCCESS` | Email | Haute |
| `PASSWORD_RESET` | Email | Haute |
| `DOSSIER_REJETE` | Email | Normale |
| `ASSISTANCE_REQUEST` | Email | Normale |
| `PAYMENT_FAILED` | Email | Haute |
| `ACCOUNT_SUSPENDED` | Email | Haute |
| `DOSSIER_APPROUVE` | Email | Normale |
| `SYSTEM_ALERT` | SMS | Haute |
| `SECURITY_INCIDENT` | Les deux | Critique |
| `SIGNATORY_ACTION_REQUIRED` | Les deux | Critique |
| `MANUAL_NOTIFICATION` | Email (+ SMS si `phone` fourni) | Normale |

### Mode mock (développement)

Sans configuration SMTP/SMS Gateway, le service log les notifications au lieu de les envoyer :

```
INFO MOCK SMS → +242XXXXXXXXX: 'Votre compte a été créé...'
WARNING SMTP not configured — skipping actual send
```

Toutes les notifications sont quand même enregistrées en base de données.

---

## 11. Templates d'email

Les templates email sont des fichiers HTML Jinja2 situés dans `notification-py/app/templates/emails/`.

### Templates disponibles

| Code | Fichier | Événement déclencheur |
|------|---------|----------------------|
| `ACCOUNT_CREATED` | `account_created.html` | `ACCOUNT_CREATED` |
| `PAYMENT_SUCCESS` | `payment_success.html` | `PAYMENT_SUCCESS` |
| `PASSWORD_RESET` | `password_reset.html` | `PASSWORD_RESET` |
| `DOSSIER_REJETE` | `dossier_rejet.html` | `DOSSIER_REJETE` |
| `ASSISTANCE_REQUEST` | `assistance.html` | `ASSISTANCE_REQUEST` |
| `PAYMENT_FAILED` | `payment_failed.html` | `PAYMENT_FAILED` |
| `ACCOUNT_SUSPENDED` | `account_suspended.html` | `ACCOUNT_SUSPENDED` |
| `DOSSIER_APPROUVE` | `dossier_approuve.html` | `DOSSIER_APPROUVE` |

### Variables disponibles dans les templates

| Variable | Valeur |
|----------|--------|
| `{{ user_id }}` | ID de l'utilisateur |
| `{{ notification_id }}` | ID de la notification en base |
| `{{ event_type }}` | Type d'événement CDC |
| `{{ base_url }}` | URL de base de la plateforme (ex: `https://seg.guot.cg`) |
| `{{ support_phone }}` | Numéro de support |
| `{{ reset_token }}` | Token de réinitialisation (PASSWORD_RESET uniquement) |
| `{{ payment_reference }}` | Référence de paiement (PAYMENT_FAILED) |
| `{{ amount }}` | Montant (PAYMENT_FAILED) |
| `{{ suspension_reason }}` | Motif de suspension (ACCOUNT_SUSPENDED) |
| `{{ dossier_reference }}` | Référence du dossier (DOSSIER_APPROUVE) |

### Priorité des templates

1. **Fichier HTML** (`app/templates/emails/`) — priorité maximale, rendu HTML riche
2. **Base de données** (table `messages`) — fallback si pas de fichier

Pour modifier un template : éditer le fichier HTML correspondant et redémarrer le container.

---

## 12. Templates SMS

Les templates SMS sont stockés en base de données (table `messages`).

### Templates disponibles

| Code | Événement déclencheur |
|------|----------------------|
| `ACCOUNT_CREATED_SMS` | `ACCOUNT_CREATED` |
| `PAYMENT_SUCCESS_SMS` | `PAYMENT_SUCCESS` |
| `PASSWORD_RESET_SMS` | `PASSWORD_RESET` |
| `ALERT_DOSSIER` | `DOSSIER_REJETE` |
| `ASSISTANCE_SMS` | `ASSISTANCE_REQUEST` |
| `SYSTEM_ALERT_SMS` | `SYSTEM_ALERT` |
| `SECURITY_INCIDENT_SMS` | `SECURITY_INCIDENT` |
| `SIGNATORY_ACTION_REQUIRED_SMS` | `SIGNATORY_ACTION_REQUIRED` |

**Limite** : 160 caractères par SMS. Les messages plus longs sont tronqués automatiquement.

### Modifier un template SMS

Les templates SMS sont dans la base de données. Pour les modifier :

```sql
UPDATE messages
SET message_text = 'Nouveau texte {{ user_id }}'
WHERE code = 'ACCOUNT_CREATED_SMS';
```

---

## 13. Mécanisme de retry et Dead Letter Queue

### Flux d'un message en échec

```
Message entrant
      │
   [Consumer]
      │ échec (exception)
      ▼
notifications_retry (après délai exponentiel)
      │
   [Consumer] — max 3 tentatives
      │ toujours en échec
      ▼
notifications_dlq (message mort)
      │
   Prometheus: rabbitmq_queue_messages{queue="notifications_dlq"}
   Grafana: alerte si > 0
```

### Configuration

| Variable | Défaut | Description |
|----------|--------|-------------|
| `WORKER_MAX_RETRIES` | `3` | Nombre maximum de tentatives |
| `WORKER_RETRY_DELAY` | `5` | Délai de base en secondes (backoff exponentiel : 5s, 10s, 20s) |

### Récupérer des messages de la DLQ

Via l'interface RabbitMQ (`http://localhost:15672`) :
1. Aller dans **Queues** → `notifications_dlq`
2. Cliquer sur **Get messages** pour inspecter
3. Pour re-publier manuellement : copier le payload et le publier dans `notifications`

---

## 14. Idempotence

Le service implémente une protection contre les doublons via la table `events`.

### Fonctionnement

Chaque message doit contenir un `event_id` UUID unique :

```json
{
  "event_id": "550e8400-e29b-41d4-a716-446655440000",
  "event": "ACCOUNT_CREATED",
  "payload": { ... }
}
```

Si un message avec le même `event_id` est reçu deux fois (redelivery RabbitMQ, bug réseau), la deuxième occurrence est ignorée silencieusement.

Si `event_id` est absent, un UUID est généré automatiquement (sans garantie d'idempotence).

---

## 15. Base de données

### Tables

#### `notifications`

Historique de toutes les notifications traitées.

| Colonne | Type | Description |
|---------|------|-------------|
| `id` | SERIAL | Identifiant auto |
| `user_id` | INTEGER | ID utilisateur |
| `email` | VARCHAR | Email de destination |
| `phone` | VARCHAR(20) | Téléphone (nullable) |
| `event_type` | VARCHAR | Type d'événement CDC |
| `message_code` | VARCHAR | Code du template utilisé |
| `message_content` | TEXT | Contenu rendu |
| `status` | VARCHAR | `pending`, `sent`, `failed` |
| `error_message` | TEXT | Détail d'erreur si `failed` |
| `created_at` | TIMESTAMP | Date de création |
| `updated_at` | TIMESTAMP | Dernière mise à jour |

#### `messages`

Templates de messages (SMS et email fallback).

| Colonne | Type | Description |
|---------|------|-------------|
| `id` | SERIAL | Identifiant auto |
| `code` | VARCHAR | Code unique du template |
| `channel` | VARCHAR | `email` ou `sms` |
| `message_text` | TEXT | Contenu Jinja2 |

#### `events`

Table d'idempotence.

| Colonne | Type | Description |
|---------|------|-------------|
| `event_id` | VARCHAR | UUID de l'événement (clé primaire) |
| `event_type` | VARCHAR | Type d'événement |
| `payload_hash` | VARCHAR | Hash SHA-256 du payload |
| `processed_at` | TIMESTAMP | Date de traitement |

### Accès direct à la base

```bash
docker exec -it notify-db psql -U postgres -d notifydb
```

Requêtes utiles :
```sql
-- Dernières notifications
SELECT id, user_id, event_type, status, created_at
FROM notifications ORDER BY created_at DESC LIMIT 20;

-- Notifications en échec
SELECT * FROM notifications WHERE status = 'failed' ORDER BY created_at DESC;

-- Statistiques par statut
SELECT status, COUNT(*) FROM notifications GROUP BY status;
```

---

## 16. Migrations de base de données

### Appliquer une migration

```bash
docker exec -i notify-db psql -U postgres -d notifydb \
  < migrations/002_add_phone_to_notifications.sql
```

### Migrations disponibles

| Fichier | Description |
|---------|-------------|
| `postgres/seed.sql` | Schéma initial et données de référence (templates SMS/email) |
| `migrations/002_add_phone_to_notifications.sql` | Ajout de la colonne `phone` à la table `notifications` |

### Vérifier l'état du schéma

```bash
docker exec -it notify-db psql -U postgres -d notifydb -c "\d notifications"
```
