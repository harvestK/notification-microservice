# Plan de Corrections et d'Implémentation
## Microservice de Notification - Architecture Event-Driven

---

## 🎯 Objectif Global
Transformer le microservice de notification d'une architecture REST inversée vers une architecture event-driven correcte, avec tous les composants nécessaires pour une plateforme de microservices robuste.

---

## 📊 Vue d'Ensemble des Sprints

| Sprint | Durée | Focus Principal | Livrables Clés |
|--------|-------|----------------|----------------|
| Sprint 0 | 1 semaine | Fondations & Architecture | Base de données, Worker RabbitMQ |
| Sprint 1 | 2 semaines | Fonctionnalités Core | Envoi d'emails, Gestion des erreurs |
| Sprint 2 | 2 semaines | Robustesse & Monitoring | Logs, Tests, Health Checks |
| Sprint 3 | 2 semaines | Production & Sécurité | CI/CD, Sécurité, Performance |

---

## 🏗️ SPRINT 0 : Fondations & Architecture
*Durée : 1 semaine*

### Epic 1 : Refactorisation Architecture Event-Driven
**Objectif** : Transformer le service en consumer RabbitMQ pur

#### Story 1.1 : Implémentation du Worker RabbitMQ
- **Task 1.1.1** : Créer `worker.py` avec connexion persistante à RabbitMQ
- **Task 1.1.2** : Implémenter la consommation de la queue `notifications`
- **Task 1.1.3** : Ajouter la logique de parsing des messages JSON
- **Task 1.1.4** : Supprimer l'endpoint `/notify` de `main.py`

#### Story 1.2 : Connexion Base de Données
- **Task 1.2.1** : Créer `database.py` avec SQLAlchemy setup
- **Task 1.2.2** : Implémenter les modèles SQLAlchemy pour `messages`
- **Task 1.2.3** : Créer `repositories/message_repository.py`
- **Task 1.2.4** : Ajouter les fonctions CRUD pour les messages templates

#### Story 1.3 : Configuration Centralisée
- **Task 1.3.1** : Créer `config/settings.py` avec Pydantic Settings
- **Task 1.3.2** : Déplacer toutes les variables d'environnement
- **Task 1.3.3** : Ajouter la validation des configurations
- **Task 1.3.4** : Mettre à jour `docker-compose.yml` avec les nouvelles env vars

---

## 🚀 SPRINT 1 : Fonctionnalités Core
*Durée : 2 semaines*

### Epic 2 : Système de Notification Complet
**Objectif** : Implémenter l'envoi réel de notifications

#### Story 2.1 : Service d'Envoi d'Emails
- **Task 2.1.1** : Créer `services/email_service.py` avec SMTP
- **Task 2.1.2** : Implémenter les templates d'emails HTML/texte
- **Task 2.1.3** : Ajouter la configuration SMTP sécurisée
- **Task 2.1.4** : Créer les templates pour chaque type d'événement

#### Story 2.2 : Logique de Traitement des Événements
- **Task 2.2.1** : Créer `services/notification_service.py`
- **Task 2.2.2** : Implémenter le mapping événement → template message
- **Task 2.2.3** : Ajouter la personnalisation des messages avec payload
- **Task 2.2.4** : Créer le workflow complet de traitement

#### Story 2.3 : Historique des Notifications
- **Task 2.3.1** : Créer le modèle `Notification` SQLAlchemy
- **Task 2.3.2** : Ajouter la table `notifications` dans `seed.sql`
- **Task 2.3.3** : Implémenter le logging des notifications envoyées
- **Task 2.3.4** : Créer `repositories/notification_repository.py`

---

## 🛡️ SPRINT 2 : Robustesse & Monitoring
*Durée : 2 semaines*

### Epic 3 : Gestion des Erreurs et Résilience
**Objectif** : Rendre le service robuste et observable

#### Story 3.1 : Gestion des Erreurs Avancée
- **Task 3.1.1** : Implémenter try/catch dans le worker
- **Task 3.1.2** : Ajouter Dead Letter Queue pour les messages échoués
- **Task 3.1.3** : Implémenter retry mechanism avec backoff exponentiel
- **Task 3.1.4** : Créer `exceptions/custom_exceptions.py`

#### Story 3.2 : Logging Structuré
- **Task 3.2.1** : Configurer Python logging avec JSON formatter
- **Task 3.2.2** : Ajouter les logs à chaque étape du workflow
- **Task 3.2.3** : Implémenter correlation ID tracking
- **Task 3.2.4** : Configurer la rotation des logs

#### Story 3.3 : Health Checks et Monitoring
- **Task 3.3.1** : Créer endpoint `/health` dans FastAPI
- **Task 3.3.2** : Ajouter checks pour RabbitMQ, PostgreSQL, SMTP
- **Task 3.3.3** : Implémenter des métriques basiques (Prometheus)
- **Task 3.3.4** : Ajouter `/metrics` endpoint

---

## 🧪 SPRINT 3 : Production & Sécurité
*Durée : 2 semaines*

### Epic 4 : Qualité et Sécurité
**Objectif** : Préparer pour la production

#### Story 4.1 : Tests Complets
- **Task 4.1.1** : Créer tests unitaires pour `email_service.py`
- **Task 4.1.2** : Ajouter tests pour `notification_service.py`
- **Task 4.1.3** : Implémenter tests d'intégration avec RabbitMQ test container
- **Task 4.1.4** : Ajouter tests de charge avec Locust

#### Story 4.2 : Sécurité
- **Task 4.2.1** : Déplacer les secrets vers Docker secrets
- **Task 4.2.2** : Ajouter rate limiting sur les endpoints
- **Task 4.2.3** : Implémenter input validation avancée
- **Task 4.2.4** : Ajouter HTTPS avec certificats auto-signés

#### Story 4.3 : CI/CD et Déploiement
- **Task 4.3.1** : Créer `.github/workflows/ci.yml`
- **Task 4.3.2** : Ajouter Docker multi-stage build
- **Task 4.3.3** : Créer scripts de déploiement
- **Task 4.3.4** : Ajouter documentation API avec Swagger

---

## 📋 Structure des Fichiers à Créer

```
notification-py/
├── app/
│   ├── __init__.py
│   ├── main.py              # API réduite (health + metrics)
│   ├── worker.py            # Worker RabbitMQ principal
│   ├── config/
│   │   ├── __init__.py
│   │   └── settings.py      # Configuration centralisée
│   ├── models/
│   │   ├── __init__.py
│   │   ├── message.py       # Modèle Message
│   │   └── notification.py  # Modèle Notification
│   ├── repositories/
│   │   ├── __init__.py
│   │   ├── message_repository.py
│   │   └── notification_repository.py
│   ├── services/
│   │   ├── __init__.py
│   │   ├── email_service.py
│   │   └── notification_service.py
│   ├── exceptions/
│   │   ├── __init__.py
│   │   └── custom_exceptions.py
│   └── utils/
│       ├── __init__.py
│       └── logging_config.py
├── tests/
│   ├── unit/
│   ├── integration/
│   └── load/
├── docker/
│   ├── Dockerfile.prod
│   └── docker-compose.prod.yml
└── scripts/
    ├── deploy.sh
    └── seed-db.sh
```

---

## 🎯 Définition of Done (DoD)

### Critères pour chaque Story :
- ✅ Code reviewé et approuvé
- ✅ Tests unitaires passants (>80% coverage)
- ✅ Documentation mise à jour
- ✅ Logs structurés implémentés
- ✅ Pas de secrets en dur
- ✅ Performance acceptable (<100ms par traitement)

### Critères pour chaque Sprint :
- ✅ Toutes les stories complétées
- ✅ Tests d'intégration passants
- ✅ Documentation utilisateur mise à jour
- ✅ Démo fonctionnelle validée

---

## 🚨 Risques et Mitigations

| Risque | Probabilité | Impact | Mitigation |
|--------|-------------|--------|------------|
| Perte de messages RabbitMQ | Moyenne | Élevé | DLQ + Persistence + Monitoring |
| Performance SMTP | Faible | Moyen | Queueing + Retry + Fallback provider |
| Incohérence données | Faible | Élevé | Transactions + Tests + Validation |
| Sécurité emails | Moyenne | Élevé | TLS + Auth + Rate limiting |

---

## 📈 Métriques de Succès

### Techniques :
- **Latence** : <100ms pour traiter une notification
- **Disponibilité** : >99.9%
- **Throughput** : >1000 notifications/minute
- **Error Rate** : <1%

### Métier :
- **Delivery Rate** : >95% des emails délivrés
- **Processing Time** : <5s de la publication à l'envoi
- **Failed Recovery** : >90% des échecs récupérés automatiquement

---

## 🔄 Timeline Détaillée

### Semaine 1 (Sprint 0) :
- Lundi : Story 1.1 (Worker RabbitMQ)
- Mercredi : Story 1.2 (Base de données)
- Vendredi : Story 1.3 (Configuration)

### Semaines 2-3 (Sprint 1) :
- Semaine 2 : Stories 2.1 & 2.2 (Email + Traitement)
- Semaine 3 : Story 2.3 (Historique)

### Semaines 4-5 (Sprint 2) :
- Semaine 4 : Stories 3.1 & 3.2 (Erreurs + Logs)
- Semaine 5 : Story 3.3 (Monitoring)

### Semaines 6-7 (Sprint 3) :
- Semaine 6 : Stories 4.1 & 4.2 (Tests + Sécurité)
- Semaine 7 : Story 4.3 (CI/CD + Documentation)

---

## 🎉 Livraison Finale

À la fin de ce plan, le microservice sera :
- ✅ **Event-driven pur** : Consommation RabbitMQ uniquement
- ✅ **Résilient** : Retry, DLQ, monitoring complet
- ✅ **Sécurisé** : Secrets gérés, TLS, rate limiting
- ✅ **Observable** : Logs structurés, métriques, health checks
- ✅ **Testé** : Couverture >80%, tests de charge
- ✅ **Production-ready** : CI/CD, documentation, monitoring

Le service sera alors prêt à être intégré dans une plateforme de microservices robuste et scalable.
