# Guide d'Intégration — Microservice de Notifications GUOT

> **Destinataires :** Développeurs des microservices consommateurs (Auth, Déclarations, Transport, Assurance, Facturation, etc.)
>
> **Version :** 1.0 — 27 mars 2026

---

## Table des matières

1. [Vue d'ensemble](#1-vue-densemble)
2. [Connexion RabbitMQ](#2-connexion-rabbitmq)
3. [Format des messages](#3-format-des-messages)
   - 3.1 [Structure JSON obligatoire](#31-structure-json-obligatoire)
   - 3.2 [Champs de la racine](#32-champs-de-la-racine)
   - 3.3 [Champs du payload](#33-champs-du-payload)
   - 3.4 [Champs spécifiques par type d'événement](#34-champs-spécifiques-par-type-dévénement)
4. [Événements CDC supportés](#4-événements-cdc-supportés)
5. [Mapping automatique des événements bruts](#5-mapping-automatique-des-événements-bruts)
6. [Gestion de l'idempotence](#6-gestion-de-lidempotence)
7. [Garanties et limites du service](#7-garanties-et-limites-du-service)
8. [Numéro de téléphone — format et cas d'usage](#8-numéro-de-téléphone--format-et-cas-dusage)
9. [Exemple de code Python](#9-exemple-de-code-python)
10. [Intégration par microservice](#10-intégration-par-microservice)
    - 10.1 [Microservice Auth](#101-microservice-auth)
    - 10.2 [Microservice Déclarations (DI/DE)](#102-microservice-déclarations-dide)
    - 10.3 [Microservice Transport (TI/TE)](#103-microservice-transport-tite)
    - 10.4 [Microservice Assurance (AFI)](#104-microservice-assurance-afi)
    - 10.5 [Microservice Facturation](#105-microservice-facturation)
11. [Gestion des erreurs et Dead Letter Queue](#11-gestion-des-erreurs-et-dead-letter-queue)
12. [Checklist d'intégration](#12-checklist-dintégration)

---

## 1. Vue d'ensemble

Le **Microservice de Notifications GUOT** est un service autonome chargé d'envoyer des e-mails et des SMS aux utilisateurs en réponse à des événements métier. Il ne dispose pas d'API REST publique pour déclencher des notifications. La seule interface d'intégration est **RabbitMQ** : votre microservice publie un message JSON dans la file dédiée, et le service de notifications s'occupe de tout le reste.

**Ce que fait le service de notifications :**
- Consomme les messages de la file `notifications`
- Envoie un e-mail, un SMS, ou les deux selon le type d'événement
- Garantit au moins une tentative de livraison avec retentatives automatiques
- Déduplique les messages via un identifiant d'événement unique
- Journalise chaque tentative en base de données PostgreSQL

**Ce que le service de notifications ne fait pas** — voir [Section 7](#7-garanties-et-limites-du-service).

---

## 2. Connexion RabbitMQ

| Paramètre | Valeur |
|---|---|
| URL AMQP (réseau Docker interne) | `amqp://guest:guest@rabbitmq/` |
| Nom de la file | `notifications` |
| Exchange | default (direct) |
| Format des messages | JSON (UTF-8) |

Les messages doivent être publiés directement dans la file `notifications` via l'exchange par défaut (`routing_key = "notifications"`).

Il est fortement recommandé de marquer les messages comme **persistants** (`delivery_mode=2`) afin qu'ils survivent à un redémarrage du broker.

---

## 3. Format des messages

### 3.1 Structure JSON obligatoire

Tout message publié dans la file `notifications` doit respecter la structure suivante :

```json
{
  "event_id": "550e8400-e29b-41d4-a716-446655440000",
  "event": "EVENT_TYPE",
  "payload": {
    "user_id": 123,
    "email": "utilisateur@exemple.com",
    "phone": "+24206XXXXXXX"
  }
}
```

### 3.2 Champs de la racine

| Champ | Type | Requis | Description |
|---|---|---|---|
| `event_id` | string (UUID) | Fortement recommandé | Identifiant unique de l'événement. Utilisé pour la déduplication. Si absent, un UUID de substitution est généré automatiquement et un avertissement est journalisé. |
| `event` | string | **Obligatoire** | Type d'événement CDC ou événement brut (voir sections 4 et 5). |
| `payload` | object | **Obligatoire** | Données de l'événement. Doit contenir au minimum `user_id`. |

### 3.3 Champs du payload

Ces champs s'appliquent à tous les événements.

| Champ | Type | Requis | Description |
|---|---|---|---|
| `user_id` | integer | **Obligatoire** | Identifiant de l'utilisateur à notifier. |
| `email` | string | **Obligatoire pour e-mail** | Adresse e-mail de l'utilisateur. Requis pour tout événement acheminé par e-mail ou les deux canaux. |
| `phone` | string | Conditionnel | Numéro de téléphone en format international (ex : `+24206XXXXXXX`). Requis pour les événements acheminés par SMS ou les deux canaux. Si absent, le SMS est ignoré sans erreur et seul l'e-mail est envoyé. |

> **Important :** Le service de notifications ne stocke pas les coordonnées des utilisateurs et ne peut pas résoudre un `user_id` en adresse e-mail ou numéro de téléphone. Ces informations **doivent être incluses dans chaque payload**.

### 3.4 Champs spécifiques par type d'événement

Ces champs sont optionnels au sens technique (les templates utilisent des gardes `{% if %}`), mais doivent être fournis lorsqu'ils sont disponibles afin que le contenu de la notification soit complet.

| Champ | Type | Événements concernés | Description |
|---|---|---|---|
| `payment_reference` | string | `PAYMENT_SUCCESS`, `PAYMENT_FAILED` | Référence du paiement |
| `amount` | string | `PAYMENT_SUCCESS`, `PAYMENT_FAILED` | Montant du paiement |
| `service_name` | string | `PAYMENT_SUCCESS` | Nom du service payé |
| `reset_token` | string | `PASSWORD_RESET` | Token du lien de réinitialisation |
| `dossier_reference` | string | `DOSSIER_REJETE`, `DOSSIER_APPROUVE` | Référence du dossier |
| `rejet_date` | string | `DOSSIER_REJETE` | Date du rejet |
| `motif_rejet` | string | `DOSSIER_REJETE` | Motif du rejet |
| `ticket_number` | string | `ASSISTANCE_REQUEST` | Numéro du ticket d'assistance |
| `request_date` | string | `ASSISTANCE_REQUEST` | Date de la demande |
| `request_type` | string | `ASSISTANCE_REQUEST` | Type de demande |
| `request_description` | string | `ASSISTANCE_REQUEST` | Description de la demande |
| `suspension_reason` | string | `ACCOUNT_SUSPENDED` | Motif de la suspension |

---

## 4. Événements CDC supportés

Le tableau ci-dessous liste tous les types d'événements CDC reconnus directement par le service, avec leur canal de livraison et leur priorité.

| Type d'événement | Canal | Priorité | Description |
|---|---|---|---|
| `ACCOUNT_CREATED` | EMAIL | MEDIUM | Nouveau compte utilisateur créé |
| `PAYMENT_SUCCESS` | BOTH | HIGH | Paiement traité avec succès |
| `PASSWORD_RESET` | BOTH | HIGH | Réinitialisation du mot de passe demandée |
| `DOSSIER_APPROUVE` | EMAIL | MEDIUM | Dossier approuvé |
| `DOSSIER_REJETE` | BOTH | CRITICAL | Dossier rejeté |
| `ASSISTANCE_REQUEST` | EMAIL | MEDIUM | Demande de support reçue |
| `ASSISTANCE_RESPONSE` | EMAIL | MEDIUM | Réponse à une demande de support |
| `INTERACTIVE_MESSAGE` | EMAIL | MEDIUM | Message interactif / chat |
| `SYSTEM_ALERT` | BOTH | CRITICAL | Alerte système |
| `SECURITY_INCIDENT` | BOTH | CRITICAL | Incident de sécurité |
| `PAYMENT_FAILED` | EMAIL | HIGH | Paiement échoué |
| `ACCOUNT_SUSPENDED` | EMAIL | HIGH | Compte suspendu |
| `TRANSPORT_CREATED` | EMAIL | MEDIUM | Document de transport créé |
| `TRANSPORT_UPDATED` | EMAIL | MEDIUM | Document de transport mis à jour |
| `TRANSPORT_VALIDATED` | EMAIL | MEDIUM | Document de transport validé |
| `ASSURANCE_CREATED` | EMAIL | MEDIUM | Document d'assurance créé |
| `ASSURANCE_APPROVED` | EMAIL | MEDIUM | Document d'assurance approuvé |
| `ASSURANCE_EXPIRED` | EMAIL | HIGH | Document d'assurance expiré |
| `INVOICE_CREATED` | EMAIL | MEDIUM | Facture créée |
| `REFUND_PROCESSED` | EMAIL | MEDIUM | Remboursement traité |
| `SIGNATORY_ACTION_REQUIRED` | BOTH | HIGH | Action du signataire requise |
| `ACCOUNT_REACTIVATED` | EMAIL | MEDIUM | Compte réactivé |
| `MANUAL_NOTIFICATION` | EMAIL | LOW | Notification manuelle / à la demande |

**Légende des canaux :**
- `EMAIL` : envoi d'un e-mail uniquement
- `BOTH` : envoi d'un e-mail ET d'un SMS (le champ `phone` est nécessaire pour le SMS)

---

## 5. Mapping automatique des événements bruts

Si votre microservice publie des événements avec des noms propres à votre domaine (événements "bruts"), le service de notifications les reconnaît et les convertit automatiquement en événements CDC. Vous pouvez donc utiliser indifféremment le nom de l'événement brut ou le nom de l'événement CDC cible.

| Événement brut publié | Événement CDC équivalent |
|---|---|
| `DI_CREATED` | `ACCOUNT_CREATED` |
| `DI_APPROVED` | `DOSSIER_APPROUVE` |
| `DI_REJECTED` | `DOSSIER_REJETE` |
| `DE_CREATED` | `ACCOUNT_CREATED` |
| `DE_APPROVED` | `DOSSIER_APPROUVE` |
| `DE_REJECTED` | `DOSSIER_REJETE` |
| `TI_CREATED` | `TRANSPORT_CREATED` |
| `TI_UPDATED` | `TRANSPORT_UPDATED` |
| `TE_CREATED` | `TRANSPORT_CREATED` |
| `TRANSPORT_VALIDATED` | `TRANSPORT_VALIDATED` |
| `TRANSPORT_REJECTED` | `DOSSIER_REJETE` |
| `AFI_CREATED` | `ASSURANCE_CREATED` |
| `AFI_APPROVED` | `ASSURANCE_APPROVED` |
| `AFI_REJECTED` | `DOSSIER_REJETE` |
| `AFI_EXPIRED` | `ASSURANCE_EXPIRED` |
| `INVOICE_CREATED` | `INVOICE_CREATED` |
| `PAYMENT_SUCCESS` | `PAYMENT_SUCCESS` |
| `PAYMENT_FAILED` | `PAYMENT_FAILED` |
| `REFUND_PROCESSED` | `REFUND_PROCESSED` |
| `USER_CREATED` | `ACCOUNT_CREATED` |
| `USER_SUSPENDED` | `ACCOUNT_SUSPENDED` |
| `USER_REACTIVATED` | `ACCOUNT_REACTIVATED` |
| `PASSWORD_RESET_REQUESTED` | `PASSWORD_RESET` |

> **Note :** Le canal et la priorité appliqués sont ceux de l'événement CDC cible, pas de l'événement brut. Par exemple, `DI_REJECTED` est mappé à `DOSSIER_REJETE` qui utilise le canal `BOTH` — le champ `phone` est donc nécessaire pour le SMS.

---

## 6. Gestion de l'idempotence

Le service de notifications déduplique les messages en se basant sur le champ `event_id`.

**Règles :**

- Si un `event_id` identique est reçu une seconde fois, le second message est **silencieusement ignoré** (aucune notification en double n'est envoyée).
- Si `event_id` est absent, un UUID de substitution est généré et un avertissement est journalisé. Dans ce cas, la déduplication ne fonctionne pas.
- Si votre microservice peut publier le même événement plusieurs fois (logique de retry, at-least-once), vous **devez** générer un UUID stable pour `event_id` (par exemple, dérivé de votre identifiant d'objet + horodatage) et le conserver entre les tentatives.

**Bonne pratique :** Générez l'`event_id` une seule fois lors de la première tentative d'envoi, puis réutilisez-le exactement tel quel pour toutes les tentatives de republication du même événement.

---

## 7. Garanties et limites du service

### Ce que le service garantit

| Garantie | Détail |
|---|---|
| Livraison au moins une fois | Les messages sont acquittés après traitement réussi. En cas d'échec, RabbitMQ remet le message en file. |
| Retentatives automatiques | Jusqu'à 3 tentatives avec backoff exponentiel en cas d'échec transitoire. |
| Dead Letter Queue | Les messages définitivement échoués (après 3 tentatives) sont redirigés vers `notifications_dlq` pour analyse. |
| Audit complet | Chaque tentative d'envoi est enregistrée dans la table `notifications` PostgreSQL. |
| Déduplication | Les doublons identifiés par `event_id` sont ignorés (table `events`). |

### Ce que le service ne garantit pas et ne fait pas

| Limitation | Impact pour votre microservice |
|---|---|
| Ne stocke pas les coordonnées utilisateurs | Vous devez inclure `email` et/ou `phone` dans chaque payload. |
| Ne résout pas les profils utilisateurs | Le `user_id` seul ne suffit pas — les champs de contact sont obligatoires. |
| Ne garantit pas l'ordre de livraison | Les messages sont traités en parallèle par 3 workers. Ne présumez pas d'un ordre. |
| Pas d'API REST publique | Il n'existe pas d'endpoint HTTP pour déclencher une notification à la demande (sauf UI d'administration interne). |

---

## 8. Numéro de téléphone — format et cas d'usage

Le champ `phone` est utilisé pour les envois SMS. Il doit être fourni **en format international E.164** :

```
+[indicatif pays][numéro local]
```

Exemples valides :
- `+24206XXXXXXX` (Congo, préfixe +242)
- `+33612345678` (France)
- `+22170XXXXXXX` (Sénégal)

**Quand inclure `phone` :**

Le champ `phone` est nécessaire pour tous les événements dont le canal est `BOTH` (voir [Section 4](#4-événements-cdc-supportés)). Si le champ est absent pour un tel événement, **seul l'e-mail est envoyé** — le SMS est ignoré sans erreur et sans interruption du traitement.

---

## 9. Exemple de code Python

L'exemple suivant illustre la publication d'un événement `PAYMENT_SUCCESS` depuis un microservice Python utilisant la bibliothèque `pika`.

```python
import json
import uuid
import pika

# Établissement de la connexion
connection = pika.BlockingConnection(
    pika.URLParameters("amqp://guest:guest@rabbitmq/")
)
channel = connection.channel()

# Construction du message
message = {
    "event_id": str(uuid.uuid4()),   # Générer une fois, conserver pour les retries
    "event": "PAYMENT_SUCCESS",
    "payload": {
        "user_id": 42,
        "email": "utilisateur@exemple.com",
        "phone": "+24206XXXXXXX",          # Requis : canal BOTH
        "payment_reference": "PAY-2026-001234",
        "amount": "15000",
        "service_name": "Déclaration Import DI-2026-001"
    }
}

# Publication dans la file notifications
channel.basic_publish(
    exchange="",                    # Exchange par défaut
    routing_key="notifications",    # Nom de la file
    body=json.dumps(message),
    properties=pika.BasicProperties(
        content_type="application/json",
        delivery_mode=2             # Message persistant (survit aux redémarrages)
    )
)

connection.close()
```

**Exemple avec gestion de l'event_id pour les retries :**

```python
import json
import uuid
import pika

def publish_notification(event_type: str, payload: dict, event_id: str = None):
    """
    Publie une notification. Passer un event_id stable pour garantir
    l'idempotence en cas de retry.
    """
    if event_id is None:
        event_id = str(uuid.uuid4())

    message = {
        "event_id": event_id,
        "event": event_type,
        "payload": payload
    }

    connection = pika.BlockingConnection(
        pika.URLParameters("amqp://guest:guest@rabbitmq/")
    )
    channel = connection.channel()
    channel.basic_publish(
        exchange="",
        routing_key="notifications",
        body=json.dumps(message),
        properties=pika.BasicProperties(
            content_type="application/json",
            delivery_mode=2
        )
    )
    connection.close()
    return event_id
```

---

## 10. Intégration par microservice

### 10.1 Microservice Auth

**Rôle :** Publier les notifications liées aux comptes utilisateurs et à l'authentification.

**Événements à publier :**

| Événement à publier | Canal cible | Champs obligatoires du payload |
|---|---|---|
| `USER_CREATED` | EMAIL | `user_id`, `email` |
| `USER_SUSPENDED` | EMAIL | `user_id`, `email`, `suspension_reason` |
| `USER_REACTIVATED` | EMAIL | `user_id`, `email` |
| `PASSWORD_RESET_REQUESTED` | BOTH | `user_id`, `email`, `phone`, `reset_token` |

**Notes spécifiques :**
- `PASSWORD_RESET_REQUESTED` est mappé sur `PASSWORD_RESET` (canal `BOTH`) : le champ `phone` est nécessaire pour le SMS. Si l'utilisateur n'a pas de téléphone enregistré, omettre `phone` — seul l'e-mail sera envoyé.
- Le `reset_token` doit être inclus dans le payload afin que le template puisse générer le lien de réinitialisation.

**Exemple :**

```json
{
  "event_id": "a1b2c3d4-0000-0000-0000-000000000001",
  "event": "PASSWORD_RESET_REQUESTED",
  "payload": {
    "user_id": 101,
    "email": "jean.dupont@exemple.com",
    "phone": "+24206XXXXXXX",
    "reset_token": "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9..."
  }
}
```

---

### 10.2 Microservice Déclarations (DI/DE)

**Rôle :** Publier les notifications liées aux dossiers de déclaration d'importation (DI) et d'exportation (DE).

**Événements à publier :**

| Événement à publier | Mappé vers | Canal cible | Champs obligatoires du payload |
|---|---|---|---|
| `DI_CREATED` | `ACCOUNT_CREATED` | EMAIL | `user_id`, `email` |
| `DI_APPROVED` | `DOSSIER_APPROUVE` | EMAIL | `user_id`, `email`, `dossier_reference` |
| `DI_REJECTED` | `DOSSIER_REJETE` | BOTH | `user_id`, `email`, `phone`, `dossier_reference`, `motif_rejet`, `rejet_date` |
| `DE_CREATED` | `ACCOUNT_CREATED` | EMAIL | `user_id`, `email` |
| `DE_APPROVED` | `DOSSIER_APPROUVE` | EMAIL | `user_id`, `email`, `dossier_reference` |
| `DE_REJECTED` | `DOSSIER_REJETE` | BOTH | `user_id`, `email`, `phone`, `dossier_reference`, `motif_rejet`, `rejet_date` |

**Notes spécifiques :**
- Les événements `DI_REJECTED` et `DE_REJECTED` déclenchent une notification `DOSSIER_REJETE` de priorité `CRITICAL` via le canal `BOTH`. Inclure `phone` pour activer le SMS.
- Toujours fournir `dossier_reference` et `motif_rejet` pour permettre à l'utilisateur d'identifier son dossier et comprendre le motif.

**Exemple (rejet) :**

```json
{
  "event_id": "b2c3d4e5-0000-0000-0000-000000000002",
  "event": "DI_REJECTED",
  "payload": {
    "user_id": 205,
    "email": "importateur@exemple.com",
    "phone": "+24206XXXXXXX",
    "dossier_reference": "DI-2026-004521",
    "motif_rejet": "Documents justificatifs incomplets",
    "rejet_date": "2026-03-27"
  }
}
```

---

### 10.3 Microservice Transport (TI/TE)

**Rôle :** Publier les notifications liées aux documents de transport intérieur (TI) et extérieur (TE).

**Événements à publier :**

| Événement à publier | Mappé vers | Canal cible | Champs obligatoires du payload |
|---|---|---|---|
| `TI_CREATED` | `TRANSPORT_CREATED` | EMAIL | `user_id`, `email` |
| `TI_UPDATED` | `TRANSPORT_UPDATED` | EMAIL | `user_id`, `email` |
| `TE_CREATED` | `TRANSPORT_CREATED` | EMAIL | `user_id`, `email` |
| `TRANSPORT_VALIDATED` | `TRANSPORT_VALIDATED` | EMAIL | `user_id`, `email` |
| `TRANSPORT_REJECTED` | `DOSSIER_REJETE` | BOTH | `user_id`, `email`, `phone`, `dossier_reference`, `motif_rejet` |

**Notes spécifiques :**
- `TRANSPORT_REJECTED` est mappé sur `DOSSIER_REJETE` (canal `BOTH`, priorité `CRITICAL`) — inclure `phone` pour activer le SMS.
- Les événements `TI_MASTER_CREATED` et `TE_UPDATED` ne sont pas encore dans la table de mapping automatique. Utilisez l'événement CDC direct `TRANSPORT_CREATED` / `TRANSPORT_UPDATED` pour ces cas.

**Exemple (validation) :**

```json
{
  "event_id": "c3d4e5f6-0000-0000-0000-000000000003",
  "event": "TRANSPORT_VALIDATED",
  "payload": {
    "user_id": 310,
    "email": "transporteur@exemple.com"
  }
}
```

---

### 10.4 Microservice Assurance (AFI)

**Rôle :** Publier les notifications liées aux documents d'assurance (AFI).

**Événements à publier :**

| Événement à publier | Mappé vers | Canal cible | Champs obligatoires du payload |
|---|---|---|---|
| `AFI_CREATED` | `ASSURANCE_CREATED` | EMAIL | `user_id`, `email` |
| `AFI_APPROVED` | `ASSURANCE_APPROVED` | EMAIL | `user_id`, `email` |
| `AFI_REJECTED` | `DOSSIER_REJETE` | BOTH | `user_id`, `email`, `phone`, `dossier_reference`, `motif_rejet` |
| `AFI_EXPIRED` | `ASSURANCE_EXPIRED` | EMAIL | `user_id`, `email` |

**Notes spécifiques :**
- `AFI_REJECTED` est mappé sur `DOSSIER_REJETE` (canal `BOTH`, priorité `CRITICAL`) — inclure `phone` pour activer le SMS.
- `AFI_UPDATED` n'est pas dans la table de mapping automatique. Si nécessaire, utiliser directement un événement CDC approprié.

**Exemple (expiration) :**

```json
{
  "event_id": "d4e5f6a7-0000-0000-0000-000000000004",
  "event": "AFI_EXPIRED",
  "payload": {
    "user_id": 415,
    "email": "assure@exemple.com"
  }
}
```

---

### 10.5 Microservice Facturation

**Rôle :** Publier les notifications liées aux factures, paiements et remboursements.

**Événements à publier :**

| Événement à publier | Canal cible | Champs obligatoires du payload |
|---|---|---|
| `INVOICE_CREATED` | EMAIL | `user_id`, `email`, `payment_reference`, `amount` |
| `PAYMENT_SUCCESS` | BOTH | `user_id`, `email`, `phone`, `payment_reference`, `amount`, `service_name` |
| `PAYMENT_FAILED` | EMAIL | `user_id`, `email`, `payment_reference`, `amount` |
| `REFUND_PROCESSED` | EMAIL | `user_id`, `email`, `payment_reference`, `amount` |

**Notes spécifiques :**
- `PAYMENT_SUCCESS` utilise le canal `BOTH` (priorité `HIGH`) — inclure `phone` pour activer le SMS.
- `PAYMENT_INITIATED` n'est pas mappé automatiquement ; ne pas publier cet événement sauf si un template est configuré pour lui.
- Toujours inclure `payment_reference` et `amount` pour que les templates puissent afficher les détails du paiement.

**Exemple (paiement réussi) :**

```json
{
  "event_id": "e5f6a7b8-0000-0000-0000-000000000005",
  "event": "PAYMENT_SUCCESS",
  "payload": {
    "user_id": 520,
    "email": "payeur@exemple.com",
    "phone": "+24206XXXXXXX",
    "payment_reference": "PAY-2026-009876",
    "amount": "45000",
    "service_name": "Assurance AFI-2026-00312"
  }
}
```

---

## 11. Gestion des erreurs et Dead Letter Queue

### Comportement en cas d'échec

Le service de notifications applique une politique de retry automatique :

1. **Tentative initiale** — traitement immédiat du message.
2. **Retry 1** — après un délai court (backoff exponentiel).
3. **Retry 2** — après un délai plus long.
4. **Retry 3** — dernière tentative.
5. **Dead Letter** — si toutes les tentatives échouent, le message est déposé dans la file `notifications_dlq`.

### Dead Letter Queue (`notifications_dlq`)

Les messages dans `notifications_dlq` doivent être surveillés. Causes courantes :
- Template de notification manquant pour le type d'événement
- Payload invalide ou champs manquants
- Erreur transitoire du fournisseur d'e-mail ou SMS

**Votre microservice n'a pas besoin de gérer ces cas directement.** Le service de notifications prend en charge les retries. Assurez-vous simplement que le message initial est bien formé.

### Ce que vous devez gérer côté émetteur

- **Connexion RabbitMQ perdue** : implémenter une logique de reconnexion avec backoff dans votre code de publication.
- **Message non publié** : si la publication échoue, conserver le message dans un stockage local et le republier avec le **même `event_id`** lors de la prochaine tentative (idempotence).

---

## 12. Checklist d'intégration

Avant de déployer votre intégration, vérifiez les points suivants :

- [ ] Connexion RabbitMQ configurée avec l'URL `amqp://guest:guest@rabbitmq/`
- [ ] Les messages sont publiés dans la file `notifications` via l'exchange par défaut
- [ ] Chaque message contient un champ `event_id` UUID unique et stable
- [ ] Le champ `event` contient un type d'événement reconnu (CDC ou brut)
- [ ] Le payload contient `user_id` et `email` pour tous les événements
- [ ] Le champ `phone` est inclus pour tous les événements acheminés via le canal `BOTH`
- [ ] Les champs spécifiques à l'événement sont inclus quand disponibles (`payment_reference`, `reset_token`, etc.)
- [ ] Les messages sont marqués persistants (`delivery_mode=2`)
- [ ] La logique de retry côté émetteur réutilise le même `event_id` pour éviter les doublons
- [ ] Les scénarios de perte de connexion RabbitMQ sont gérés dans votre code

---

*Document maintenu par l'équipe Plateforme GUOT. Pour toute question, contacter l'équipe propriétaire du microservice de notifications.*
