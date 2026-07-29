"""
Events domain — all CDC / inter-microservice event knowledge in one place.

Contains:
  - EventType        : CDC notification events understood by this service.
  - MicroserviceEvent: Raw events emitted by the other GUOT microservices
                       (DI/DE, Transport, Assurance, Facturation, Auth).
  - EVENT_ROUTING    : event → (channel, priority) routing table.
  - EVENT_TEMPLATE_CODES : event → message template code mapping.
  - MICROSERVICE_EVENT_MAP : microservice event → CDC notification event +
                             payload extractor name.

Keeping these tables in the domain layer prevents business-routing logic
from leaking into services, consumers, or infrastructure.
"""

from enum import Enum
from typing import Dict, Tuple

from .notification import NotificationChannel, NotificationPriority


# ---------------------------------------------------------------------------
# CDC events — what this microservice knows how to deliver
# ---------------------------------------------------------------------------

class EventType(str, Enum):
    """All CDC notification event types supported by this microservice."""
    # F26.1 — Notifications automatiques et ciblées
    ACCOUNT_CREATED          = "ACCOUNT_CREATED"
    PAYMENT_SUCCESS          = "PAYMENT_SUCCESS"
    PASSWORD_RESET           = "PASSWORD_RESET"
    DOSSIER_APPROUVE         = "DOSSIER_APPROUVE"

    # F26.2 — Notifications à la demande
    MANUAL_NOTIFICATION      = "MANUAL_NOTIFICATION"

    # F30.1 / F30.2 — Notifications assistance
    ASSISTANCE_REQUEST       = "ASSISTANCE_REQUEST"
    ASSISTANCE_RESPONSE      = "ASSISTANCE_RESPONSE"

    # F31 — Communications interactives
    INTERACTIVE_MESSAGE      = "INTERACTIVE_MESSAGE"

    # Critical events
    DOSSIER_REJETE           = "DOSSIER_REJETE"
    SYSTEM_ALERT             = "SYSTEM_ALERT"
    SECURITY_INCIDENT        = "SECURITY_INCIDENT"
    PAYMENT_FAILED           = "PAYMENT_FAILED"
    ACCOUNT_SUSPENDED        = "ACCOUNT_SUSPENDED"

    # Transport events
    TRANSPORT_CREATED        = "TRANSPORT_CREATED"
    TRANSPORT_UPDATED        = "TRANSPORT_UPDATED"
    TRANSPORT_VALIDATED      = "TRANSPORT_VALIDATED"

    # Assurance events
    ASSURANCE_CREATED        = "ASSURANCE_CREATED"
    ASSURANCE_APPROVED       = "ASSURANCE_APPROVED"
    ASSURANCE_EXPIRED        = "ASSURANCE_EXPIRED"

    # Facturation events
    INVOICE_CREATED          = "INVOICE_CREATED"
    REFUND_PROCESSED         = "REFUND_PROCESSED"

    # Signatory
    SIGNATORY_ACTION_REQUIRED = "SIGNATORY_ACTION_REQUIRED"

    # Account management
    ACCOUNT_REACTIVATED      = "ACCOUNT_REACTIVATED"


# ---------------------------------------------------------------------------
# Raw events from the other GUOT microservices
# ---------------------------------------------------------------------------

class MicroserviceEvent(str, Enum):
    """Events emitted by the other SEG / GUOT microservices."""
    # DI/DE — Déclarations Import/Export
    DI_CREATED              = "DI_CREATED"
    DI_UPDATED              = "DI_UPDATED"
    DI_APPROVED             = "DI_APPROVED"
    DI_REJECTED             = "DI_REJECTED"
    DE_CREATED              = "DE_CREATED"
    DE_UPDATED              = "DE_UPDATED"
    DE_APPROVED             = "DE_APPROVED"
    DE_REJECTED             = "DE_REJECTED"

    # Transport — TI/TE
    TI_CREATED              = "TI_CREATED"
    TI_UPDATED              = "TI_UPDATED"
    TI_MASTER_CREATED       = "TI_MASTER_CREATED"
    TE_CREATED              = "TE_CREATED"
    TE_UPDATED              = "TE_UPDATED"
    TRANSPORT_VALIDATED     = "TRANSPORT_VALIDATED"
    TRANSPORT_REJECTED      = "TRANSPORT_REJECTED"

    # Assurance — AFI
    AFI_CREATED             = "AFI_CREATED"
    AFI_UPDATED             = "AFI_UPDATED"
    AFI_APPROVED            = "AFI_APPROVED"
    AFI_REJECTED            = "AFI_REJECTED"
    AFI_EXPIRED             = "AFI_EXPIRED"

    # Facturation — Paiements
    INVOICE_CREATED         = "INVOICE_CREATED"
    PAYMENT_INITIATED       = "PAYMENT_INITIATED"
    PAYMENT_SUCCESS         = "PAYMENT_SUCCESS"
    PAYMENT_FAILED          = "PAYMENT_FAILED"
    REFUND_PROCESSED        = "REFUND_PROCESSED"

    # Authentification — Utilisateurs
    USER_CREATED            = "USER_CREATED"
    USER_UPDATED            = "USER_UPDATED"
    USER_SUSPENDED          = "USER_SUSPENDED"
    USER_REACTIVATED        = "USER_REACTIVATED"
    PASSWORD_RESET_REQUESTED = "PASSWORD_RESET_REQUESTED"


# ---------------------------------------------------------------------------
# Routing table: CDC event → (channel, priority)
# Single source of truth — consumed by NotificationService
# ---------------------------------------------------------------------------

EVENT_ROUTING: Dict[str, Tuple[NotificationChannel, NotificationPriority]] = {
    # F26.1
    EventType.ACCOUNT_CREATED:           (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
    EventType.PAYMENT_SUCCESS:           (NotificationChannel.BOTH,  NotificationPriority.HIGH),
    EventType.PASSWORD_RESET:            (NotificationChannel.BOTH,  NotificationPriority.HIGH),
    EventType.DOSSIER_APPROUVE:          (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),

    # F26.2
    EventType.MANUAL_NOTIFICATION:       (NotificationChannel.EMAIL, NotificationPriority.LOW),

    # F30.x
    EventType.ASSISTANCE_REQUEST:        (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
    EventType.ASSISTANCE_RESPONSE:       (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),

    # F31
    EventType.INTERACTIVE_MESSAGE:       (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),

    # Critical
    EventType.DOSSIER_REJETE:            (NotificationChannel.BOTH,  NotificationPriority.CRITICAL),
    EventType.SYSTEM_ALERT:              (NotificationChannel.BOTH,  NotificationPriority.CRITICAL),
    EventType.SECURITY_INCIDENT:         (NotificationChannel.BOTH,  NotificationPriority.CRITICAL),
    EventType.PAYMENT_FAILED:            (NotificationChannel.EMAIL, NotificationPriority.HIGH),
    EventType.ACCOUNT_SUSPENDED:         (NotificationChannel.EMAIL, NotificationPriority.HIGH),

    # Transport
    EventType.TRANSPORT_CREATED:         (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
    EventType.TRANSPORT_UPDATED:         (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
    EventType.TRANSPORT_VALIDATED:       (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),

    # Assurance
    EventType.ASSURANCE_CREATED:         (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
    EventType.ASSURANCE_APPROVED:        (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
    EventType.ASSURANCE_EXPIRED:         (NotificationChannel.EMAIL, NotificationPriority.HIGH),

    # Facturation
    EventType.INVOICE_CREATED:           (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
    EventType.REFUND_PROCESSED:          (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),

    # Signatory
    EventType.SIGNATORY_ACTION_REQUIRED: (NotificationChannel.BOTH,  NotificationPriority.HIGH),

    # Account management
    EventType.ACCOUNT_REACTIVATED:       (NotificationChannel.EMAIL, NotificationPriority.MEDIUM),
}

# Default fallback when event not in table
_DEFAULT_ROUTING: Tuple[NotificationChannel, NotificationPriority] = (
    NotificationChannel.EMAIL,
    NotificationPriority.MEDIUM,
)


def get_event_routing(
    event: str,
) -> Tuple[NotificationChannel, NotificationPriority]:
    """Return (channel, priority) for a CDC event, with a safe default."""
    return EVENT_ROUTING.get(event, _DEFAULT_ROUTING)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# Template code table: CDC event → message template code
# ---------------------------------------------------------------------------

EVENT_TEMPLATE_CODES: Dict[str, str] = {
    EventType.ACCOUNT_CREATED:           "ACCOUNT_CREATED",
    EventType.PAYMENT_SUCCESS:           "PAYMENT_SUCCESS",
    EventType.PASSWORD_RESET:            "PASSWORD_RESET",
    EventType.DOSSIER_REJETE:            "DOSSIER_REJETE",
    EventType.DOSSIER_APPROUVE:          "DOSSIER_APPROUVE",
    EventType.ASSISTANCE_REQUEST:        "ASSISTANCE_REQUEST",
    EventType.ASSISTANCE_RESPONSE:       "ASSISTANCE_RESPONSE",
    EventType.INTERACTIVE_MESSAGE:       "INTERACTIVE_MESSAGE",
    EventType.SYSTEM_ALERT:              "SYSTEM_ALERT",
    EventType.SECURITY_INCIDENT:         "SECURITY_INCIDENT",
    EventType.TRANSPORT_CREATED:         "TRANSPORT_CREATED",
    EventType.TRANSPORT_UPDATED:         "TRANSPORT_UPDATED",
    EventType.TRANSPORT_VALIDATED:       "TRANSPORT_VALIDATED",
    EventType.ASSURANCE_CREATED:         "ASSURANCE_CREATED",
    EventType.ASSURANCE_APPROVED:        "ASSURANCE_APPROVED",
    EventType.ASSURANCE_EXPIRED:         "ASSURANCE_EXPIRED",
    EventType.INVOICE_CREATED:           "INVOICE_CREATED",
    EventType.PAYMENT_FAILED:            "PAYMENT_FAILED",
    EventType.REFUND_PROCESSED:          "REFUND_PROCESSED",
    EventType.ACCOUNT_SUSPENDED:         "ACCOUNT_SUSPENDED",
    EventType.ACCOUNT_REACTIVATED:       "ACCOUNT_REACTIVATED",
    EventType.SIGNATORY_ACTION_REQUIRED: "SIGNATORY_ACTION_REQUIRED",
    # SMS variants
    "ACCOUNT_CREATED_SMS":               "ACCOUNT_CREATED_SMS",
    "PAYMENT_SUCCESS_SMS":               "PAYMENT_SUCCESS_SMS",
    "PASSWORD_RESET_SMS":                "PASSWORD_RESET_SMS",
    "ASSISTANCE_SMS":                    "ASSISTANCE_SMS",
    "ALERT_DOSSIER":                     "ALERT_DOSSIER",
}

_DEFAULT_TEMPLATE = "ACCOUNT_CREATED"


def get_template_code(event: str) -> str:
    """Return message template code for a CDC event."""
    return EVENT_TEMPLATE_CODES.get(event, _DEFAULT_TEMPLATE)


# ---------------------------------------------------------------------------
# Microservice event → CDC notification mapping
# Tuple: (cdc_event, payload_extractor_name)
# The extractor name maps to a method on IntegrationService.
# ---------------------------------------------------------------------------

MICROSERVICE_EVENT_MAP: Dict[str, Tuple[str, str]] = {
    MicroserviceEvent.DI_CREATED:               ("ACCOUNT_CREATED",  "extract_user_from_di_de"),
    MicroserviceEvent.DI_APPROVED:              ("DOSSIER_APPROUVE", "extract_user_from_di_de"),
    MicroserviceEvent.DI_REJECTED:              ("DOSSIER_REJETE",   "extract_rejection_details"),
    MicroserviceEvent.DE_CREATED:               ("ACCOUNT_CREATED",  "extract_user_from_di_de"),
    MicroserviceEvent.DE_APPROVED:              ("DOSSIER_APPROUVE", "extract_user_from_di_de"),
    MicroserviceEvent.DE_REJECTED:              ("DOSSIER_REJETE",   "extract_rejection_details"),

    MicroserviceEvent.TI_CREATED:               ("TRANSPORT_CREATED",   "extract_user_from_transport"),
    MicroserviceEvent.TI_UPDATED:               ("TRANSPORT_UPDATED",   "extract_user_from_transport"),
    MicroserviceEvent.TE_CREATED:               ("TRANSPORT_CREATED",   "extract_user_from_transport"),
    MicroserviceEvent.TRANSPORT_VALIDATED:      ("TRANSPORT_VALIDATED", "extract_user_from_transport"),
    MicroserviceEvent.TRANSPORT_REJECTED:       ("DOSSIER_REJETE",      "extract_rejection_details"),

    MicroserviceEvent.AFI_CREATED:              ("ASSURANCE_CREATED",  "extract_user_from_assurance"),
    MicroserviceEvent.AFI_APPROVED:             ("ASSURANCE_APPROVED", "extract_user_from_assurance"),
    MicroserviceEvent.AFI_REJECTED:             ("DOSSIER_REJETE",     "extract_rejection_details"),
    MicroserviceEvent.AFI_EXPIRED:              ("ASSURANCE_EXPIRED",  "extract_user_from_assurance"),

    MicroserviceEvent.INVOICE_CREATED:          ("INVOICE_CREATED",   "extract_user_from_facturation"),
    MicroserviceEvent.PAYMENT_SUCCESS:          ("PAYMENT_SUCCESS",   "extract_payment_details"),
    MicroserviceEvent.PAYMENT_FAILED:           ("PAYMENT_FAILED",    "extract_payment_details"),
    MicroserviceEvent.REFUND_PROCESSED:         ("REFUND_PROCESSED",  "extract_payment_details"),

    MicroserviceEvent.USER_CREATED:             ("ACCOUNT_CREATED",   "extract_user_from_auth"),
    MicroserviceEvent.USER_SUSPENDED:           ("ACCOUNT_SUSPENDED", "extract_user_from_auth"),
    MicroserviceEvent.USER_REACTIVATED:         ("ACCOUNT_REACTIVATED", "extract_user_from_auth"),
    MicroserviceEvent.PASSWORD_RESET_REQUESTED: ("PASSWORD_RESET",    "extract_user_from_auth"),
}
