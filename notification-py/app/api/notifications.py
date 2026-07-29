"""
Notification history API.

  GET /notifications        — list with optional filters + pagination
  GET /notifications/{id}   — single notification detail
"""
from typing import List, Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel

from ..infrastructure.database import get_db_session
from ..repositories.notification_repository import NotificationRepository
from .auth import require_api_key

router = APIRouter(prefix="/notifications", tags=["history"])


# ---------------------------------------------------------------------------
# Response schema
# ---------------------------------------------------------------------------

class NotificationOut(BaseModel):
    id: int
    user_id: int
    email: str
    phone: Optional[str]
    event_type: str
    message_code: str
    status: str
    message_content: Optional[str]
    error_message: Optional[str]
    retry_count: int
    created_at: Optional[str]
    sent_at: Optional[str]

    model_config = {"from_attributes": True}


def _serialize(n) -> NotificationOut:
    return NotificationOut(
        id=n.id,
        user_id=n.user_id,
        email=n.email,
        phone=n.phone,
        event_type=n.event_type,
        message_code=n.message_code,
        status=n.status.value if hasattr(n.status, "value") else str(n.status),
        message_content=n.message_content,
        error_message=n.error_message,
        retry_count=n.retry_count or 0,
        created_at=n.created_at.isoformat() if n.created_at else None,
        sent_at=n.sent_at.isoformat() if n.sent_at else None,
    )


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@router.get("", response_model=List[NotificationOut], dependencies=[Depends(require_api_key)])
def list_notifications(
    user_id:    Optional[int] = Query(default=None, description="Filtrer par utilisateur"),
    status:     Optional[str] = Query(default=None, description="pending | sent | failed"),
    event_type: Optional[str] = Query(default=None, description="Ex: PAYMENT_SUCCESS"),
    limit:      int           = Query(default=50, ge=1, le=200),
    offset:     int           = Query(default=0, ge=0),
):
    """
    Lister les notifications avec filtres optionnels.

    Exemples :
    - `/notifications?user_id=42`
    - `/notifications?status=failed`
    - `/notifications?event_type=PAYMENT_SUCCESS&limit=10`
    """
    db = get_db_session()
    try:
        repo = NotificationRepository(db)
        results = repo.list_all(
            user_id=user_id,
            status=status,
            event_type=event_type,
            limit=limit,
            offset=offset,
        )
        return [_serialize(n) for n in results]
    finally:
        db.close()


@router.get("/{notification_id}", response_model=NotificationOut, dependencies=[Depends(require_api_key)])
def get_notification(notification_id: int):
    """Récupérer le détail d'une notification par son ID."""
    db = get_db_session()
    try:
        repo = NotificationRepository(db)
        n = repo.get_by_id(notification_id)
        if not n:
            raise HTTPException(status_code=404, detail="Notification introuvable")
        return _serialize(n)
    finally:
        db.close()
