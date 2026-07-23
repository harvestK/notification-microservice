"""
Template management API — CRUD + preview for SMS/email DB templates.

All routes require HTTP Basic Auth (same credentials as /admin).

  GET    /admin/templates               — list all templates
  GET    /admin/templates/{code}        — get one by code
  POST   /admin/templates               — create a new template
  PATCH  /admin/templates/{code}        — update template text
  DELETE /admin/templates/{code}        — delete a template
  POST   /admin/templates/{code}/preview — render template with sample vars
"""
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel

from ..config.settings import get_settings
from ..infrastructure.database import get_db_session
from ..repositories.message_repository import MessageRepository
from .admin import _require_auth  # shared Basic Auth dependency

router   = APIRouter(prefix="/admin/templates", tags=["templates"])
settings = get_settings()


# ---------------------------------------------------------------------------
# Schemas
# ---------------------------------------------------------------------------

class TemplateOut(BaseModel):
    id: int
    code: str
    message_text: str
    created_at: Optional[str]
    updated_at: Optional[str]


class TemplateCreate(BaseModel):
    code: str
    message_text: str


class TemplateUpdate(BaseModel):
    message_text: str


class PreviewRequest(BaseModel):
    variables: Dict[str, Any] = {}


class PreviewResponse(BaseModel):
    code: str
    rendered: str
    variables_used: Dict[str, Any]


def _serialize(m) -> TemplateOut:
    return TemplateOut(
        id=m.id,
        code=m.code,
        message_text=m.message_text,
        created_at=m.created_at.isoformat() if m.created_at else None,
        updated_at=m.updated_at.isoformat() if m.updated_at else None,
    )


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@router.get("", response_model=List[TemplateOut])
def list_templates(_: None = Depends(_require_auth)):
    """Lister tous les templates en base."""
    db = get_db_session()
    try:
        return [_serialize(m) for m in MessageRepository(db).get_all()]
    finally:
        db.close()


@router.get("/{code}", response_model=TemplateOut)
def get_template(code: str, _: None = Depends(_require_auth)):
    """Récupérer un template par son code (ex: ACCOUNT_CREATED_SMS)."""
    db = get_db_session()
    try:
        m = MessageRepository(db).get_by_code(code)
        if not m:
            raise HTTPException(status_code=404, detail=f"Template '{code}' introuvable")
        return _serialize(m)
    finally:
        db.close()


@router.post("", response_model=TemplateOut, status_code=status.HTTP_201_CREATED)
def create_template(body: TemplateCreate, _: None = Depends(_require_auth)):
    """Créer un nouveau template."""
    db = get_db_session()
    try:
        repo = MessageRepository(db)
        if repo.get_by_code(body.code):
            raise HTTPException(
                status_code=409,
                detail=f"Template '{body.code}' existe déjà — utilisez PATCH pour le modifier",
            )
        m = repo.create(code=body.code, message_text=body.message_text)
        if not m:
            raise HTTPException(status_code=500, detail="Échec de la création")
        return _serialize(m)
    finally:
        db.close()


@router.patch("/{code}", response_model=TemplateOut)
def update_template(code: str, body: TemplateUpdate, _: None = Depends(_require_auth)):
    """Modifier le texte d'un template existant."""
    db = get_db_session()
    try:
        repo = MessageRepository(db)
        m = repo.get_by_code(code)
        if not m:
            raise HTTPException(status_code=404, detail=f"Template '{code}' introuvable")
        updated = repo.update(m.id, message_text=body.message_text)
        if not updated:
            raise HTTPException(status_code=500, detail="Échec de la mise à jour")
        return _serialize(updated)
    finally:
        db.close()


@router.delete("/{code}", status_code=status.HTTP_204_NO_CONTENT)
def delete_template(code: str, _: None = Depends(_require_auth)):
    """Supprimer un template. Attention : irréversible."""
    db = get_db_session()
    try:
        repo = MessageRepository(db)
        m = repo.get_by_code(code)
        if not m:
            raise HTTPException(status_code=404, detail=f"Template '{code}' introuvable")
        repo.delete(m.id)
    finally:
        db.close()


@router.post("/{code}/preview", response_model=PreviewResponse)
def preview_template(
    code: str,
    body: PreviewRequest,
    _: None = Depends(_require_auth),
):
    """
    Rendre un template avec les variables fournies et retourner le résultat.
    Utile pour valider un template avant de le modifier en production.

    Exemple de body :
    {
      "variables": { "user_id": 42, "amount": "15 000 FCFA" }
    }
    """
    db = get_db_session()
    try:
        m = MessageRepository(db).get_by_code(code)
        if not m:
            raise HTTPException(status_code=404, detail=f"Template '{code}' introuvable")

        from jinja2 import Template, TemplateSyntaxError
        try:
            rendered = Template(m.message_text).render(**body.variables)
        except TemplateSyntaxError as exc:
            raise HTTPException(
                status_code=422,
                detail=f"Erreur de syntaxe Jinja2 : {exc}",
            )

        return PreviewResponse(
            code=code,
            rendered=rendered,
            variables_used=body.variables,
        )
    finally:
        db.close()
