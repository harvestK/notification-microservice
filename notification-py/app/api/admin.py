"""
Admin trigger UI — manual notification dispatch (CDC requirement F26.2).

Routes:
  GET  /admin          — render the HTML form
  POST /admin/notify   — submit and display result

Security: HTTP Basic Auth. The endpoint returns 503 if ADMIN_PASSWORD is not
set in the environment, so it is blocked by default.
"""
import secrets
from typing import Optional

from fastapi import APIRouter, Depends, Form, HTTPException, status
from fastapi.responses import HTMLResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials

from ..config.settings import get_settings
from ..infrastructure.database import get_db_session
from ..repositories.notification_repository import NotificationRepository
from ..repositories.message_repository import MessageRepository
from ..services.notification_service import NotificationService

router   = APIRouter(prefix="/admin", tags=["admin"])
security = HTTPBasic()
settings = get_settings()

# ---------------------------------------------------------------------------
# Auth dependency
# ---------------------------------------------------------------------------

def _require_auth(credentials: HTTPBasicCredentials = Depends(security)):
    """Validate Basic Auth against ADMIN_USER / ADMIN_PASSWORD env vars."""
    if not settings.admin_password:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Admin UI not enabled — set ADMIN_USER and ADMIN_PASSWORD env vars.",
        )
    user_ok = secrets.compare_digest(
        credentials.username.encode(), settings.admin_user.encode()
    )
    pass_ok = secrets.compare_digest(
        credentials.password.encode(), settings.admin_password.encode()
    )
    if not (user_ok and pass_ok):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Incorrect credentials",
            headers={"WWW-Authenticate": "Basic"},
        )


# ---------------------------------------------------------------------------
# HTML template
# ---------------------------------------------------------------------------

def _render_page(result_css: str = "", result_block: str = "") -> str:
    return f"""<!DOCTYPE html>
<html lang="fr">
<head>
  <meta charset="UTF-8">
  <title>Admin — Notification manuelle</title>
  <style>
    body    {{ font-family: Arial, sans-serif; max-width: 560px; margin: 50px auto; padding: 20px; background: #f5f5f5; }}
    h1      {{ color: #333; }}
    label   {{ display: block; margin-top: 16px; font-weight: bold; font-size: 13px; color: #555; }}
    input, select, textarea {{
      width: 100%; padding: 9px 12px; margin-top: 5px; border: 1px solid #ccc;
      border-radius: 4px; font-size: 14px; box-sizing: border-box;
    }}
    button  {{ margin-top: 22px; background: #1e3c72; color: #fff; padding: 11px 28px;
               border: none; border-radius: 4px; font-size: 15px; cursor: pointer; }}
    button:hover {{ background: #2a5298; }}
    .warn   {{ background: #fff3cd; border-left: 4px solid #ffc107; padding: 10px 14px;
               color: #856404; margin-bottom: 20px; font-size: 13px; border-radius: 4px; }}
    {result_css}
  </style>
</head>
<body>
  <h1>📨 Notification manuelle</h1>
  <div class="warn">⚠️ Accès restreint — Cet outil envoie des emails/SMS réels.</div>
  {result_block}
  <form method="post" action="/admin/notify">
    <label>User ID *
      <input type="number" name="user_id" required min="1">
    </label>
    <label>Email *
      <input type="email" name="email" required>
    </label>
    <label>Téléphone (optionnel — pour SMS)
      <input type="tel" name="phone" placeholder="+242...">
    </label>
    <label>Type d'événement
      <select name="event_type">
        <option value="MANUAL_NOTIFICATION">MANUAL_NOTIFICATION</option>
        <option value="SYSTEM_ALERT">SYSTEM_ALERT</option>
        <option value="PAYMENT_FAILED">PAYMENT_FAILED</option>
        <option value="ACCOUNT_SUSPENDED">ACCOUNT_SUSPENDED</option>
      </select>
    </label>
    <label>Message *
      <textarea name="message" rows="4" required placeholder="Contenu de la notification..."></textarea>
    </label>
    <button type="submit">Envoyer la notification</button>
  </form>
</body>
</html>"""


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@router.get("", response_class=HTMLResponse)
async def admin_form(_: None = Depends(_require_auth)):
    """Render the manual notification form."""
    return HTMLResponse(content=_render_page())


@router.post("/notify", response_class=HTMLResponse)
async def admin_notify(
    user_id:    int            = Form(...),
    email:      str            = Form(...),
    message:    str            = Form(...),
    phone:      Optional[str]  = Form(default=None),
    event_type: str            = Form(default="MANUAL_NOTIFICATION"),
    _:          None           = Depends(_require_auth),
):
    """Submit a manual notification and display the result."""
    db = get_db_session()
    try:
        svc = NotificationService()
        svc.set_repositories(
            NotificationRepository(db),
            MessageRepository(db),
        )
        ok = await svc.send_manual_notification(
            user_id=user_id,
            email=email,
            message=message,
            phone=phone or None,
            event_type=event_type,
        )
    finally:
        db.close()

    if ok:
        css   = ".result { background:#d4edda; color:#155724; padding:12px 16px; border-radius:4px; margin-bottom:16px; }"
        block = f'<div class="result">✅ Notification envoyée avec succès à <strong>{email}</strong>.</div>'
    else:
        css   = ".result { background:#f8d7da; color:#721c24; padding:12px 16px; border-radius:4px; margin-bottom:16px; }"
        block = "<div class=\"result\">❌ Échec de l'envoi. Vérifiez les logs du service.</div>"

    return HTMLResponse(content=_render_page(result_css=css, result_block=block))
