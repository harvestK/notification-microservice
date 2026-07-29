"""
Health / operational endpoints.

  GET /         — service identification
  GET /health   — liveness + dependency probes (DB + RabbitMQ)
  GET /metrics  — basic operational counters
"""
import time
from datetime import timedelta

from fastapi import APIRouter
from fastapi.responses import HTMLResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, REGISTRY, generate_latest
from pydantic import BaseModel

from ..config.settings import get_settings
from ..infrastructure.database import check_db_connection
from ..infrastructure.rabbitmq import RabbitMQManager

router = APIRouter()
settings = get_settings()

# Singleton RabbitMQ manager used only for health probing
_rmq = RabbitMQManager(settings)

# Service start time for uptime calculation
_start_time: float = time.time()


# ---------------------------------------------------------------------------
# Response schemas
# ---------------------------------------------------------------------------

class HealthResponse(BaseModel):
    status:   str
    service:  str
    version:  str
    database: str
    rabbitmq: str


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@router.get("/", tags=["operational"])
async def root():
    """Service identification endpoint."""
    return {
        "message": f"{settings.app_name} — Worker Mode",
        "version": settings.app_version,
    }


@router.get("/health", response_model=HealthResponse, tags=["operational"])
async def health_check():
    """
    Liveness and dependency health check.

    Returns 200 with status="healthy" only when both PostgreSQL and
    RabbitMQ are reachable.  Each probe has a 3-second timeout so the
    endpoint itself never blocks for long.
    """
    db_ok  = check_db_connection()
    rmq_ok = await _rmq.is_healthy(timeout=3.0)

    db_status  = "healthy" if db_ok  else "unhealthy"
    rmq_status = "healthy" if rmq_ok else "unhealthy"
    overall    = "healthy" if (db_ok and rmq_ok) else "unhealthy"

    return {
        "status":   overall,
        "service":  settings.app_name,
        "version":  settings.app_version,
        "database": db_status,
        "rabbitmq": rmq_status,
    }


@router.get("/health/ui", response_class=HTMLResponse, tags=["operational"])
async def health_ui():
    """Human-readable status page with color-coded badges. Auto-refreshes every 30s."""
    db_ok  = check_db_connection()
    rmq_ok = await _rmq.is_healthy(timeout=3.0)

    overall   = "HEALTHY"   if (db_ok and rmq_ok) else "UNHEALTHY"
    ovr_color = "#28a745"   if (db_ok and rmq_ok) else "#dc3545"
    db_color  = "#28a745"   if db_ok  else "#dc3545"
    rmq_color = "#28a745"   if rmq_ok else "#dc3545"

    uptime_str = str(timedelta(seconds=int(time.time() - _start_time)))

    html = f"""<!DOCTYPE html>
<html lang="fr">
<head>
  <meta charset="UTF-8">
  <meta http-equiv="refresh" content="30">
  <title>Status — {settings.app_name}</title>
  <style>
    body  {{ font-family: Arial, sans-serif; max-width: 580px; margin: 50px auto; padding: 20px; background: #f5f5f5; }}
    h1   {{ color: #333; margin-bottom: 4px; }}
    p.sub {{ color: #888; font-size: 13px; margin-top: 0; }}
    .badge {{ display: inline-block; padding: 5px 14px; border-radius: 4px; color: #fff; font-weight: bold; font-size: 13px; }}
    table {{ width: 100%; border-collapse: collapse; background: #fff;
             box-shadow: 0 2px 8px rgba(0,0,0,0.08); border-radius: 8px; overflow: hidden; margin-top: 20px; }}
    th, td {{ padding: 14px 18px; text-align: left; border-bottom: 1px solid #eee; font-size: 14px; }}
    th {{ background: #f0f0f0; color: #666; font-size: 11px; text-transform: uppercase; letter-spacing: .05em; }}
    tr:last-child td {{ border-bottom: none; }}
    .footer {{ color: #bbb; font-size: 11px; text-align: center; margin-top: 18px; }}
  </style>
</head>
<body>
  <h1>{settings.app_name}</h1>
  <p class="sub">v{settings.app_version} &nbsp;·&nbsp;
    Statut global : <span class="badge" style="background:{ovr_color}">{overall}</span>
  </p>
  <table>
    <thead><tr><th>Composant</th><th>Statut</th></tr></thead>
    <tbody>
      <tr><td>PostgreSQL</td><td><span class="badge" style="background:{db_color}">{"HEALTHY" if db_ok else "UNHEALTHY"}</span></td></tr>
      <tr><td>RabbitMQ</td><td><span class="badge" style="background:{rmq_color}">{"HEALTHY" if rmq_ok else "UNHEALTHY"}</span></td></tr>
      <tr><td>Uptime</td><td>{uptime_str}</td></tr>
    </tbody>
  </table>
  <p class="footer">Actualisé automatiquement toutes les 30 secondes.</p>
</body>
</html>"""
    return HTMLResponse(content=html)


@router.get("/metrics", tags=["operational"])
async def metrics():
    """Prometheus metrics endpoint — scraped every 15 s by Prometheus."""
    return Response(
        content=generate_latest(REGISTRY),
        media_type=CONTENT_TYPE_LATEST,
    )
