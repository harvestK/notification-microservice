"""
FastAPI application entry point — thin launcher.

All HTTP routes  → app/api/health.py
All infrastructure → app/infrastructure/
This file is intentionally minimal.
"""
import logging

from fastapi import FastAPI

from .config.settings import get_settings
from .api.health import router as health_router
from .api.admin import router as admin_router
from .api.notifications import router as notifications_router
from .api.templates import router as templates_router

settings = get_settings()

logging.basicConfig(
    level=getattr(logging, settings.log_level),
    format=settings.log_format,
)
logger = logging.getLogger(__name__)

app = FastAPI(
    title=settings.app_name,
    version=settings.app_version,
    debug=settings.debug,
)

app.include_router(health_router)
app.include_router(admin_router)
app.include_router(notifications_router)
app.include_router(templates_router)
