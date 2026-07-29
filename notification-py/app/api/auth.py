"""
API Key authentication dependency.

Usage:
    from .auth import require_api_key

    @router.get("/notifications")
    def list_notifications(_: None = Depends(require_api_key)):
        ...

The key is read from the X-API-Key request header and compared against
the API_KEY environment variable.  If API_KEY is not set, the endpoint
returns 503 (disabled by default — you must explicitly enable it).
"""
import secrets

from fastapi import Depends, HTTPException, status
from fastapi.security import APIKeyHeader

from ..config.settings import get_settings

_api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)


def require_api_key(api_key: str | None = Depends(_api_key_header)) -> None:
    """FastAPI dependency — raises 401/403/503 on auth failure."""
    settings = get_settings()

    if not settings.api_key:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="API key auth not enabled — set API_KEY env var.",
        )

    if not api_key:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing X-API-Key header.",
            headers={"WWW-Authenticate": "ApiKey"},
        )

    if not secrets.compare_digest(api_key, settings.api_key):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Invalid API key.",
        )
