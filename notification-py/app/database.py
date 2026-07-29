"""
Backward-compatibility shim.

All ORM models (app/models/*.py) import `Base` from this module via:
    from ..database import Base

This shim re-exports everything from the canonical location so those
imports continue to work without modifying every model file.

New code should import directly from app.infrastructure.database.
"""
from .infrastructure.database import (  # noqa: F401
    engine,
    SessionLocal,
    Base,
    get_db_session,
    get_db,
    init_db,
    check_db_connection,
)

__all__ = [
    "engine",
    "SessionLocal",
    "Base",
    "get_db_session",
    "get_db",
    "init_db",
    "check_db_connection",
]
