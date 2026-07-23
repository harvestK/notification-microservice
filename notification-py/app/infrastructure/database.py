"""
Infrastructure — database engine, session factory, and helpers.

This is the single source of truth for SQLAlchemy setup.
All ORM models import `Base` from here (via the backward-compat shim
at app/database.py which re-exports everything from this module).
"""
import logging

from sqlalchemy import create_engine, text
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker, Session

from ..config.settings import get_settings

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Engine setup
# ---------------------------------------------------------------------------

settings = get_settings()

engine = create_engine(
    settings.database_url,
    pool_pre_ping=True,
    pool_recycle=300,
    echo=settings.database_echo,
)

SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)

# Shared declarative base — all ORM models inherit from this
Base = declarative_base()

# ---------------------------------------------------------------------------
# Session helpers
# ---------------------------------------------------------------------------

def get_db_session() -> Session:
    """
    Return a bare database session for use outside a request context
    (e.g. the RabbitMQ worker).

    Caller is responsible for calling session.close() when done.
    """
    return SessionLocal()


def get_db():
    """
    FastAPI dependency — yield a session and close it after the request.

    Usage:
        @app.get("/")
        def route(db: Session = Depends(get_db)):
            ...
    """
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

# ---------------------------------------------------------------------------
# Admin helpers
# ---------------------------------------------------------------------------

def init_db() -> None:
    """Create all tables whose models have been imported (for dev / tests)."""
    try:
        Base.metadata.create_all(bind=engine)
        logger.info("Database tables created successfully")
    except Exception as exc:
        logger.error("Error creating database tables: %s", exc)
        raise


def check_db_connection() -> bool:
    """Probe the database with a trivial query. Returns True on success."""
    try:
        db = SessionLocal()
        db.execute(text("SELECT 1"))
        db.close()
        logger.info("Database connection OK")
        return True
    except Exception as exc:
        logger.error("Database connection failed: %s", exc)
        return False
