import asyncio
from fastapi import FastAPI, Depends
from pydantic import BaseModel
import os
import logging

from .database import check_db_connection
from .config.settings import get_settings

# Configure logging
settings = get_settings()
logging.basicConfig(
    level=getattr(logging, settings.log_level),
    format=settings.log_format
)
logger = logging.getLogger(__name__)

app = FastAPI(
    title=settings.app_name,
    version=settings.app_version,
    debug=settings.debug
)

class HealthResponse(BaseModel):
    status: str
    service: str
    version: str
    database: str
    rabbitmq: str

@app.get("/health", response_model=HealthResponse)
async def health_check():
    """Health check endpoint"""
    # Check database connection
    db_status = "healthy" if check_db_connection() else "unhealthy"
    
    # TODO: Add RabbitMQ health check
    rabbitmq_status = "healthy"  # Will be implemented later
    
    return {
        "status": "healthy" if db_status == "healthy" and rabbitmq_status == "healthy" else "unhealthy",
        "service": settings.app_name,
        "version": settings.app_version,
        "database": db_status,
        "rabbitmq": rabbitmq_status
    }

@app.get("/")
async def root():
    """Root endpoint"""
    return {"message": f"{settings.app_name} - Worker Mode", "version": settings.app_version}

@app.get("/metrics")
async def metrics():
    """Basic metrics endpoint"""
    return {
        "service": settings.app_name,
        "mode": "worker",
        "version": settings.app_version,
        "status": "running"
    }