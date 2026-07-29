"""
Utilities for the notification microservice.

This package contains utility modules:
- logging_config: Structured logging configuration
- metrics: Metrics collection utilities
"""

from .logging_config import setup_logging

__all__ = ["setup_logging"]
