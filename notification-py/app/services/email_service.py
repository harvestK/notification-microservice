"""
Backward-compatibility shim.

EmailService was the previous name for what is now EmailChannel (channels layer).
Any code still importing from here continues to work unchanged.

New code should import directly from app.channels.email_channel.
"""
from ..channels.email_channel import EmailChannel as EmailService  # noqa: F401

__all__ = ["EmailService"]
