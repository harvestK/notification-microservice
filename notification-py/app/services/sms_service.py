"""
Backward-compatibility shim.

SMSService was the previous name for what is now SMSChannel (channels layer).
Any code still importing from here continues to work unchanged.

New code should import directly from app.channels.sms_channel.
"""
from ..channels.sms_channel import SMSChannel as SMSService  # noqa: F401

__all__ = ["SMSService"]
