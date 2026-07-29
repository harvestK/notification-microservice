"""
Prometheus metrics — centralised registry.

All metrics are defined here and imported wherever needed.
"""
from prometheus_client import Counter, Gauge, Histogram

# ── Counters ──────────────────────────────────────────────────────────────────

channel_delivery_total = Counter(
    "channel_delivery_total",
    "Delivery attempts per channel, event type, and outcome.",
    ["channel", "event_type", "status"],   # channel: email|sms  status: success|failure
)

notifications_processed_total = Counter(
    "notifications_processed_total",
    "Total notifications processed, labelled by event type and outcome.",
    ["event_type", "status"],   # status: success | retry | dlq | invalid_json
)

# ── Histograms ─────────────────────────────────────────────────────────────────

notification_processing_duration_seconds = Histogram(
    "notification_processing_duration_seconds",
    "End-to-end processing time per notification (seconds).",
    ["event_type"],
    buckets=[0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0],
)

# ── Gauges ─────────────────────────────────────────────────────────────────────

active_consumers = Gauge(
    "notification_active_consumers",
    "Number of consumer coroutines currently running.",
)
