"""Prometheus metrics for live-chat ownership, failure detection and recovery (docs/session-handover.md)."""

from prometheus_client import Counter, Histogram

LIVE_CLAIMS = Counter(
    "engagehub_live_ownership_claims_total",
    "Customer connections asking to own a live conversation, by result (claimed, busy)",
    ["result"],
)
LIVE_HANDOVERS = Counter(
    "engagehub_live_handovers_total",
    "Live conversations taken over from another pod, by reason and outcome (started, completed, failed)",
    ["reason", "outcome"],
)
LIVE_STALE_REJECTIONS = Counter(
    "engagehub_live_stale_owner_rejections_total",
    "Writes refused because a newer owner generation exists, by action",
    ["action"],
)
LIVE_REPLAYED = Counter(
    "engagehub_live_replayed_messages_total", "Messages replayed to live-chat customers on connect or reconnect"
)
LIVE_OWNER_GAP = Histogram(
    "engagehub_live_owner_gap_seconds",
    "Before a handover: seconds from the previous owner's last heartbeat to the new claim "
    "(how long the conversation had no live owner)",
    ["reason"],
    buckets=(0.5, 1, 2, 5, 10, 15, 20, 30, 45, 60, 120, 300),
)
LIVE_RECOVERY = Histogram(
    "engagehub_live_recovery_seconds",
    "From a handover claim to handover_completed, replay included",
    buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10),
)
