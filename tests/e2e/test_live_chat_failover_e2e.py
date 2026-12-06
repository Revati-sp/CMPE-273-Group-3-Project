"""Live-chat failover on the real stack (scripts/chaos/live_chat_failover.py).

docker compose up -d --build
ENGAGEHUB_E2E=1 python -m pytest tests/e2e/test_live_chat_failover_e2e.py -v
"""

import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts" / "chaos"))
import live_chat_failover  # noqa: E402

pytestmark = [
    pytest.mark.e2e,
    pytest.mark.skipif(os.environ.get("ENGAGEHUB_E2E") != "1", reason="set ENGAGEHUB_E2E=1 with the stack running"),
]


@pytest.mark.parametrize("mode", ["pause", "stop"])
async def test_customer_recovers_on_a_healthy_instance(mode):
    report = await live_chat_failover.run(live_chat_failover.parse_args(["--mode", mode]))
    assert report["new_owner"] != report["failed_instance"]
    assert report["handover_reason"] == ("lease_expired" if mode == "pause" else "released")
    assert report["missing_sequences"] == [] and report["duplicate_messages_shown"] == 0
