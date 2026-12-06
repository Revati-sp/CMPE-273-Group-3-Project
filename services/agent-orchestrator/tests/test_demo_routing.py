import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]


def test_demo_script_prints_each_example():
    completed = subprocess.run(
        [sys.executable, str(ROOT / "scripts" / "demo_agent_routing.py")],
        check=True,
        capture_output=True,
        text=True,
    )
    output = completed.stdout
    expected = {
        "Where is my order?": ("intent: order", "agent: order_tracking", "topic: chat.agent-tasks.order_tracking"),
        "Can I return this?": ("intent: returns", "agent: returns_refunds", "topic: chat.agent-tasks.returns_refunds"),
        "Why was I charged twice?": ("intent: billing", "agent: billing", "escalated (billing_dispute)"),
        "My device is broken.": (
            "intent: technical",
            "agent: technical_support",
            "topic: chat.agent-tasks.technical_support",
        ),
        "I want a human.": ("agent: supervisor", "topic: chat.escalations", "escalated (customer_request)"),
        "What are your hours?": ("intent: faq", "agent: faq", "topic: chat.agent-tasks.faq"),
        "zzzz qqqq": ("intent: unknown", "agent: supervisor", "topic: chat.agent-tasks.supervisor"),
    }
    for question, parts in expected.items():
        assert f"question: {question}" in output
        for part in parts:
            assert part in output
