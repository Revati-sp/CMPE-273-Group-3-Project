"""/supervisor/*: the supervisor console's read API (gateway /api/supervisor/*)."""

import httpx
from engagehub_common.testing import auth_headers

pytest_plugins = ("tests.test_queue",)

from tests.test_queue import ALICE, BOB, handoff, set_status, wait_for  # noqa: E402

SUPERVISOR = auth_headers(subject="admin-acme-supervisor", role="admin", name="Support Supervisor")


def test_supervisor_endpoints_are_for_supervisors_only(client):
    for path in ("human-agents", "queue", "virtual-agents", "conversations", "metrics"):
        assert client.get(f"/supervisor/{path}", headers=ALICE).status_code == 403, path
        assert client.get(f"/supervisor/{path}", headers=SUPERVISOR).status_code == 200, path


def test_human_agents_show_counts_and_whether_everyone_is_busy(client):
    set_status(client, ALICE, "available")
    set_status(client, BOB, "unavailable")
    body = client.get("/supervisor/human-agents", headers=SUPERVISOR).json()
    assert [a["name"] for a in body["agents"]] == ["Alice Morgan", "Bob Reyes"]  # assignment order
    assert body["counts"]["available"] == 1 and body["counts"]["unavailable"] == 1
    assert body["all_busy"] is False and body["none_available"] is False


def test_queue_summary_answers_is_it_empty_and_how_long_the_wait_is(client):
    assert client.get("/supervisor/queue", headers=SUPERVISOR).json()["summary"]["empty"] is True
    handoff(client, intent="unknown")
    wait_for(lambda: client.get("/supervisor/queue", headers=SUPERVISOR).json()["summary"]["waiting"] == 1)
    body = client.get("/supervisor/queue", headers=SUPERVISOR).json()
    assert body["summary"]["empty"] is False and body["entries"][0]["position"] == 1
    assert body["entries"][0]["waiting_seconds"] >= 0


def test_conversations_carry_their_queue_state(client):
    handoff(client, intent="unknown")
    wait_for(lambda: client.get("/supervisor/queue", headers=SUPERVISOR).json()["entries"])
    rows = {c["id"]: c for c in client.get("/supervisor/conversations", headers=SUPERVISOR).json()["conversations"]}
    assert rows["c1"]["queue"]["status"] == "waiting" and rows["c1"]["queue"]["position"] == 1
    assert rows["c9"]["queue"] is None


def test_metrics_combine_every_area(client):
    set_status(client, ALICE, "available")
    body = client.get("/supervisor/metrics", headers=SUPERVISOR).json()
    assert body["human_agents"]["counts"]["available"] == 1
    assert body["queue"]["empty"] is True
    assert body["virtual_agents"]["online"] == 7 and body["virtual_agents"]["total"] == 8
    assert body["virtual_agents"]["failing"] == ["billing"] and body["virtual_agents"]["escalations"] == 1
    assert body["session_recovery"]["handovers"]["total"] == 2


def test_an_unreachable_service_marks_its_section_unavailable(client):
    def down(request):
        raise httpx.ConnectError("down")

    client.app.state.http = httpx.AsyncClient(transport=httpx.MockTransport(down))
    body = client.get("/supervisor/metrics", headers=SUPERVISOR).json()
    assert body["virtual_agents"] == {"available": False, "error": "ConnectError"}
    assert body["session_recovery"]["available"] is False
    assert body["human_agents"]["counts"]  # local data is still there
    assert client.get("/supervisor/virtual-agents", headers=SUPERVISOR).json()["available"] is False
