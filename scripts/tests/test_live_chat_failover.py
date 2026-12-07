"""scripts/chaos/live_chat_failover.py: transcript checks, metrics parsing and fault-injection commands.

The recovery flow itself is tested against two in-process Chat Service pods in
services/chat-service/tests/test_chaos_recovery.py; these tests cover the script's own logic,
without Docker or Kubernetes.
"""

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "chaos"))
import live_chat_failover as demo  # noqa: E402


def frame(seq, message_id=None, kind="message"):
    return {"type": kind, "sequence_number": seq, "message_id": message_id or f"m{seq}"}


# Transcript


def test_merge_keeps_each_sequence_once_in_order_and_counts_resends():
    before = [frame(1), frame(2, kind="delivered"), frame(3), frame(4)]
    replay = [frame(3), frame(4), frame(5), frame(6)]  # 3 and 4 were delivered but not acknowledged
    shown, dropped = demo.merge_transcript(before + replay)
    assert [f["sequence_number"] for f in shown] == [1, 2, 3, 4, 5, 6] and dropped == 2
    assert demo.transcript_problems(shown, head_sequence=6) == []


def test_two_messages_with_one_sequence_number_are_a_failure():
    with pytest.raises(demo.DemoFailure, match="two different messages"):
        demo.merge_transcript([frame(3, "a"), frame(3, "b")])


def test_transcript_problems_reports_gaps_extras_and_repeated_ids():
    assert demo.transcript_problems([frame(1), frame(3)], head_sequence=3) == ["missing sequences [2]"]
    assert demo.transcript_problems([frame(1), frame(2)], head_sequence=1) == ["sequences beyond the head 1: [2]"]
    assert demo.transcript_problems([frame(1, "x"), frame(2, "x")], head_sequence=2) == ["a message_id appears twice"]
    assert demo.transcript_problems([frame(2), frame(1)], head_sequence=2) == ["out of order: [2, 1]"]


# Metrics


METRICS = """# HELP engagehub_live_handovers_total Live conversations taken over
# TYPE engagehub_live_handovers_total counter
engagehub_live_handovers_total{outcome="completed",reason="lease_expired"} 2.0
engagehub_live_handovers_created{outcome="completed",reason="lease_expired"} 1.7e+09
engagehub_live_ownership_claims_total{result="busy"} 3.0
engagehub_other_total 9.0
"""


def test_metric_totals_and_deltas():
    one = demo.metric_totals(METRICS)
    assert one == {
        'engagehub_live_handovers_total{outcome="completed",reason="lease_expired"}': 2.0,
        'engagehub_live_ownership_claims_total{result="busy"}': 3.0,
    }
    after = {**one, 'engagehub_live_ownership_claims_total{result="busy"}': 5.0}
    assert demo.metric_deltas(one, after) == {'engagehub_live_ownership_claims_total{result="busy"}': 2.0}


def test_queue_position():
    queue = {"waiting": [{"conversation_id": "a"}], "offers": [{"conversation_id": "b"}], "assigned": []}
    assert [demo.queue_position(queue, c) for c in ("a", "b", "c")] == ["waiting", "offers", None]


# Fault injection


class Recorder:
    def __init__(self, outputs=None):
        self.calls, self.outputs = [], outputs or {}

    def __call__(self, command, check=True, stdin=None):
        self.calls.append((command, stdin))
        for prefix, output in self.outputs.items():
            if " ".join(command).startswith(prefix):
                return output
        return ""


TARGET = demo.Target("engagehub-chat-service-1", "3f2a9c1d", ["engagehub_default"])


@pytest.mark.parametrize(
    ("mode", "inject", "heal"),
    [
        ("pause", [["docker", "pause", TARGET.name]], [["docker", "unpause", TARGET.name]]),
        ("partition", [["docker", "network", "disconnect", "engagehub_default", TARGET.name]],
         [["docker", "network", "connect", "engagehub_default", TARGET.name]]),
        ("kill", [["docker", "kill", TARGET.name]], [["docker", "start", TARGET.name]]),
        ("stop", [["docker", "stop", TARGET.name]], [["docker", "start", TARGET.name]]),
    ],
)  # fmt: skip
def test_compose_fault_commands(mode, inject, heal):
    faults = demo.ComposeFaults(mode, runner=Recorder())
    assert faults.inject_commands(TARGET) == inject and faults.heal_commands(TARGET) == heal
    assert faults.detects_by_lease[mode] is (mode != "stop")


def test_compose_targets_come_from_docker_inspect():
    networks = {"engagehub_default": {"Aliases": ["engagehub-chat-service-2", "chat-service"]}}
    inspect = json.dumps([{"Name": "/engagehub-chat-service-2", "Config": {"Hostname": "9b8c"},
                           "NetworkSettings": {"Networks": networks}}])  # fmt: skip
    runner = Recorder({"docker compose ps": "abc", "docker inspect": inspect})
    [target] = demo.ComposeFaults("pause", runner=runner).targets()
    assert target == demo.Target(
        "engagehub-chat-service-2", "9b8c", ["engagehub_default"],
        {"engagehub_default": ["engagehub-chat-service-2", "chat-service"]},
    )  # fmt: skip


def test_healing_a_partition_restores_the_dns_aliases():
    """Without --alias the gateway can no longer resolve "chat-service" to the healed replica."""
    target = demo.Target("engagehub-chat-service-1", "3f2a", ["engagehub_default"],
                         {"engagehub_default": ["engagehub-chat-service-1", "chat-service"]})  # fmt: skip
    assert demo.ComposeFaults("partition", runner=Recorder()).heal_commands(target) == [[
        "docker", "network", "connect", "--alias", "engagehub-chat-service-1", "--alias", "chat-service",
        "engagehub_default", "engagehub-chat-service-1",
    ]]  # fmt: skip


def test_kubernetes_isolation_applies_a_deny_all_policy_and_removes_it():
    runner = Recorder()
    faults = demo.KubernetesFaults("isolate", "engagehub", runner=runner)
    pod = demo.Target("chat-service-7d9f-x2", "chat-service-7d9f-x2")
    demo.apply(faults, faults.inject_commands(pod))
    (apply_cmd, policy), (label_cmd, _) = runner.calls
    assert apply_cmd == ["kubectl", "-n", "engagehub", "apply", "-f", "-"]
    assert label_cmd[-3:] == [pod.name, "engagehub.io/chaos=isolated", "--overwrite"]
    spec = json.loads(policy)["spec"]
    assert spec == {"podSelector": {"matchLabels": {"engagehub.io/chaos": "isolated"}},
                    "policyTypes": ["Ingress", "Egress"], "ingress": [], "egress": []}  # fmt: skip
    assert faults.heal_commands(pod) == [
        ["kubectl", "-n", "engagehub", "label", "pod", pod.name, "engagehub.io/chaos-"],
        ["kubectl", "-n", "engagehub", "delete", "networkpolicy", demo.ISOLATION_POLICY, "--ignore-not-found"],
    ]


def test_kubernetes_kill_and_stop_delete_the_pod():
    pod = demo.Target("chat-service-1", "chat-service-1")
    kill = demo.KubernetesFaults("kill", "ns", runner=Recorder())
    assert "--force" in kill.inject_commands(pod)[0] and kill.heal_commands(pod) == []
    stop = demo.KubernetesFaults("stop", "ns", runner=Recorder())
    assert stop.inject_commands(pod) == [["kubectl", "-n", "ns", "delete", "pod", "chat-service-1", "--wait=false"]]


def test_kubernetes_targets_are_running_chat_pods():
    pods = {"items": [{"metadata": {"name": "chat-a"}, "status": {"phase": "Running"}},
                      {"metadata": {"name": "chat-b"}, "status": {"phase": "Pending"}}]}  # fmt: skip
    faults = demo.KubernetesFaults("kill", "ns", runner=Recorder({"kubectl": json.dumps(pods)}))
    assert [t.pod for t in faults.targets()] == ["chat-a"]


def test_unsupported_modes_are_refused():
    with pytest.raises(demo.DemoFailure):
        demo.ComposeFaults("isolate")
    with pytest.raises(demo.DemoFailure):
        demo.KubernetesFaults("pause", "ns")


def test_default_mode_depends_on_the_platform():
    assert demo.parse_args([]).mode == "pause"
    assert demo.parse_args(["--platform", "kubernetes"]).mode == "kill"
    assert demo.parse_args(["--platform", "kubernetes", "--mode", "isolate"]).mode == "isolate"
