"""Chat Service Kubernetes workload: probes, termination timing, rolling update and configuration.

Renders deploy/k8s (production) and deploy/k8s/overlays/kind (local) offline with
`kubectl kustomize` and checks them against each other and against the code: probe paths are
real routes, every configured key is a real setting, and the termination timeline fits inside
the grace period. This checks structure and timing; it does not run a cluster
(scripts/k8s/chat_workload.sh does that, against a cluster you operate).
"""

import re
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml
from engagehub_common.config import ServiceSettings

ROOT = Path(__file__).resolve().parents[3]
K8S = ROOT / "deploy" / "k8s"
DOCKERFILE = ROOT / "services" / "chat-service" / "Dockerfile"


def render(path: Path) -> dict:
    if shutil.which("kubectl") is None:
        pytest.skip("kubectl not installed")
    secret = K8S / "base" / "secret.env"
    created = not secret.exists()
    if created:
        secret.write_text((K8S / "base" / "secret.env.example").read_text())
    try:
        out = subprocess.run(["kubectl", "kustomize", str(path)], check=True, capture_output=True, text=True).stdout
    finally:
        if created:
            secret.unlink()
    return {(d["kind"], d["metadata"]["name"]): d for d in yaml.safe_load_all(out) if d}


@pytest.fixture(scope="module")
def prod():
    return render(K8S)


@pytest.fixture(scope="module")
def kind():
    return render(K8S / "overlays" / "kind")


def deployment(resources):
    return resources[("Deployment", "chat-service")]


def container(resources):
    return deployment(resources)["spec"]["template"]["spec"]["containers"][0]


def chat_config(resources):
    return resources[("ConfigMap", "chat-service-config")]["data"]


def probe_window(probe) -> int:
    return probe.get("periodSeconds", 10) * probe.get("failureThreshold", 3)


def prestop_sleep(resources) -> int:
    command = " ".join(container(resources)["lifecycle"]["preStop"]["exec"]["command"])
    return int(re.search(r"sleep (\d+)", command).group(1))


def uvicorn_graceful_timeout() -> int:
    return int(re.search(r'"--timeout-graceful-shutdown", "(\d+)"', DOCKERFILE.read_text()).group(1))


# Deployment, Service, PodDisruptionBudget


@pytest.mark.parametrize("overlay", ["prod", "kind"])
def test_two_or_more_replicas_behind_a_service_without_sticky_sessions(overlay, request):
    resources = request.getfixturevalue(overlay)
    spec = deployment(resources)["spec"]
    labels = spec["template"]["metadata"]["labels"]
    assert spec["replicas"] >= 2
    assert spec["selector"]["matchLabels"].items() <= labels.items()
    service = resources[("Service", "chat-service")]["spec"]
    assert service["selector"].items() <= labels.items() and "sessionAffinity" not in service
    ports = {p["name"] for p in container(resources)["ports"]}
    assert {p["targetPort"] for p in service["ports"]} <= ports


def test_disruption_budget_keeps_one_replica_and_still_allows_a_drain(prod):
    replicas = deployment(prod)["spec"]["replicas"]
    pdb = prod[("PodDisruptionBudget", "chat-service")]["spec"]
    labels = deployment(prod)["spec"]["template"]["metadata"]["labels"]
    assert 1 <= pdb["minAvailable"] < replicas  # a node drain can evict one pod at a time
    assert pdb["selector"]["matchLabels"].items() <= labels.items()
    assert pdb["unhealthyPodEvictionPolicy"] == "AlwaysAllow"


def test_resources_are_requested_and_limited(prod):
    resources = container(prod)["resources"]

    def cpu(value):
        return float(value[:-1]) / 1000 if str(value).endswith("m") else float(value)

    def mem(value):
        return int(value[:-2]) * {"Mi": 1, "Gi": 1024}[value[-2:]]

    assert cpu(resources["requests"]["cpu"]) <= cpu(resources["limits"]["cpu"])
    assert mem(resources["requests"]["memory"]) <= mem(resources["limits"]["memory"])


def test_runs_as_non_root_with_a_read_only_root_filesystem(prod):
    pod = deployment(prod)["spec"]["template"]["spec"]
    assert pod["securityContext"]["runAsNonRoot"] is True
    assert container(prod)["securityContext"]["readOnlyRootFilesystem"] is True
    assert pod["automountServiceAccountToken"] is False


# Probes


def test_probe_paths_are_real_routes_on_the_named_port(prod):
    from app.main import create_app
    from engagehub_common.testing import memory_runtime

    paths = {getattr(route, "path", None) for route in create_app(runtime=memory_runtime("chat-service")).routes}
    chat = container(prod)
    for probe in ("startupProbe", "livenessProbe", "readinessProbe"):
        assert chat[probe]["httpGet"]["path"] in paths, probe
        assert chat[probe]["httpGet"]["port"] == "http"
    assert chat["readinessProbe"]["httpGet"]["path"] == "/ready"  # fails while draining
    assert chat["livenessProbe"]["httpGet"]["path"] == "/health"  # does not: a draining pod is alive


def test_startup_probe_gives_slow_starts_time_before_liveness_applies(prod):
    chat = container(prod)
    # Connecting to Kafka, Redis and PostgreSQL and creating tables can take a while.
    assert probe_window(chat["startupProbe"]) >= 120
    assert probe_window(chat["livenessProbe"]) >= 20  # a short pause is not a restart


# Termination: stop new sessions, drain, persist, hand off


def test_termination_timeline_fits_in_the_grace_period(prod, kind):
    for resources in (prod, kind):
        pod = deployment(resources)["spec"]["template"]["spec"]
        sleep = prestop_sleep(resources)
        readiness = container(resources)["readinessProbe"]
        drain_grace = float(chat_config(resources)["LIVE_DRAIN_GRACE_SECONDS"])
        # The pod is out of the Service endpoints before the preStop pause ends ...
        assert probe_window(readiness) <= sleep
        # ... and live sessions are handed off (after the drain grace) before SIGTERM.
        assert drain_grace + 2 <= sleep
        # The whole sequence, plus uvicorn's own graceful shutdown, ends before SIGKILL.
        assert sleep + uvicorn_graceful_timeout() + 5 <= pod["terminationGracePeriodSeconds"]


def test_prestop_drains_through_the_local_endpoint(prod):
    command = " ".join(container(prod)["lifecycle"]["preStop"]["exec"]["command"])
    assert "http://127.0.0.1:8000/internal/drain" in command and "method='POST'" in command


def test_ownership_lease_outlives_a_rolling_update_step(prod):
    data = chat_config(prod)
    lease = float(data["LIVE_OWNER_LEASE_SECONDS"])
    renew = min(float(data["LIVE_HEARTBEAT_SECONDS"]), lease / 3)
    assert lease >= 3 * renew  # two renewals can be missed before another pod may claim
    # A drained pod releases its leases, so a rolling update never waits for one to expire.
    assert float(data["LIVE_DRAIN_GRACE_SECONDS"]) < lease


# Rolling update


def rolling_update_steps(replicas: int, surge: int) -> list[tuple[int, int]]:
    """(old, new) ready pods through a rollout with maxUnavailable 0: up to ``surge`` new pods
    start and become ready, then as many old pods are terminated, until none is left."""
    old, new, steps = replicas, 0, []
    while new < replicas:
        new += min(surge, replicas - new)
        steps.append((old, new))
        old -= old + new - replicas
        steps.append((old, new))
    return steps


def test_rolling_update_never_drops_below_the_desired_replicas(prod):
    spec = deployment(prod)["spec"]
    strategy = spec["strategy"]
    assert strategy["type"] == "RollingUpdate"
    surge, unavailable = strategy["rollingUpdate"]["maxSurge"], strategy["rollingUpdate"]["maxUnavailable"]
    assert unavailable == 0 and surge >= 1
    steps = rolling_update_steps(spec["replicas"], surge)
    assert steps[-1] == (0, spec["replicas"])
    assert all(old + new >= spec["replicas"] for old, new in steps)
    assert spec["minReadySeconds"] > 0 and spec["progressDeadlineSeconds"] >= 120


# Configuration and secrets


def test_kafka_redis_postgres_and_gateway_come_from_config_and_secrets(prod):
    chat = container(prod)
    env = {e["name"]: e for e in chat["env"]}
    for name in ("KAFKA_BOOTSTRAP_SERVERS", "REDIS_MODE", "REDIS_NODES", "POSTGRES_HOST", "SESSION_GRPC_TARGET"):
        ref = env[name]["valueFrom"]["configMapKeyRef"]
        assert ref["key"] in prod[("ConfigMap", ref["name"])]["data"], name
    gateway = env["PUBLIC_GATEWAY_URL"]["valueFrom"]["configMapKeyRef"]
    assert prod[("ConfigMap", gateway["name"])]["data"][gateway["key"]].startswith("https://")
    for name in ("JWT_SECRET", "POSTGRES_USER", "POSTGRES_PASSWORD"):
        ref = env[name]["valueFrom"]["secretKeyRef"]
        assert ref["name"] == "engagehub-secrets" and ref["key"] in prod[("Secret", ref["name"])]["data"]
    names = [e["name"] for e in chat["env"]]
    for var in re.findall(r"\$\((\w+)\)", env["DATABASE_URL"]["value"]):
        assert names.index(var) < names.index("DATABASE_URL")


def test_every_chat_setting_is_a_real_setting(prod, kind):
    fields = {name.upper() for name in ServiceSettings.model_fields}
    for resources in (prod, kind):
        assert set(chat_config(resources)) <= fields


def test_no_real_credentials_are_committed():
    example = (K8S / "base" / "secret.env.example").read_text()
    values = dict(line.split("=", 1) for line in example.splitlines() if line and not line.startswith("#"))
    assert all("replace" in v or v == "engagehub" for v in values.values())
    tracked = subprocess.run(["git", "ls-files", "deploy/k8s"], cwd=ROOT, capture_output=True, text=True).stdout
    assert "secret.env\n" not in tracked.replace("secret.env.example", "")


def test_kind_differs_from_production_only_where_intended(prod, kind):
    production, local = chat_config(prod), chat_config(kind)
    assert production["ENABLE_DEV_ENDPOINTS"] == "false" and local["ENABLE_DEV_ENDPOINTS"] == "true"
    assert local["PUBLIC_GATEWAY_URL"] == "http://localhost:18080"
    changed = {k for k in production if production[k] != local.get(k)}
    assert changed == {"ENABLE_DEV_ENDPOINTS", "PUBLIC_GATEWAY_URL", "LIVE_DRAIN_GRACE_SECONDS"}
    assert deployment(kind)["spec"]["template"]["spec"] == deployment(prod)["spec"]["template"]["spec"]
