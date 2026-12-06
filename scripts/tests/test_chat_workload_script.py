"""scripts/k8s/chat_workload.sh: syntax, usage, and the offline `validate` command (no cluster needed)."""

import shutil
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "k8s" / "chat_workload.sh"


def run(*args):
    return subprocess.run([str(SCRIPT), *args], capture_output=True, text=True, timeout=300)


def test_script_parses():
    assert subprocess.run(["bash", "-n", str(SCRIPT)]).returncode == 0


def test_without_a_command_it_prints_usage():
    result = run()
    assert result.returncode == 2 and "validate" in result.stdout and "verify-recovery" in result.stdout


def test_an_unknown_overlay_is_refused():
    result = run("apply", "staging")
    assert result.returncode != 0 and "unknown overlay" in result.stderr


@pytest.mark.skipif(shutil.which("kubectl") is None, reason="kubectl not installed")
def test_validate_renders_both_overlays_and_runs_the_static_checks():
    result = run("validate")
    assert result.returncode == 0, result.stdout + result.stderr
    assert "Render prod" in result.stdout and "Render kind" in result.stdout
    assert "gateway https://chat.example.com" in result.stdout and "gateway http://localhost:18080" in result.stdout
    assert " passed" in result.stdout
