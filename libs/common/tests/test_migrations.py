from pathlib import Path

import pytest
from engagehub_common.migrations import load

ROOT = Path(__file__).resolve().parents[3]


def test_migrations_load_in_version_order_with_stable_checksums(tmp_path):
    (tmp_path / "0002_second.sql").write_text("SELECT 2;")
    (tmp_path / "0001_first.sql").write_text("SELECT 1;")
    loaded = load(tmp_path)
    assert [(m.version, m.name) for m in loaded] == [("0001", "first"), ("0002", "second")]
    assert loaded[0].checksum == load(tmp_path)[0].checksum


@pytest.mark.parametrize("name", ["1_first.sql", "0001-first.sql", "0001_First.sql"])
def test_badly_named_files_are_refused(tmp_path, name):
    (tmp_path / name).write_text("SELECT 1;")
    with pytest.raises(ValueError, match="NNNN_name.sql"):
        load(tmp_path)


def test_duplicate_versions_are_refused(tmp_path):
    (tmp_path / "0001_a.sql").write_text("SELECT 1;")
    (tmp_path / "0001_b.sql").write_text("SELECT 1;")
    with pytest.raises(ValueError, match="two migrations"):
        load(tmp_path)


@pytest.mark.parametrize("service", ["chat-service", "human-agent-service"])
def test_services_ship_a_baseline_and_an_upgrade(service):
    versions = [m.version for m in load(ROOT / "services" / service / "migrations")]
    assert versions[:2] == ["0001", "0002"]
