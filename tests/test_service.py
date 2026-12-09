"""Service pieces that need no database: configuration, the slot grid, quality labels."""

import json
from pathlib import Path

import pytest

from local_mempool_health import service
from local_mempool_health.service import HOUR, NS, Chain, Config


def test_config_defaults_and_flags() -> None:
    c = Config.from_env({})
    assert (c.log_dir, c.www_dir, c.host, c.retention_hours) == (
        Path("/logs"),
        Path("/www"),
        "lmh-relay",
        24,
    )
    assert c.qualified_node and c.capture_qualified and not c.once
    assert not Config.from_env({"LMH_QUALIFIED_NODE": "false"}).qualified_node
    with pytest.raises(ValueError, match="Boolean"):
        Config.from_env({"LMH_ONCE": "maybe"})


def test_slots_of_an_hour(tmp_path: Path) -> None:
    g = tmp_path / "shelley-genesis.json"
    g.write_text(json.dumps(dict(systemStart="2026-12-03T00:00:00Z", slotLength=1)))
    chain = Chain.from_genesis(g)
    assert chain.slot_ms == 1000
    # Hour 2 of the chain: slots 7200..10799 start inside it.
    assert chain.slots(chain.system_start_ns + 2 * HOUR) == (7200, 10799)
    assert chain.slot_ns(7200) == chain.system_start_ns + 2 * HOUR
    # An hour that starts mid-slot (0.2 s slots would not; 3 s slots do).
    g.write_text(json.dumps(dict(systemStart="2026-12-03T00:00:00Z", slotLength=7)))
    chain = Chain.from_genesis(g)
    low, high = chain.slots(chain.system_start_ns + HOUR)
    assert chain.slot_ns(low) >= chain.system_start_ns + HOUR > chain.slot_ns(low - 1)
    assert chain.slot_ns(high) < chain.system_start_ns + 2 * HOUR <= chain.slot_ns(high + 1)


def test_quality_labels() -> None:
    base = dict(canonical_blocks=3, receipt_missing=0, stock_unknown=0, resource_unknown=0)
    assert service.quality(base) == "conditional"
    assert service.quality(dict(base, stock_unknown=1)) == "partial"
    assert service.quality(dict(base, canonical_blocks=0)) == "no_blocks"


def test_empty_hour_draws_a_placeholder(tmp_path: Path) -> None:
    chain = Chain(0, 1000)
    png = service.draw([], chain, 5 * HOUR, "no_blocks")
    assert png.startswith(b"\x89PNG")
    assert service.utc_hour(5 * HOUR + 59 * 60 * NS) == "1970-01-01T05"


def test_repeated_failures_exit_so_podman_restarts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A dead connection fails every tick; the analyzer must not loop on it forever."""
    g = tmp_path / "shelley-genesis.json"
    g.write_text(json.dumps(dict(systemStart="2026-12-03T00:00:00Z", slotLength=1)))
    closed = []

    class Dead:
        def execute(self, *_: object) -> None:
            return None

        def close(self) -> None:
            closed.append(self)

    def lost(*_: object) -> None:
        raise OSError("server closed the connection unexpectedly")

    monkeypatch.setattr(service, "connect", lambda c: Dead())
    monkeypatch.setattr(service.store, "migrate", lambda *_: None)
    monkeypatch.setattr(service.store, "ingest_directory", lost)
    monkeypatch.setattr(service.time, "sleep", lambda _: None)
    c = Config.from_env(
        {"LMH_SHELLEY_GENESIS": str(g), "LMH_WWW_DIR": str(tmp_path), "LMH_LOG_DIR": str(tmp_path)}
    )
    with pytest.raises(SystemExit) as exit_:
        service.run(c)
    assert exit_.value.code == 1
    assert len(closed) == 2
    status = json.loads((tmp_path / "status.json").read_text())
    assert status["consecutive_errors"] == service.MAX_CONSECUTIVE_ERRORS
    assert "server closed" in status["error"]
