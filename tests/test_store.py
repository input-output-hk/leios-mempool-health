"""The ``lmh`` store against a real PostgreSQL.

The fixture starts a throwaway cluster with ``initdb``/``pg_ctl`` (on ``PATH`` in the
dev shell), or uses ``LMH_TEST_DSN``. It cannot run as root, so in the development
container these tests are *skipped*, which counts as unexecuted (design/AGENTS.md section 6):
run them on the host with ``nix develop -c python3 -m pytest tests/test_store.py``.
"""

import json
import os
import shutil
import subprocess
import tempfile
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from builders import HOST

from local_mempool_health import store
from local_mempool_health.evidence import Evidence
from local_mempool_health.observations import parse
from local_mempool_health.stock import stock_before

psycopg = pytest.importorskip("psycopg")
from psycopg.rows import dict_row  # noqa: E402

A, B, C = ("a" * 64, "b" * 64, "c" * 64)
T0 = 1_765_000_000 * 10**9


@pytest.fixture(scope="session")
def dsn() -> Iterator[str]:
    if "LMH_TEST_DSN" in os.environ:
        yield os.environ["LMH_TEST_DSN"]
        return
    if os.geteuid() == 0 or not shutil.which("initdb"):
        pytest.skip("No PostgreSQL: initdb cannot run as root (set LMH_TEST_DSN)")
    root = Path(tempfile.mkdtemp(prefix="lmhpg"))
    data = root / "data"
    subprocess.run(
        ["initdb", "-D", str(data), "-U", "postgres", "--auth=trust"],
        check=True,
        capture_output=True,
    )
    opts = f"-k {root} -c listen_addresses='' -c fsync=off"
    subprocess.run(
        ["pg_ctl", "-D", str(data), "-o", opts, "-l", str(root / "log"), "-w", "start"],
        check=True,
        capture_output=True,
    )
    try:
        yield f"host={root} user=postgres dbname=postgres"
    finally:
        subprocess.run(["pg_ctl", "-D", str(data), "-m", "fast", "stop"], capture_output=True)
        shutil.rmtree(root, ignore_errors=True)


@pytest.fixture
def conn(dsn: str) -> Iterator[Any]:
    with psycopg.connect(dsn, row_factory=dict_row, autocommit=True) as c:
        c.execute("DROP SCHEMA IF EXISTS lmh CASCADE")
        store.migrate(c, dict(host=HOST))
        yield c


def at(t: int) -> str:
    s, frac = divmod(t, 10**9)
    return datetime.fromtimestamp(s, UTC).strftime("%Y-%m-%dT%H:%M:%S") + f".{frac:09d}Z"


def added(t: int, txid: str, n: int) -> dict[str, Any]:
    return dict(
        at=at(t),
        host=HOST,
        ns="Mempool.AddedTx",
        thread="1",
        data=dict(
            kind="TraceMempoolAddedTx", tx=dict(txIdFull=txid), mempoolSize=dict(numTxs=n, bytes=1)
        ),
    )


def removed(t: int, txids: list[str], n: int) -> dict[str, Any]:
    return dict(
        at=at(t),
        host=HOST,
        ns="Mempool.RemoveTxs",
        thread="1",
        data=dict(
            kind="TraceMempoolRemoveTxs",
            txs=[dict(tx=dict(txIdFull=x)) for x in txids],
            mempoolSize=dict(numTxs=n, bytes=0),
        ),
    )


def tracer_bytes(events: list[dict[str, Any]]) -> bytes:
    """The tracer's framing: a newline *before* each object, none after the last."""
    return b"".join(b"\n" + json.dumps(e).encode() for e in events)


EVENTS = [
    removed(T0, [], 0),  # the zero-occupancy anchor
    added(T0 + 1, A, 1),
    added(T0 + 2, B, 2),
    removed(T0 + 3, [A], 1),
    added(T0 + 4, C, 2),
]


def test_migrate_refuses_another_binding(conn: Any) -> None:
    store.migrate(conn, dict(host=HOST))  # idempotent
    with pytest.raises(ValueError, match="another binding"):
        store.migrate(conn, dict(host="elsewhere"))


def test_ingest_is_incremental_and_idempotent(conn: Any, tmp_path: Path) -> None:
    raw = tracer_bytes(EVENTS)
    path = tmp_path / "node-2026-12-08T00-00-00.json"
    # An object still being written stays pending.
    cut = raw.rindex(b"\n") + 10
    path.write_bytes(raw[:cut])
    r = store.ingest_file(conn, path, HOST, sealed=False)
    assert r["bytes"] == raw.rindex(b"\n") + 1
    path.write_bytes(raw)
    store.ingest_file(conn, path, HOST, sealed=False)
    # The final object has no trailing newline yet is complete: consumed.
    offset = conn.execute("SELECT offset_bytes FROM lmh.source").fetchone()["offset_bytes"]
    assert offset == len(raw)
    # Re-running changes nothing.
    assert store.ingest_file(conn, path, HOST, sealed=True)["bytes"] == 0
    admissions = conn.execute("SELECT txid, ns FROM lmh.first_admission ORDER BY txid").fetchall()
    assert [(r["txid"], r["ns"]) for r in admissions] == [(A, T0 + 1), (B, T0 + 2), (C, T0 + 4)]
    assert conn.execute("SELECT count(*) AS n FROM lmh.mutation").fetchone()["n"] == 5


def test_append_without_separator_is_an_error(conn: Any, tmp_path: Path) -> None:
    path = tmp_path / "node-a.json"
    path.write_bytes(tracer_bytes(EVENTS[:1]))
    store.ingest_file(conn, path, HOST, sealed=False)
    path.write_bytes(tracer_bytes(EVENTS[:1]) + json.dumps(EVENTS[1]).encode())
    with pytest.raises(ValueError, match="record separator"):
        store.ingest_file(conn, path, HOST, sealed=False)


def test_rewritten_or_truncated_file_is_an_error(conn: Any, tmp_path: Path) -> None:
    path = tmp_path / "node-a.json"
    path.write_bytes(tracer_bytes(EVENTS))
    store.ingest_file(conn, path, HOST, sealed=False)
    path.write_bytes(tracer_bytes(EVENTS[:2]))
    with pytest.raises(ValueError, match="truncated"):
        store.ingest_file(conn, path, HOST, sealed=False)
    path.write_bytes(tracer_bytes(list(reversed(EVENTS))))
    with pytest.raises(ValueError, match="rewritten"):
        store.ingest_file(conn, path, HOST, sealed=False)


def test_rejected_mempool_line_breaks_stock_continuity(conn: Any, tmp_path: Path) -> None:
    bad = added(T0 + 5, "short", 3)
    path = tmp_path / "node-a.json"
    path.write_bytes(tracer_bytes([*EVENTS, bad]))
    store.ingest_file(conn, path, HOST, sealed=True)
    rows = conn.execute("SELECT namespace, reason FROM lmh.rejection").fetchall()
    assert [r["namespace"] for r in rows] == ["Mempool.AddedTx"]
    before = store.stocks_before(conn, [T0 + 5, T0 + 6], True)
    assert before[T0 + 5].qualified and set(before[T0 + 5].resident) == {B, C}
    assert not before[T0 + 6].qualified  # the lost admission is never assumed away
    assert store.rejections_between(conn, T0, T0 + 10) == {"Mempool.AddedTx": 1}


def test_wrong_host_stops_ingest(conn: Any, tmp_path: Path) -> None:
    path = tmp_path / "node-a.json"
    path.write_bytes(tracer_bytes([dict(EVENTS[0], host="other")]))
    with pytest.raises(ValueError, match="host"):
        store.ingest_file(conn, path, HOST, sealed=True)


def test_stock_matches_the_in_memory_sweep_across_a_checkpoint(conn: Any, tmp_path: Path) -> None:
    path = tmp_path / "node-a.json"
    path.write_bytes(tracer_bytes(EVENTS))
    store.ingest_file(conn, path, HOST, sealed=True)
    observations = [parse(json.dumps(e), HOST) for e in EVENTS]
    mutations = [(0, i, o) for i, o in enumerate(observations) if o is not None]
    cutoffs = [T0 + 2, T0 + 4, T0 + 9]
    expected = {t: stock_before(mutations, t, True) for t in cutoffs}
    assert store.stocks_before(conn, cutoffs, True) == expected
    store.advance_checkpoint(conn, T0 + 2, True)
    assert conn.execute("SELECT count(*) AS n FROM lmh.mutation").fetchone()["n"] == 3
    assert store.stocks_before(conn, cutoffs, True) == expected
    with pytest.raises(store.RecoveryRequired):
        store.stocks_before(conn, [T0 + 1], True)


def test_evidence_matches_the_in_memory_form(conn: Any, tmp_path: Path) -> None:
    from builders import block

    from local_mempool_health.resources import TxResources

    path = tmp_path / "node-a.json"
    path.write_bytes(tracer_bytes(EVENTS))
    store.ingest_file(conn, path, HOST, sealed=True)
    expected = Evidence.from_observations(
        o for o in (parse(json.dumps(e), HOST) for e in EVENTS) if o is not None
    )
    b = block(members=(TxResources(A), TxResources(C)))
    got = store.evidence_for(conn, [b])
    assert got.first_admission == {A: T0 + 1, C: T0 + 4}
    assert {k: expected.first_admission[k] for k in (A, C)} == got.first_admission
    assert got.unresolved_fetch_references() == 0


def test_prune_keeps_the_active_and_unfinished_files(conn: Any, tmp_path: Path) -> None:
    old = tmp_path / "node-1.json"
    unfinished = tmp_path / "node-2.json"
    active = tmp_path / "node-3.json"
    old.write_bytes(tracer_bytes(EVENTS[:2]))
    unfinished.write_bytes(tracer_bytes(EVENTS[2:3]))
    active.write_bytes(tracer_bytes(EVENTS[3:]))
    store.ingest_file(conn, old, HOST, sealed=True)
    assert store.prune_files(conn, tmp_path, 2**62) == ["node-1.json"]
    assert unfinished.exists() and active.exists()


def big_chunk() -> store.Chunk:
    """An RB receipt and an adoption far over btree's 2704-byte row limit."""
    from builders import H

    from local_mempool_health.evidence import Adoption

    chunk = store.Chunk()
    ids = tuple(f"{i:064x}" for i in range(300))
    chunk.evidence.rb_receipts[H] = [(T0, ids), (T0, ids), (T0 + 1, ids[:1])]
    headers = tuple(f"{i:064x}" for i in range(100))
    a = Adoption(T0, H, "ChainDB.AddBlockEvent.AddedToCurrentChain", headers, None)
    chunk.evidence.adoptions[H] = [a, a]
    return chunk


def test_large_receipts_and_adoptions_are_stored_once(conn: Any) -> None:
    from builders import block

    for _ in range(2):  # a replay adds nothing
        with conn.transaction():
            store.flush(conn, "node-a.json", big_chunk())
    got = store.evidence_for(conn, [block()])
    expected = big_chunk().evidence
    assert got.rb_receipts == {k: v[1:] for k, v in expected.rb_receipts.items()}
    assert got.adoptions == {k: v[:1] for k, v in expected.adoptions.items()}


def test_version_1_store_is_upgraded_in_place(conn: Any) -> None:
    from builders import block

    conn.execute("DROP SCHEMA lmh CASCADE")
    conn.execute(
        """
        CREATE SCHEMA lmh;
        CREATE TABLE lmh.binding (id int PRIMARY KEY CHECK (id = 1), value jsonb NOT NULL);
        CREATE TABLE lmh.rb_receipt (rb text, ns bigint, txids text[], PRIMARY KEY (rb, ns, txids));
        CREATE TABLE lmh.adoption (
          hash text, ns bigint, value jsonb, PRIMARY KEY (hash, ns, value));
        """
    )
    conn.execute(
        "INSERT INTO lmh.binding VALUES (1, %s)", (json.dumps(dict(host=HOST, schema_version=1)),)
    )
    small = store.Chunk()
    small.evidence.rb_receipts = {block().rb_hash: [(T0, (A,))]}
    conn.execute("INSERT INTO lmh.rb_receipt VALUES (%s, %s, %s)", (block().rb_hash, T0, [A]))
    store.migrate(conn, dict(host=HOST))
    binding = conn.execute("SELECT value FROM lmh.binding").fetchone()["value"]
    assert binding == dict(host=HOST, schema_version=store.SCHEMA_VERSION)
    with conn.transaction():
        store.flush(conn, "node-a.json", small)  # the upgraded row deduplicates it
        store.flush(conn, "node-a.json", big_chunk())
    got = store.evidence_for(conn, [block()]).rb_receipts[block().rb_hash]
    expected = {(T0, (A,)), *big_chunk().evidence.rb_receipts[block().rb_hash]}
    assert len(got) == len(expected) == 3 and set(got) == expected
    store.migrate(conn, dict(host=HOST))  # idempotent


def test_caught_up_means_the_budget_was_not_exhausted(conn: Any, tmp_path: Path) -> None:
    raw = tracer_bytes(EVENTS)
    # The tracer is mid-write: a fresh, incomplete object stays as backlog.
    (tmp_path / "node-1.json").write_bytes(raw + b'\n{"at":')
    r = store.ingest_directory(conn, tmp_path, HOST, budget_bytes=len(raw) - 1)
    assert not r["caught_up"]
    r = store.ingest_directory(conn, tmp_path, HOST)
    assert r["caught_up"] and r["backlog_bytes"] > 0
