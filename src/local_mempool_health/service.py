"""The analyzer: one serial loop of ingest -> hourly calculation -> publication.

Run as ``python3 -m local_mempool_health.service``; configuration comes from the
environment (:class:`Config`). Each tick:

1. ingests a bounded amount of new trace data into the ``lmh`` schema;
2. once ingest has caught up, computes at most one due UTC hour and publishes it;
3. hourly, deletes trace files ingested more than ``retention`` ago and folds old
   stock mutations into the checkpoint;
4. writes ``status.json``.

Hour scheduling keeps B-0054's behavior (decision 7): an hour is due 45 minutes after
it ends, newest unpublished first; a published hour is recomputed when evidence dated
inside it arrives late, and every 6 hours while it is within the recompute window.
Outside that window (the stock checkpoint has moved past it) an hour is frozen.

Publication, in ``www``: ``hours/<YYYY-MM-DDTHH>.png`` and ``.json`` (the compact
figure input plus coverage counts), ``latest.png``, ``index.html`` and
``status.json``. Partial hours are published and labeled as such.
"""

import json
import os
import signal
import sys
import time
import traceback
from collections import Counter
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from html import escape
from pathlib import Path
from typing import Any

from . import compact as compact_mod
from . import dbsync, store
from .calculation import BlockResult, Settings, calculate
from .resources import TxResources

NS = 10**9
HOUR = 3600 * NS
DELAY = 2700 * NS
VERIFY_INTERVAL = 6 * HOUR
RECOMPUTE_WINDOW = 24 * HOUR
CHECKPOINT_LAG = 26 * HOUR
ABANDON_AFTER = 48 * HOUR
PAGE_RETENTION = 28 * 24 * HOUR
MAX_HOUR_BLOCKS = 1024
TICK_BUDGET = 256 * 2**20
#: Consecutive failed ticks (about 30 s apart) before the analyzer exits so that Podman
#: restarts it with fresh connections, e.g. after PostgreSQL restarted.
MAX_CONSECUTIVE_ERRORS = 20


def _flag(value: str) -> bool:
    if value.lower() in ("1", "true", "yes"):
        return True
    if value.lower() in ("0", "false", "no"):
        return False
    raise ValueError("Boolean setting expected: " + value)


@dataclass(frozen=True)
class Config:
    """Every setting, with its environment variable and default."""

    log_dir: Path  # LMH_LOG_DIR=/logs: the tracer's output directory
    www_dir: Path  # LMH_WWW_DIR=/www: published files
    host: str  # LMH_HOST=lmh-relay: the observer's "host" field in the traces
    genesis: Path  # LMH_SHELLEY_GENESIS: systemStart and slotLength come from here
    pg_host: str  # LMH_PG_HOST=localhost
    pg_port: int  # LMH_PG_PORT=5432
    pg_database: str  # LMH_PG_DATABASE=dbsync: db-sync's database; the store is schema lmh
    pg_user: str  # LMH_PG_USER=postgres
    pg_password_file: Path  # LMH_PG_PASSWORD_FILE=/secrets/password
    retention_hours: int  # LMH_RETENTION_HOURS=24: keep ingested trace files this long
    #: LMH_QUALIFIED_NODE=true: the node build carries the qualified logging patches.
    qualified_node: bool
    #: LMH_CAPTURE_QUALIFIED=true: assume no unlogged mempool events (as B-0054 did).
    capture_qualified: bool
    once: bool  # LMH_ONCE=false: one tick, then exit (tests and manual runs)

    @classmethod
    def from_env(cls, env: Mapping[str, str] = os.environ) -> "Config":
        def get(name: str, default: str) -> str:
            return env.get(name, default)

        return cls(
            log_dir=Path(get("LMH_LOG_DIR", "/logs")),
            www_dir=Path(get("LMH_WWW_DIR", "/www")),
            host=get("LMH_HOST", "lmh-relay"),
            genesis=Path(get("LMH_SHELLEY_GENESIS", "/config/shelley-genesis.json")),
            pg_host=get("LMH_PG_HOST", "localhost"),
            pg_port=int(get("LMH_PG_PORT", "5432")),
            pg_database=get("LMH_PG_DATABASE", "dbsync"),
            pg_user=get("LMH_PG_USER", "postgres"),
            pg_password_file=Path(get("LMH_PG_PASSWORD_FILE", "/secrets/password")),
            retention_hours=int(get("LMH_RETENTION_HOURS", "24")),
            qualified_node=_flag(get("LMH_QUALIFIED_NODE", "true")),
            capture_qualified=_flag(get("LMH_CAPTURE_QUALIFIED", "true")),
            once=_flag(get("LMH_ONCE", "false")),
        )


@dataclass(frozen=True)
class Chain:
    system_start_ns: int
    slot_ms: int

    @classmethod
    def from_genesis(cls, path: Path) -> "Chain":
        g = json.loads(path.read_text())
        start = datetime.strptime(g["systemStart"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)
        slot = g["slotLength"]
        slot_ms = round(slot * 1000)
        if slot_ms <= 0 or abs(slot * 1000 - slot_ms) > 1e-9:
            raise ValueError("Unsupported slot length")
        return cls(int(start.timestamp()) * NS, slot_ms)

    def slots(self, start_ns: int) -> tuple[int, int]:
        """The first and last slot whose start lies in ``[start, start + 1 h)``."""
        step = self.slot_ms * 10**6
        low = -((self.system_start_ns - start_ns) // step)  # ceiling
        high = -((self.system_start_ns - start_ns - HOUR) // step) - 1
        return max(low, 0), high

    def slot_ns(self, slot: int) -> int:
        return self.system_start_ns + slot * self.slot_ms * 10**6


def connect(c: Config) -> Any:
    import psycopg
    from psycopg.rows import dict_row

    return psycopg.connect(
        host=c.pg_host,
        port=c.pg_port,
        dbname=c.pg_database,
        user=c.pg_user,
        password=c.pg_password_file.read_text().strip(),
        row_factory=dict_row,
        autocommit=True,
        application_name="lmh-analyzer",
    )


def utc_hour(ns: int) -> str:
    return datetime.fromtimestamp(ns // NS, UTC).strftime("%Y-%m-%dT%H")


def write_atomic(path: Path, raw: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name("." + path.name + ".part")
    with tmp.open("wb") as f:
        f.write(raw)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


# Hours ---------------------------------------------------------------------------------


def discover(app: Any, now: int) -> None:
    """Add every due hour since the first full hour of ingested evidence."""
    row = app.execute("SELECT first_ns FROM lmh.meta").fetchone()
    if row["first_ns"] is None:
        return
    first = (row["first_ns"] // HOUR + 1) * HOUR
    last = (now - DELAY) // HOUR * HOUR - HOUR
    first = max(first, last - ABANDON_AFTER)
    if first > last:
        return
    app.execute(
        "INSERT INTO lmh.hour (start_ns, state) SELECT s, 'pending'"
        " FROM generate_series(%s::bigint, %s::bigint, %s::bigint) s ON CONFLICT DO NOTHING",
        (first, last, HOUR),
    )


def requeue(app: Any, now: int, last_verify: int) -> int:
    """Queue corrections for late evidence and periodic verification. Returns the new
    verification time."""
    meta = app.execute("SELECT late_floor FROM lmh.meta").fetchone()
    cp = app.execute("SELECT cutoff FROM lmh.checkpoint").fetchone()
    floor = cp["cutoff"] if cp else -1
    if meta["late_floor"] is not None:
        app.execute(
            "UPDATE lmh.hour SET state = 'pending', reason = 'correction', retry_ns = 0"
            " WHERE published_ns IS NOT NULL AND start_ns + %s > %s AND start_ns >= %s",
            (HOUR, meta["late_floor"], floor),
        )
        app.execute("UPDATE lmh.meta SET late_floor = NULL")
    if now - last_verify >= VERIFY_INTERVAL:
        app.execute(
            "UPDATE lmh.hour SET state = 'pending', reason = 'verification', retry_ns = 0"
            " WHERE published_ns IS NOT NULL AND start_ns >= %s AND start_ns >= %s"
            " AND state <> 'pending'",
            (now - RECOMPUTE_WINDOW, floor),
        )
        return now
    return last_verify


def select(app: Any, now: int) -> dict[str, Any] | None:
    """Newest unpublished hour first, then the oldest-published correction."""
    return app.execute(  # type: ignore[no-any-return]
        "SELECT * FROM lmh.hour WHERE start_ns + %s <= %s AND retry_ns <= %s"
        " AND state IN ('pending', 'failed')"
        " ORDER BY (published_ns IS NULL) DESC,"
        " CASE WHEN published_ns IS NULL THEN -start_ns ELSE published_ns END LIMIT 1",
        (HOUR + DELAY, now, now),
    ).fetchone()


def mark(app: Any, start: int, state: str, reason: str | None, now: int, retry: bool) -> None:
    row = app.execute("SELECT attempts FROM lmh.hour WHERE start_ns = %s", (start,)).fetchone()
    attempts = row["attempts"] + int(retry)
    wait = (60, 300, 900, 3600)[min(max(attempts - 1, 0), 3)] * NS if retry else 0
    app.execute(
        "UPDATE lmh.hour SET state = %s, reason = %s, attempts = %s, retry_ns = %s"
        " WHERE start_ns = %s",
        (state, reason, attempts, now + wait, start),
    )


# Calculation ---------------------------------------------------------------------------


def coverage(results: list[BlockResult]) -> dict[str, Any]:
    reasons = Counter(r.additions_unknown_reason or "known" for r in results)
    return dict(
        canonical_blocks=len(results),
        receipt_missing=sum(r.local_rb_receipt_ns is None for r in results),
        stock_unknown=sum(not r.stock.qualified for r in results),
        resource_unknown=sum(
            any(r.actual[k] is None or r.additions[k] is None for k in ("signed_bytes",))
            for r in results
        ),
        preparation_unknown=sum(r.groups["unknown"]["count"].known_sum for r in results),
        unresolved_fetch_references=max(
            (r.unresolved_fetch_references for r in results), default=0
        ),
        count_ceiling_undefined=sum(r.top["count"] is None for r in results),
        additions_unknown_reason=dict(sorted(reasons.items())),
    )


def compute(
    app: Any, db: Any, chain: Chain, c: Config, start: int
) -> tuple[list[BlockResult], dict[str, Any]] | None:
    """Results for the canonical blocks of one hour, or ``None`` if db-sync lags."""
    low, high = chain.slots(start)
    settings = Settings(chain.slot_ms, c.qualified_node, c.capture_qualified)
    with dbsync.reading(db) as reader:
        tip = reader.tip()
        if chain.slot_ns(tip["slot_no"]) < start + HOUR:
            return None
        snap = reader.snapshot(low, high, MAX_HOUR_BLOCKS)
        with app.transaction():
            evidence = store.evidence_for(app, snap.blocks)
            cutoffs: dict[str, int | None] = {}
            for b in snap.blocks:
                receipts = [t for t, _ in evidence.rb_receipts.get(b.rb_hash, [])]
                cutoffs[b.rb_hash] = min(receipts, default=None)
            stocks = store.stocks_before(
                app, [t for t in cutoffs.values() if t is not None], c.capture_qualified
            )
        cache: dict[str, TxResources | None] = {}
        results = []
        for b in snap.blocks:
            cutoff = cutoffs[b.rb_hash]
            stock = None if cutoff is None else stocks[cutoff]
            own = {m.txid: m for m in b.members}
            resources: dict[str, TxResources] = {}
            if stock is not None:
                wanted = [t for t in stock.resident if t not in own and t not in cache]
                found = reader.resources(wanted)
                for t in wanted:
                    cache[t] = found.get(t)
                for t in stock.resident:
                    r = own.get(t) or cache.get(t)
                    if r is not None:
                        resources[t] = r
            results.append(calculate(b, evidence, stock, resources, settings))
    if [r.rb_hash for r in results] != [b.rb_hash for b in snap.blocks]:
        raise ValueError("Canonical denominator mismatch")
    counts = coverage(results)
    counts["rejected_lines"] = store.rejections_between(app, start, start + HOUR)
    counts["db_sync_tip"] = dict(block_no=tip["block_no"], slot_no=tip["slot_no"])
    return results, counts


def quality(counts: Mapping[str, Any]) -> str:
    if not counts["canonical_blocks"]:
        return "no_blocks"
    if any(counts[k] for k in ("receipt_missing", "stock_unknown", "resource_unknown")):
        return "partial"
    return "conditional"


def draw(results: list[BlockResult], chain: Chain, start: int, q: str) -> bytes:
    import io

    import matplotlib.pyplot as plt

    from . import figure as figure_mod

    with plt.rc_context(figure_mod.SETTINGS):
        if results:
            note = f"{utc_hour(start)}:00Z hour, {q}"
            cf = compact_mod.compact(results, chain.system_start_ns, chain.slot_ms, note=note)
            fig, _ = figure_mod.figure(cf)
        else:
            fig = plt.figure(figsize=(12, 3))
            fig.text(0.5, 0.5, "No canonical blocks in this UTC hour", ha="center", fontsize=18)
        try:
            out = io.BytesIO()
            fig.savefig(out, format="png", dpi=120)
        finally:
            plt.close(fig)
    return out.getvalue()


def publish(
    c: Config, chain: Chain, start: int, results: list[BlockResult], counts: dict[str, Any]
) -> str:
    q = quality(counts)
    name = utc_hour(start)
    png = draw(results, chain, start, q)
    columns = []
    if results:
        cf = compact_mod.compact(results, chain.system_start_ns, chain.slot_ms)
        columns = [asdict(col) for col in cf.columns]
    doc = dict(
        schema="lmh-hour-v1",
        start=name + ":00:00Z",
        generated=datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        quality=q,
        coverage=counts,
        columns=columns,
        blocks=[r.to_json() for r in results],
    )
    hours = c.www_dir / "hours"
    write_atomic(hours / f"{name}.png", png)
    write_atomic(hours / f"{name}.json", json.dumps(doc, default=str).encode())
    return q


def write_index(app: Any, c: Config, now: int) -> None:
    rows = app.execute(
        "SELECT * FROM lmh.hour WHERE start_ns + %s > %s ORDER BY start_ns DESC",
        (PAGE_RETENTION, now),
    ).fetchall()
    newest = next((r for r in rows if r["published_ns"] is not None), None)
    if newest is not None:
        src = c.www_dir / "hours" / f"{utc_hour(newest['start_ns'])}.png"
        if src.exists():
            write_atomic(c.www_dir / "latest.png", src.read_bytes())
    items = []
    for r in rows:
        name = utc_hour(r["start_ns"])
        if r["published_ns"] is not None:
            link = (
                f'<a href="hours/{name}.png">{name}:00Z</a> (<a href="hours/{name}.json">data</a>)'
            )
        else:
            link = f"{name}:00Z"
        detail = escape(" ".join(x for x in (r["quality"], r["state"], r["reason"]) if x))
        items.append(f"<li>{link}: {detail}</li>")
    html = (
        "<!doctype html><meta charset=utf-8><title>Local mempool health</title>"
        "<p>⏳🤖 Generated by an LLM, pending human review.</p>"
        "<h1>Local mempool relationship to blocks</h1>"
        '<p><a href="latest.png"><img src="latest.png" style="max-width:100%"></a></p>'
        '<p><a href="status.json">status</a></p><ul>' + "".join(items) + "</ul>"
    )
    write_atomic(c.www_dir / "index.html", html.encode())
    for p in (c.www_dir / "hours").glob("*.*"):
        if p.stat().st_mtime_ns < now - PAGE_RETENTION:
            p.unlink()


def maintain(app: Any, c: Config, now: int) -> dict[str, Any]:
    removed = store.prune_files(app, c.log_dir, now - c.retention_hours * HOUR)
    app.execute(
        "UPDATE lmh.hour SET state = 'abandoned', reason = 'outside_recompute_window'"
        " WHERE state IN ('pending', 'failed') AND start_ns < %s",
        (now - ABANDON_AFTER,),
    )
    oldest = app.execute(
        "SELECT min(start_ns) AS s FROM lmh.hour WHERE state IN ('pending', 'failed')"
    ).fetchone()["s"]
    cutoff = (now - CHECKPOINT_LAG) // HOUR * HOUR
    if oldest is not None:
        cutoff = min(cutoff, oldest - HOUR)
    store.advance_checkpoint(app, cutoff, c.capture_qualified)
    return dict(pruned_files=len(removed), checkpoint_ns=cutoff)


# Loop ----------------------------------------------------------------------------------


def run(c: Config) -> None:
    chain = Chain.from_genesis(c.genesis)
    stop = False

    def stopping(*_: object) -> None:
        nonlocal stop
        stop = True

    signal.signal(signal.SIGTERM, stopping)
    signal.signal(signal.SIGINT, stopping)
    app, db = connect(c), connect(c)
    store.migrate(
        app,
        dict(host=c.host, system_start_ns=chain.system_start_ns, slot_ms=chain.slot_ms),
    )
    # A restart usually brings new code: retry failed hours now, not after their backoff.
    app.execute("UPDATE lmh.hour SET retry_ns = 0 WHERE state = 'failed'")
    last_verify = time.time_ns()
    last_maintenance = 0
    status: dict[str, Any] = {}
    errors = 0
    while not stop:
        now = time.time_ns()
        job = None
        try:
            capture = store.ingest_directory(app, c.log_dir, c.host, TICK_BUDGET)
            status = dict(updated=now, capture=capture)
            if now - last_maintenance >= HOUR and capture["caught_up"]:
                status["maintenance"] = maintain(app, c, now)
                last_maintenance = now
            if capture["caught_up"]:
                discover(app, now)
                last_verify = requeue(app, now, last_verify)
                job = select(app, now)
                if job is not None:
                    start = job["start_ns"]
                    try:
                        out = compute(app, db, chain, c, start)
                    except store.RecoveryRequired:
                        mark(app, start, "abandoned", "outside_recompute_window", now, False)
                        job, out = None, None
                    if out is None:
                        if job is not None:
                            mark(app, start, "pending", "awaiting_chain", now, True)
                    else:
                        results, counts = out
                        q = publish(c, chain, start, results, counts)
                        app.execute(
                            "UPDATE lmh.hour SET state = 'published', reason = NULL,"
                            " quality = %s, counts = %s, computed_ns = %s, published_ns = %s,"
                            " attempts = 0, retry_ns = 0 WHERE start_ns = %s",
                            (q, json.dumps(counts), now, time.time_ns(), start),
                        )
                    status["hour"] = dict(start=utc_hour(start), quality=out and quality(out[1]))
                write_index(app, c, now)
            status["error"] = None
            errors = 0
        except Exception as e:  # reported, then retried next tick
            traceback.print_exc()
            errors += 1
            status["error"] = f"{type(e).__name__}: {e}"[:500]
            status["consecutive_errors"] = errors
            if job is not None:
                try:
                    mark(
                        app, job["start_ns"], "failed", f"{type(e).__name__}: {e}"[:300], now, True
                    )
                except Exception:
                    traceback.print_exc()
        try:
            write_atomic(c.www_dir / "status.json", json.dumps(status, default=str).encode())
        except OSError:
            traceback.print_exc()
        if c.once:
            break
        if errors >= MAX_CONSECUTIVE_ERRORS:
            print(f"{errors} consecutive failed ticks: exiting to be restarted", file=sys.stderr)
            for conn in (app, db):
                try:
                    conn.close()
                except Exception:
                    traceback.print_exc()
            sys.exit(1)
        if status.get("capture", {}).get("caught_up", False) or status.get("error"):
            for _ in range(30):
                if stop:
                    break
                time.sleep(1)
    app.close()
    db.close()


def main() -> None:
    run(Config.from_env())
    sys.exit(0)


if __name__ == "__main__":
    main()
