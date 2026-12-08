"""Application state in the ``lmh`` schema of the pod's PostgreSQL (decision 6).

This replaces B-0054's ``reducer.sqlite`` and ``jobs.sqlite``. It keeps only what the
calculation needs, the same minima as :class:`evidence.Evidence` (first-seen times,
never whole histories), plus the stock mutations since a checkpoint:

* ``source``: per trace file, the byte offset consumed and its first 4 KiB. Offsets
  are committed in the same transaction as the facts derived from those bytes, so a
  crash repeats nothing and loses nothing.
* ``first_admission``, ``first_body``, ``first_wire``, ``identity_pair``,
  ``rb_receipt``, ``eb_receipt``, ``adoption``: the ``Evidence`` fields.
* ``fetch``: Leios requests by position, until their EB's membership is known.
* ``mutation``: stock changes after ``checkpoint``, a serialized ``StockState``.
* ``rejection``: lines the parser refused, counted, never silently dropped.
* ``hour``: the hourly job queue.

Ingest reads a trace file from its committed offset. The tracer writes a newline
*before* each JSON object, so a rotated file starts with an empty line and the newest
object in the active file has no trailing newline: that object is accepted only once
it decodes completely, and the next byte must then be a newline. A file whose first
4 KiB changed, or that shrank, is an error, not a new file.

A parser rejection is recorded with its namespace and reason. If the rejected line is
a mempool event, a capture boundary is inserted, so the stock is unqualified until
the next zero-occupancy anchor: a lost mempool event can never be counted as known.
Contradictory evidence (two sizes for one serialized hash, two memberships for one EB)
stops ingest, as in B-0054.
"""

import json
import os
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .chain import Block
from .evidence import Adoption, Evidence
from .observations import (
    _MEMPOOL_KIND,
    MUTATIONS,
    Action,
    Channel,
    Identity,
    Observation,
    decode,
    parse,
    timestamp,
)
from .stock import Resident, StockSnapshot, StockState

SCHEMA = "lmh"
SCHEMA_VERSION = 2
PREFIX_BYTES = 4096
MAX_LINE = 8 * 2**20
CHUNK_BYTES = 16 * 2**20

DDL = """
CREATE SCHEMA IF NOT EXISTS lmh;
CREATE TABLE IF NOT EXISTS lmh.binding (
  id int PRIMARY KEY CHECK (id = 1), value jsonb NOT NULL);
CREATE TABLE IF NOT EXISTS lmh.source (
  name text PRIMARY KEY, offset_bytes bigint NOT NULL, prefix bytea NOT NULL,
  size bigint NOT NULL, sealed boolean NOT NULL, first_ns bigint, last_ns bigint,
  updated timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS lmh.first_admission (txid text PRIMARY KEY, ns bigint NOT NULL);
CREATE TABLE IF NOT EXISTS lmh.first_body (
  txid text, channel text, ns bigint NOT NULL, PRIMARY KEY (txid, channel));
CREATE TABLE IF NOT EXISTS lmh.first_wire (
  hash text PRIMARY KEY, size int NOT NULL, ns bigint NOT NULL);
CREATE TABLE IF NOT EXISTS lmh.identity_pair (
  hash text PRIMARY KEY, txid text NOT NULL, size int NOT NULL);
CREATE INDEX IF NOT EXISTS identity_pair_txid ON lmh.identity_pair (txid);
CREATE TABLE IF NOT EXISTS lmh.rb_receipt (
  rb text, ns bigint, txids text[] NOT NULL, digest bytea, PRIMARY KEY (rb, ns, digest));
CREATE TABLE IF NOT EXISTS lmh.eb_receipt (
  eb text PRIMARY KEY, ns bigint NOT NULL, refs jsonb NOT NULL, length int NOT NULL);
CREATE TABLE IF NOT EXISTS lmh.fetch (
  source text, offset_bytes bigint, eb text NOT NULL, n int NOT NULL, max_index int NOT NULL,
  PRIMARY KEY (source, offset_bytes));
CREATE INDEX IF NOT EXISTS fetch_eb ON lmh.fetch (eb);
CREATE TABLE IF NOT EXISTS lmh.adoption (
  hash text, ns bigint, value jsonb NOT NULL, digest bytea, PRIMARY KEY (hash, ns, digest));
CREATE TABLE IF NOT EXISTS lmh.mutation (
  ns bigint, source text, offset_bytes bigint, value jsonb NOT NULL,
  PRIMARY KEY (ns, source, offset_bytes));
CREATE TABLE IF NOT EXISTS lmh.checkpoint (
  id int PRIMARY KEY CHECK (id = 1), cutoff bigint NOT NULL, value jsonb NOT NULL);
CREATE TABLE IF NOT EXISTS lmh.rejection (
  source text, offset_bytes bigint, ns bigint, namespace text, reason text NOT NULL,
  PRIMARY KEY (source, offset_bytes));
CREATE INDEX IF NOT EXISTS rejection_ns ON lmh.rejection (ns);
CREATE TABLE IF NOT EXISTS lmh.meta (
  id int PRIMARY KEY CHECK (id = 1), late_floor bigint, first_ns bigint, last_ns bigint);
INSERT INTO lmh.meta VALUES (1, NULL, NULL, NULL) ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS lmh.hour (
  start_ns bigint PRIMARY KEY, state text NOT NULL, reason text, quality text,
  attempts int NOT NULL DEFAULT 0, retry_ns bigint NOT NULL DEFAULT 0,
  computed_ns bigint, published_ns bigint, counts jsonb);
"""


# Large values are deduplicated by a digest, not indexed whole: a btree row holds at
# most 2704 bytes, which a block's transaction IDs or a multi-header adoption exceed.
# PostgreSQL computes the digest, so the insert and the version-1 upgrade agree.
RB_DIGEST = "sha256(convert_to(array_to_string({}, ' '), 'UTF8'))"
ADOPTION_DIGEST = "sha256(convert_to(({})::text, 'UTF8'))"

UPGRADE_1_2 = f"""
ALTER TABLE lmh.rb_receipt ADD COLUMN digest bytea;
UPDATE lmh.rb_receipt SET digest = {RB_DIGEST.format("txids")};
ALTER TABLE lmh.rb_receipt DROP CONSTRAINT rb_receipt_pkey,
  ALTER COLUMN txids SET NOT NULL, ADD PRIMARY KEY (rb, ns, digest);
ALTER TABLE lmh.adoption ADD COLUMN digest bytea;
UPDATE lmh.adoption SET digest = {ADOPTION_DIGEST.format("value")};
ALTER TABLE lmh.adoption DROP CONSTRAINT adoption_pkey,
  ALTER COLUMN value SET NOT NULL, ADD PRIMARY KEY (hash, ns, digest);
"""


class RecoveryRequired(ValueError):
    """The store cannot answer exactly without evidence it no longer holds."""


def migrate(conn: Any, binding: Mapping[str, Any]) -> None:
    """Create the schema; refuse a store made for another observer or chain."""
    value = dict(binding, schema_version=SCHEMA_VERSION)
    with conn.transaction():
        exists = conn.execute("SELECT to_regclass('lmh.binding') IS NOT NULL AS e").fetchone()
        row = exists["e"] and conn.execute("SELECT value FROM lmh.binding").fetchone()
        if row and row["value"] == dict(binding, schema_version=1):
            conn.execute(UPGRADE_1_2)
            conn.execute("UPDATE lmh.binding SET value = %s", (json.dumps(value),))
            row["value"] = value
        conn.execute(DDL)
        if not row:
            conn.execute("INSERT INTO lmh.binding VALUES (1, %s)", (json.dumps(value),))
        elif row["value"] != value:
            raise ValueError("Application store was created for another binding")


# Ingest --------------------------------------------------------------------------------


@dataclass
class Chunk:
    """Facts parsed from one bounded run of lines, before they are written."""

    evidence: Evidence = field(default_factory=Evidence)
    fetches: list[tuple[int, str, int, int]] = field(default_factory=list)
    mutations: list[tuple[int, int, dict[str, Any]]] = field(default_factory=list)
    rejections: list[tuple[int, int | None, str | None, str]] = field(default_factory=list)
    first_ns: int | None = None
    last_ns: int | None = None

    def seen(self, t: int) -> None:
        self.first_ns = t if self.first_ns is None else min(self.first_ns, t)
        self.last_ns = t if self.last_ns is None else max(self.last_ns, t)


def mutation_value(o: Observation) -> dict[str, Any]:
    return dict(
        action=str(o.action),
        txids=list(o.txids),
        occupancy=o.occupancy,
        identities=[[i.txid, i.serialized_hash, i.signed_bytes] for i in o.identities],
    )


def mutation_observation(ns: int, value: Mapping[str, Any]) -> Observation:
    return Observation(
        time_ns=ns,
        namespace="",
        action=Action(value["action"]),
        txids=tuple(value["txids"]),
        identities=tuple(Identity(*i) for i in value["identities"]),
        occupancy=value["occupancy"],
    )


def _boundary() -> dict[str, Any]:
    return dict(action=str(Action.CAPTURE_BOUNDARY), txids=[], occupancy=None, identities=[])


def take_line(chunk: Chunk, raw: bytes, offset: int, host: str) -> None:
    """Parse one non-empty line into ``chunk``."""
    try:
        o = parse(raw, host)
    except ValueError as e:
        if str(e) == "Observer host mismatch":
            raise  # misconfiguration, not a bad line
        try:
            event = decode(raw)
            ns = event.get("ns") if isinstance(event, dict) else None
            t: int | None = timestamp(event.get("at")) if isinstance(event, dict) else None
        except ValueError:
            ns, t = None, None
        chunk.rejections.append((offset, t, ns, str(e)[:200]))
        if ns in _MEMPOOL_KIND and t is not None:
            chunk.mutations.append((t, offset, _boundary()))
        return
    if o is None:
        if b'"Startup.' not in raw:  # most lines: skip a second decode
            return
        event = decode(raw)
        ns = event.get("ns", "") if isinstance(event, dict) else ""
        if isinstance(ns, str) and ns.startswith("Startup."):
            # A node (re)start empties the mempool outside the event stream.
            t = timestamp(event.get("at"))
            chunk.mutations.append((t, offset, _boundary()))
        return
    chunk.seen(o.time_ns)
    chunk.evidence.add(o)
    if o.action is Action.FETCH:
        assert o.eb is not None
        chunk.fetches.append((offset, o.eb, len(o.indices), max(o.indices, default=-1)))
    if o.action in MUTATIONS or o.occupancy is not None:
        chunk.mutations.append((o.time_ns, offset, mutation_value(o)))


def _check_existing(conn: Any, sql: str, keys: Sequence[str]) -> dict[str, Any]:
    if not keys:
        return {}
    return {r["k"]: r["v"] for r in conn.execute(sql, (list(keys),)).fetchall()}


def flush(conn: Any, source: str, chunk: Chunk) -> None:
    """Write ``chunk`` (inside the caller's transaction), checking for contradictions."""
    ev = chunk.evidence
    known = _check_existing(
        conn,
        "SELECT hash AS k, json_build_array(txid, size) AS v FROM lmh.identity_pair"
        " WHERE hash = ANY(%s)",
        list(ev.identity_pairs),
    )
    for h, pair in ev.identity_pairs.items():
        if h in known and tuple(known[h]) != pair:
            raise ValueError("Conflicting serialized identity mapping")
    conn.cursor().executemany(
        "INSERT INTO lmh.identity_pair VALUES (%s, %s, %s) ON CONFLICT DO NOTHING",
        [(h, t, n) for h, (t, n) in ev.identity_pairs.items()],
    )
    conn.cursor().executemany(
        "INSERT INTO lmh.first_admission VALUES (%s, %s) ON CONFLICT (txid)"
        " DO UPDATE SET ns = LEAST(lmh.first_admission.ns, excluded.ns)",
        list(ev.first_admission.items()),
    )
    conn.cursor().executemany(
        "INSERT INTO lmh.first_body VALUES (%s, %s, %s) ON CONFLICT (txid, channel)"
        " DO UPDATE SET ns = LEAST(lmh.first_body.ns, excluded.ns)",
        [(t, str(c), ns) for t, seen in ev.first_body.items() for c, ns in seen.items()],
    )
    sizes = _check_existing(
        conn,
        "SELECT hash AS k, size AS v FROM lmh.first_wire WHERE hash = ANY(%s)",
        list(ev.first_wire),
    )
    for h, (size, _) in ev.first_wire.items():
        if h in sizes and sizes[h] != size:
            raise ValueError("Conflicting wire reference size")
    conn.cursor().executemany(
        "INSERT INTO lmh.first_wire VALUES (%s, %s, %s) ON CONFLICT (hash)"
        " DO UPDATE SET ns = LEAST(lmh.first_wire.ns, excluded.ns)",
        [(h, size, ns) for h, (size, ns) in ev.first_wire.items()],
    )
    conn.cursor().executemany(
        "INSERT INTO lmh.rb_receipt (rb, ns, txids, digest) VALUES (%s, %s, %s, "
        + RB_DIGEST.format("%s::text[]")
        + ") ON CONFLICT DO NOTHING",
        [(rb, t, list(ids), list(ids)) for rb, rows in ev.rb_receipts.items() for t, ids in rows],
    )
    refs = _check_existing(
        conn,
        "SELECT eb AS k, refs AS v FROM lmh.eb_receipt WHERE eb = ANY(%s)",
        list(ev.eb_receipts),
    )
    for eb, (_, membership) in ev.eb_receipts.items():
        if eb in refs and [tuple(r) for r in refs[eb]] != list(membership):
            raise ValueError("Conflicting EB membership vectors")
    conn.cursor().executemany(
        "INSERT INTO lmh.eb_receipt VALUES (%s, %s, %s, %s) ON CONFLICT (eb)"
        " DO UPDATE SET ns = LEAST(lmh.eb_receipt.ns, excluded.ns)",
        [
            (eb, t, json.dumps([list(r) for r in m]), len(m))
            for eb, (t, m) in ev.eb_receipts.items()
        ],
    )
    conn.cursor().executemany(
        "INSERT INTO lmh.fetch VALUES (%s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
        [(source, off, eb, n, mx) for off, eb, n, mx in chunk.fetches],
    )
    adoptions = {
        (h, a.time_ns, json.dumps(adoption_value(a), sort_keys=True))
        for h, rows in ev.adoptions.items()
        for a in rows
    }
    conn.cursor().executemany(
        "INSERT INTO lmh.adoption (hash, ns, value, digest) VALUES (%s, %s, %s, "
        + ADOPTION_DIGEST.format("%s::jsonb")
        + ") ON CONFLICT DO NOTHING",
        [(h, t, v, v) for h, t, v in sorted(adoptions)],
    )
    if chunk.mutations:
        cp = conn.execute("SELECT cutoff FROM lmh.checkpoint").fetchone()
        if cp and min(t for t, _, _ in chunk.mutations) < cp["cutoff"]:
            raise RecoveryRequired("Late mutation predates the stock checkpoint")
    conn.cursor().executemany(
        "INSERT INTO lmh.mutation VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING",
        [(t, source, off, json.dumps(v)) for t, off, v in chunk.mutations],
    )
    conn.cursor().executemany(
        "INSERT INTO lmh.rejection VALUES (%s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
        [(source, off, t, ns, reason) for off, t, ns, reason in chunk.rejections],
    )
    floor = min(
        [t for t in (chunk.first_ns,) if t is not None] + [t for t, _, _ in chunk.mutations],
        default=None,
    )
    if floor is not None:
        conn.execute(
            "UPDATE lmh.meta SET late_floor = LEAST(late_floor, %s),"
            " first_ns = LEAST(first_ns, %s), last_ns = GREATEST(last_ns, %s)",
            (floor, floor, chunk.last_ns if chunk.last_ns is not None else floor),
        )


def adoption_value(a: Adoption) -> dict[str, Any]:
    return dict(
        rb=a.rb, namespace=a.namespace, headers=list(a.headers), prior_local_tip=a.prior_local_tip
    )


def ingest_file(
    conn: Any, path: Path, host: str, sealed: bool, max_bytes: int = CHUNK_BYTES
) -> dict[str, Any]:
    """Consume at most ``max_bytes`` of ``path`` past its committed offset, in one transaction.

    ``sealed`` means the tracer has moved on to a newer file, so this one is complete.
    """
    name = path.name
    with path.open("rb") as f, conn.transaction():
        size = os.fstat(f.fileno()).st_size
        old = conn.execute(
            "SELECT * FROM lmh.source WHERE name = %s FOR UPDATE", (name,)
        ).fetchone()
        prefix = f.read(min(size, PREFIX_BYTES))
        if old:
            if size < old["offset_bytes"]:
                raise ValueError("Trace file truncated: " + name)
            stored = bytes(old["prefix"])
            if prefix[: len(stored)] != stored:
                raise ValueError("Trace file rewritten: " + name)
            if old["sealed"]:
                if old["offset_bytes"] != size:
                    raise ValueError("Sealed trace file changed: " + name)
                return dict(source=name, bytes=0, done=True)
            offset = old["offset_bytes"]
        else:
            offset = 0
        if offset:
            # The previous object may have ended without a newline; a later append
            # must then start with one, or two objects would be glued together.
            f.seek(offset - 1)
            if f.read(1) != b"\n" and size > offset:
                nxt = f.read(1)
                if nxt not in (b"\n", b"\r"):
                    raise ValueError("Trace appended without a record separator: " + name)
        f.seek(offset)
        chunk = Chunk()
        end = offset
        while end < size and end - offset < max_bytes:
            start = f.tell()
            raw = f.readline(min(MAX_LINE + 1, size - start))
            if len(raw) > MAX_LINE:
                raise ValueError("Oversize trace line in " + name)
            if not raw.endswith(b"\n") and raw.strip():
                try:
                    json.loads(raw)
                except ValueError:
                    if sealed:
                        raise ValueError("Truncated final trace object in " + name) from None
                    break  # an object still being written: leave it pending
            if raw.strip():
                take_line(chunk, raw, start, host)
            end = f.tell()
        flush(conn, name, chunk)
        done = sealed and end == size
        conn.execute(
            "INSERT INTO lmh.source (name, offset_bytes, prefix, size, sealed, first_ns, last_ns)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s) ON CONFLICT (name) DO UPDATE SET"
            " offset_bytes = excluded.offset_bytes, prefix = excluded.prefix,"
            " size = excluded.size, sealed = excluded.sealed,"
            " first_ns = LEAST(lmh.source.first_ns, excluded.first_ns),"
            " last_ns = GREATEST(lmh.source.last_ns, excluded.last_ns), updated = now()",
            (name, end, prefix, size, done, chunk.first_ns, chunk.last_ns),
        )
    return dict(source=name, bytes=end - offset, done=done or end == size)


def trace_files(directory: Path) -> list[Path]:
    """Trace files in name (= creation time) order; the ``node.json`` symlink is skipped."""
    return sorted(p for p in directory.glob("node-*.json") if p.is_file() and not p.is_symlink())


def ingest_directory(
    conn: Any, directory: Path, host: str, budget_bytes: int = 4 * CHUNK_BYTES
) -> dict[str, Any]:
    """Advance through the trace files, oldest first, within ``budget_bytes``.

    Ingest has caught up when the budget was not exhausted: every file was read to the
    end it had when read. The tracer keeps appending, so the backlog measured afterwards
    is rarely zero, and requiring zero starved the hourly calculation (2026-12-08).
    """
    files = trace_files(directory)
    consumed = 0
    for i, path in enumerate(files):
        sealed = i < len(files) - 1
        while consumed < budget_bytes:
            r = ingest_file(conn, path, host, sealed)
            consumed += r["bytes"]
            if r["done"] or r["bytes"] == 0:
                break
        if consumed >= budget_bytes:
            break
    rows = {
        r["name"]: r
        for r in conn.execute("SELECT name, offset_bytes, sealed FROM lmh.source").fetchall()
    }
    backlog = 0
    for path in files:
        row = rows.get(path.name)
        backlog += max(0, path.stat().st_size - (row["offset_bytes"] if row else 0))
    return dict(
        caught_up=consumed < budget_bytes,
        backlog_bytes=backlog,
        consumed=consumed,
        files=len(files),
    )


def prune_files(conn: Any, directory: Path, ingested_before_ns: int) -> list[str]:
    """Delete trace files fully ingested (sealed) before ``ingested_before_ns``.

    The newest file is the tracer's active one and is never deleted.
    """
    rows = conn.execute(
        "SELECT name FROM lmh.source WHERE sealed AND updated < to_timestamp(%s::float8 / 1e9)",
        (ingested_before_ns,),
    ).fetchall()
    done = {r["name"] for r in rows}
    removed = []
    for path in trace_files(directory)[:-1]:
        if path.name in done:
            path.unlink()
            removed.append(path.name)
    return removed


# Reading back --------------------------------------------------------------------------


class StoredEvidence(Evidence):
    """``Evidence`` loaded for one cohort of blocks; the fetch count comes from SQL."""

    unresolved: int = 0

    def unresolved_fetch_references(self) -> int:
        return self.unresolved


def evidence_for(conn: Any, blocks: Iterable[Block]) -> StoredEvidence:
    """The subset of the evidence that ``calculate`` reads for these blocks."""
    blocks = list(blocks)
    ev = StoredEvidence()
    txids = sorted({m.txid for b in blocks for m in b.members})
    rbs = sorted({b.rb_hash for b in blocks})
    ebs = sorted({b.certified_eb_hash for b in blocks if b.certified_eb_hash})
    for r in conn.execute(
        "SELECT txid, ns FROM lmh.first_admission WHERE txid = ANY(%s)", (txids,)
    ):
        ev.first_admission[r["txid"]] = r["ns"]
    for r in conn.execute(
        "SELECT txid, channel, ns FROM lmh.first_body WHERE txid = ANY(%s)", (txids,)
    ):
        ev.first_body.setdefault(r["txid"], {})[Channel(r["channel"])] = r["ns"]
    hashes = {m.serialized_hash for b in blocks for m in b.members if m.serialized_hash}
    for r in conn.execute(
        "SELECT hash, txid, size FROM lmh.identity_pair WHERE txid = ANY(%s) OR hash = ANY(%s)",
        (txids, sorted(hashes)),
    ):
        ev.identity_pairs[r["hash"]] = (r["txid"], r["size"])
        ev.hashes_by_txid.setdefault(r["txid"], set()).add(r["hash"])
        hashes.add(r["hash"])
    for r in conn.execute(
        "SELECT hash, size, ns FROM lmh.first_wire WHERE hash = ANY(%s)", (sorted(hashes),)
    ):
        ev.first_wire[r["hash"]] = (r["size"], r["ns"])
    for r in conn.execute(
        "SELECT rb, ns, txids FROM lmh.rb_receipt WHERE rb = ANY(%s) ORDER BY ns", (rbs,)
    ):
        ev.rb_receipts.setdefault(r["rb"], []).append((r["ns"], tuple(r["txids"])))
    for r in conn.execute("SELECT eb, ns, refs FROM lmh.eb_receipt WHERE eb = ANY(%s)", (ebs,)):
        ev.eb_receipts[r["eb"]] = (r["ns"], tuple((h, n) for h, n in r["refs"]))
    for r in conn.execute(
        "SELECT hash, ns, value FROM lmh.adoption WHERE hash = ANY(%s) ORDER BY ns", (rbs,)
    ):
        v = r["value"]
        a = Adoption(r["ns"], v["rb"], v["namespace"], tuple(v["headers"]), v["prior_local_tip"])
        ev.adoptions.setdefault(r["hash"], []).append(a)
    ev.unresolved = unresolved_fetch_references(conn)
    return ev


def unresolved_fetch_references(conn: Any) -> int:
    """All-time count of fetched positions whose EB was never seen (review S4).

    Resolved requests are checked against the membership length, then retired.
    """
    bad = conn.execute(
        "SELECT 1 FROM lmh.fetch f JOIN lmh.eb_receipt e ON e.eb = f.eb"
        " WHERE f.max_index >= e.length LIMIT 1"
    ).fetchone()
    if bad:
        raise ValueError("Indexed fetch outside EB membership")
    conn.execute("DELETE FROM lmh.fetch f USING lmh.eb_receipt e WHERE e.eb = f.eb")
    row = conn.execute("SELECT coalesce(sum(n), 0) AS n FROM lmh.fetch").fetchone()
    return int(row["n"])


# Stock ---------------------------------------------------------------------------------


def _load_state(conn: Any, continuity_qualified: bool) -> tuple[StockState, int | None]:
    state = StockState(continuity_qualified)
    row = conn.execute("SELECT cutoff, value FROM lmh.checkpoint").fetchone()
    if row is None:
        return state, None
    v = row["value"]
    if v["continuity_qualified"] != continuity_qualified:
        raise ValueError("Checkpoint capture qualification changed")
    state.anchor_ns, state.qualified, state.last_occupancy = (
        v["anchor_ns"],
        v["qualified"],
        v["last_occupancy"],
    )
    state.ambiguous = set(v["ambiguous"])
    state.last_change = {k: (t, Action(a)) for k, (t, a) in v["last_change"].items()}
    for txid, (t, identities) in v["resident"].items():
        state.resident[txid] = Resident(txid, t, tuple(Identity(*i) for i in identities))
    return state, row["cutoff"]


def _dump_state(state: StockState) -> dict[str, Any]:
    return dict(
        continuity_qualified=state.continuity_qualified,
        anchor_ns=state.anchor_ns,
        qualified=state.qualified,
        last_occupancy=state.last_occupancy,
        ambiguous=sorted(state.ambiguous),
        last_change={k: [t, str(a)] for k, (t, a) in state.last_change.items()},
        resident={
            k: [r.admitted_ns, [[i.txid, i.serialized_hash, i.signed_bytes] for i in r.identities]]
            for k, r in state.resident.items()
        },
    )


def _mutations(conn: Any, low: int | None, high: int) -> Iterable[Observation]:
    rows = conn.execute(
        "SELECT ns, value FROM lmh.mutation WHERE ns >= %s AND ns < %s"
        " ORDER BY ns, source, offset_bytes",
        (low if low is not None else -(2**62), high),
    )
    for r in rows:
        yield mutation_observation(r["ns"], r["value"])


def stocks_before(
    conn: Any, cutoffs: Sequence[int], continuity_qualified: bool
) -> dict[int, StockSnapshot]:
    """Stock snapshots strictly before each cutoff, replayed from the checkpoint."""
    state, floor = _load_state(conn, continuity_qualified)
    out: dict[int, StockSnapshot] = {}
    position = floor
    for cutoff in sorted(set(cutoffs)):
        if floor is not None and cutoff < floor:
            raise RecoveryRequired("Receipt predates the retained stock checkpoint")
        for o in _mutations(conn, position, cutoff):
            state.apply(o)
        position = cutoff
        out[cutoff] = state.snapshot()
    return out


def advance_checkpoint(conn: Any, cutoff: int, continuity_qualified: bool) -> None:
    """Fold mutations before ``cutoff`` into the checkpoint and delete them."""
    with conn.transaction():
        state, floor = _load_state(conn, continuity_qualified)
        if floor is not None and cutoff <= floor:
            return
        for o in _mutations(conn, floor, cutoff):
            state.apply(o)
        conn.execute(
            "INSERT INTO lmh.checkpoint VALUES (1, %s, %s) ON CONFLICT (id)"
            " DO UPDATE SET cutoff = excluded.cutoff, value = excluded.value",
            (cutoff, json.dumps(_dump_state(state))),
        )
        conn.execute("DELETE FROM lmh.mutation WHERE ns < %s", (cutoff,))


def rejections_between(conn: Any, low: int, high: int) -> dict[str, int]:
    rows = conn.execute(
        "SELECT coalesce(namespace, 'unparsed') AS ns, count(*) AS n FROM lmh.rejection"
        " WHERE ns >= %s AND ns < %s GROUP BY 1 ORDER BY 1",
        (low, high),
    ).fetchall()
    return {r["ns"]: int(r["n"]) for r in rows}
