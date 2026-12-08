"""Read-only projection of canonical blocks from cardano-db-sync ``leios-w49`` (W6).

The schema is db-sync ``c4ddd67b`` (stage two, migrations 56-58): ``block`` carries
``has_leios_cert``, the header's ``eb_announcement_hash``/``_size`` and, on a certifying
block, ``eb_closure_size``; the certificate itself is a ``leios_cert`` row; the Leios
parameters are ``epoch_param`` columns, the period lengths in milliseconds. A certifying
block has no transactions of its own (ledger ``LeiosCertBlockBodyHasTxs``): its ``tx`` rows
are the certified EB's closure, which the node spliced in.

``block.eb_closure_size`` is not used: db-sync computes it as the sum of ``tx.size + 4``,
the consensus mempool's measure, not the ledger's (the sum of original byte lengths, which
``leios_max_eb_txs_size`` bounds). ``leios_cert`` is joined laterally, so each block is one
index lookup; a plain join let the planner scan the whole table (2026-12-07). Every
join is lateral with a ``LIMIT`` for the same reason: a candidate batch of 512 hashes
made the planner hash-join all of ``block`` (2026-12-08). ``LIMIT 2`` on ``tx_cbor``
keeps a repeated CBOR row visible as a repeated identity; ``block.id`` is unique. ``LIMIT 2``
keeps a second certificate row visible, as a repeated block.

``numeric`` columns (``word64type``) arrive as ``Decimal``; they are accepted only when
they are exact integers. Nothing here writes to db-sync.

The projection is split in two: pure functions from rows to ``Block`` (tested without a
database), and ``snapshot``, which runs the queries in one read-only, repeatable-read
transaction and refuses any plan that scans a live table.
"""

from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, fields
from decimal import Decimal
from typing import Any

from .chain import Block, ProtocolParams
from .observations import full_hash
from .resources import TxResources, from_row

MAX_BLOCKS = 200
MAX_MEMBERS = 20000
PARAM_EPOCHS = 64

PARAM_COLUMNS = tuple(f.name for f in fields(ProtocolParams))

TIP = """SELECT id, encode(hash, 'hex') AS rb_hash, slot_no, epoch_no, block_no
 FROM public.block WHERE block_no IS NOT NULL ORDER BY block_no DESC LIMIT 1"""

PARAMS = (
    "SELECT epoch_no, "
    + ", ".join(PARAM_COLUMNS)
    + " FROM public.epoch_param ORDER BY id DESC LIMIT %s"
)

BLOCKS = """SELECT b.id, b.block_no, b.slot_no, b.epoch_no, encode(b.hash, 'hex') AS rb_hash,
 b.previous_id, encode(p.hash, 'hex') AS previous_hash, p.slot_no AS parent_slot,
 p.epoch_no AS parent_epoch, encode(p.eb_announcement_hash, 'hex') AS parent_eb,
 b.has_leios_cert, encode(b.eb_announcement_hash, 'hex') AS announced_eb_hash,
 b.eb_announcement_size, b.eb_closure_size, b.tx_count, b.size AS rb_body_bytes,
 c.id AS leios_cert_id, c.signer_count
 FROM public.block b
 LEFT JOIN LATERAL (SELECT hash, slot_no, epoch_no, eb_announcement_hash FROM public.block
   WHERE id = b.previous_id LIMIT 1) p ON true
 LEFT JOIN LATERAL (SELECT id, signer_count FROM public.leios_cert
   WHERE block_id = b.id LIMIT 2) c ON true
 WHERE b.slot_no >= %s AND b.slot_no <= %s AND b.block_no IS NOT NULL
 ORDER BY b.slot_no LIMIT %s"""

MEMBERS = """SELECT t.id AS tx_row_id, encode(t.hash, 'hex') AS txid, t.block_id, t.block_index,
 t.parent_tx_id, t.size, t.valid_contract, t.invalid_before, t.invalid_hereafter,
 c.id AS cbor_row_id, c.bytes AS cbor
 FROM public.tx t
 LEFT JOIN LATERAL (SELECT id, bytes FROM public.tx_cbor WHERE tx_id = t.id LIMIT 2) c ON true
 WHERE t.block_id = %s ORDER BY t.block_index, t.id LIMIT %s"""


def exact_int(value: object, name: str) -> int | None:
    """``None``, an ``int``, or a ``Decimal`` holding an exact integer; anything else fails."""
    if isinstance(value, Decimal):
        if not value.is_finite() or value != int(value):
            raise ValueError("Nonintegral database field: " + name)
        return int(value)
    if value is not None and type(value) is not int:
        raise ValueError("Nonintegral database field: " + name)
    return value


def params_by_epoch(rows: Iterable[Mapping[str, Any]]) -> dict[int, ProtocolParams]:
    out: dict[int, ProtocolParams] = {}
    for row in rows:
        epoch = exact_int(row["epoch_no"], "epoch_no")
        if epoch is None:
            raise ValueError("Parameter row without an epoch")
        if epoch in out:
            raise ValueError("Duplicate parameter epoch")
        out[epoch] = ProtocolParams.from_row({k: exact_int(row.get(k), k) for k in PARAM_COLUMNS})
    return out


def project_block(
    row: Mapping[str, Any],
    members: Sequence[Mapping[str, Any]],
    params: Mapping[int, ProtocolParams],
) -> Block:
    """One ``BLOCKS`` row and its ``MEMBERS`` rows, as the core's ``Block``."""
    rb_hash = full_hash(row["rb_hash"])
    slot = exact_int(row["slot_no"], "slot_no")
    block_no = exact_int(row["block_no"], "block_no")
    epoch = exact_int(row["epoch_no"], "epoch_no")
    if slot is None or block_no is None or epoch is None:
        raise ValueError("Block without slot, number or epoch")

    has_cert = row["has_leios_cert"]
    if type(has_cert) is not bool:
        raise ValueError("Certificate flag is not a boolean")
    if has_cert != (row.get("leios_cert_id") is not None):
        raise ValueError("Certificate flag and leios_cert row disagree")

    # A parent outside db-sync (genesis, or a gap) leaves its announcement unknown.
    parent_known = row.get("previous_id") is not None and row.get("previous_hash") is not None
    previous = full_hash(row["previous_hash"]) if parent_known else None
    parent_slot = exact_int(row.get("parent_slot"), "parent_slot") if parent_known else None
    parent_epoch = exact_int(row.get("parent_epoch"), "parent_epoch") if parent_known else None
    parent_eb = row.get("parent_eb") if parent_known else None
    if parent_eb is not None:
        full_hash(parent_eb)

    ids = [r["txid"] for r in members]
    if len(set(ids)) != len(ids):
        raise ValueError("Duplicate transaction membership / CBOR row")
    if any(exact_int(r["block_id"], "block_id") != row["id"] for r in members):
        raise ValueError("Member of another block")
    top = [r for r in members if r.get("parent_tx_id") is None]
    tx_count = exact_int(row.get("tx_count"), "tx_count")
    if tx_count != len(top):
        raise ValueError("Top-level membership conservation failed")

    resources = tuple(
        from_row(dict(r, canonical_slot=slot, canonical_rb_hash=rb_hash)) for r in top
    )
    return Block(
        rb_hash=rb_hash,
        previous_hash=previous,
        slot_no=slot,
        block_no=block_no,
        epoch_no=epoch,
        parent_slot=parent_slot,
        parent_epoch=parent_epoch,
        parent_eb=parent_eb,
        has_leios_cert=has_cert,
        # Only the parent's announcement can be certified (ledger LEIOSCERT).
        certified_eb_hash=parent_eb if has_cert else None,
        params=params.get(epoch),
        parent_params=None if parent_epoch is None else params.get(parent_epoch),
        members=resources,
        nested_count=len(members) - len(top),
        parent_announcement_known=parent_known,
    )


#: Relations small by construction, which the planner may rightly scan whole:
#: ``epoch_param`` has one row per epoch (four a day on Musashi), and PostgreSQL scans
#: it rather than read its primary key (observed live, 2026-12-08).
SCANNABLE = frozenset({"epoch_param"})


def plan_guard(plan: Any) -> None:
    """Refuse a query plan that scans a whole live relation (B-0054 ``plan_guard``)."""

    def check(node: Mapping[str, Any]) -> None:
        if (
            node.get("Node Type") in ("Seq Scan", "Parallel Seq Scan", "Foreign Scan")
            and node.get("Relation Name") not in SCANNABLE
        ):
            raise ValueError("Unreviewed live table scan: " + node.get("Relation Name", "unknown"))
        for child in node.get("Plans", []):
            check(child)

    check(plan[0]["Plan"])


CANDIDATES = """SELECT t.id AS tx_row_id, encode(t.hash, 'hex') AS txid, t.block_id, t.block_index,
 t.parent_tx_id, b.slot_no AS canonical_slot, encode(b.hash, 'hex') AS canonical_rb_hash,
 t.size, t.valid_contract, t.invalid_before, t.invalid_hereafter,
 c.id AS cbor_row_id, c.bytes AS cbor
 FROM public.tx t
 LEFT JOIN LATERAL (SELECT id, bytes FROM public.tx_cbor WHERE tx_id = t.id LIMIT 2) c ON true
 JOIN LATERAL (SELECT slot_no, hash FROM public.block WHERE id = t.block_id LIMIT 1) b ON true
 WHERE t.hash = ANY(%s::bytea[]) LIMIT %s"""

CANDIDATE_BATCH = 512


@dataclass(frozen=True)
class Snapshot:
    tip: dict[str, Any]
    blocks: tuple[Block, ...]
    lower_slot: int
    upper_slot: int


class Reader:
    """Queries inside one read-only, repeatable-read transaction (see ``reading``)."""

    def __init__(self, conn: Any) -> None:
        self.conn = conn

    def query(self, sql: str, args: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        plan = self.conn.execute("EXPLAIN (FORMAT JSON) " + sql, args).fetchone()
        plan_guard(plan["QUERY PLAN"])
        return self.conn.execute(sql, args).fetchall()  # type: ignore[no-any-return]

    def tip(self) -> dict[str, Any]:
        tip = self.query(TIP)
        if len(tip) != 1:
            raise ValueError("Missing db-sync tip")
        return tip[0]

    def snapshot(self, low_slot: int, high_slot: int, max_blocks: int = MAX_BLOCKS) -> Snapshot:
        """Canonical blocks with ``low_slot <= slot <= high_slot``.

        A bound that would truncate the population fails instead.
        """
        if (
            type(low_slot) is not int
            or type(high_slot) is not int
            or not 0 <= low_slot <= high_slot
        ):
            raise ValueError("Invalid slot interval")
        tip = self.tip()
        rows = self.query(BLOCKS, (low_slot, high_slot, max_blocks + 1))
        if len(rows) > max_blocks:
            raise ValueError("Block projection bound exceeded; no population truncation")
        if len({r["rb_hash"] for r in rows}) != len(rows):
            raise ValueError("Block repeated (more than one leios_cert row?)")
        params = params_by_epoch(self.query(PARAMS, (PARAM_EPOCHS,)))
        blocks = []
        total = 0
        for row in rows:
            members = self.query(MEMBERS, (row["id"], MAX_MEMBERS + 1))
            total += len(members)
            if len(members) > MAX_MEMBERS or total > MAX_MEMBERS * max_blocks:
                raise ValueError("Membership projection bound exceeded")
            blocks.append(project_block(row, members, params))
        return Snapshot(tip, tuple(blocks), low_slot, high_slot)

    def resources(self, txids: Iterable[str]) -> dict[str, TxResources]:
        """Canonical resources of mempool candidates; a txid not on chain is absent."""
        wanted = sorted(set(txids))
        out: dict[str, TxResources] = {}
        for i in range(0, len(wanted), CANDIDATE_BATCH):
            batch = wanted[i : i + CANDIDATE_BATCH]
            rows = self.query(CANDIDATES, ([bytes.fromhex(t) for t in batch], len(batch) + 1))
            found = [r["txid"] for r in rows]
            if len(found) != len(set(found)) or not set(found) <= set(batch):
                raise ValueError("Candidate lookup returned a wrong or repeated identity")
            for r in rows:
                out[r["txid"]] = from_row(r)
        return out


@contextmanager
def reading(conn: Any) -> Iterator[Reader]:
    """``conn`` is a psycopg connection with ``row_factory=dict_row``."""
    with conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        yield Reader(conn)


def snapshot(conn: Any, low_slot: int, high_slot: int, max_blocks: int = MAX_BLOCKS) -> Snapshot:
    """Canonical blocks with ``low_slot <= slot <= high_slot``, read in one transaction."""
    with reading(conn) as r:
        return r.snapshot(low_slot, high_slot, max_blocks)
