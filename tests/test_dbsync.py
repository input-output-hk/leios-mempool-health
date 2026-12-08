"""db-sync projection (W6): rows shaped as psycopg returns them from ``leios-w49``."""

import hashlib
from decimal import Decimal
from typing import Any

import pytest
from builders import E, H, P

from local_mempool_health import dbsync
from local_mempool_health.chain import ProtocolParams
from local_mempool_health.timing import Envelope, Outcome, timing

BODY = bytes.fromhex("a0")
TXID = hashlib.blake2b(BODY, digest_size=32).hexdigest()
RAW = bytes.fromhex("84a0a0f6f5")  # block format: [{}, {}, null, true]


def param_row(epoch: int = 7, **changes: Any) -> dict[str, Any]:
    # word64type columns arrive as Decimal; protocol_major is word31type, an int.
    row: dict[str, Any] = {k: Decimal(1000) for k in dbsync.PARAM_COLUMNS}
    row.update(
        epoch_no=epoch,
        protocol_major=12,
        leios_announcement_period_length=Decimal(1000),
        leios_vote_period_length=Decimal(4000),
        leios_diffusion_period_length=Decimal(7000),
    )
    row.update(changes)
    return row


def block_row(**changes: Any) -> dict[str, Any]:
    row: dict[str, Any] = dict(
        id=11,
        block_no=5,
        slot_no=120,
        epoch_no=7,
        rb_hash=H,
        previous_id=10,
        previous_hash=P,
        parent_slot=100,
        parent_epoch=7,
        parent_eb=E,
        has_leios_cert=False,
        announced_eb_hash=None,
        eb_announcement_size=None,
        eb_closure_size=None,
        tx_count=1,
        rb_body_bytes=9,
        leios_cert_id=None,
        signer_count=None,
    )
    row.update(changes)
    return row


def member(**changes: Any) -> dict[str, Any]:
    row: dict[str, Any] = dict(
        tx_row_id=99,
        txid=TXID,
        block_id=11,
        block_index=0,
        parent_tx_id=None,
        size=Decimal(4),  # mempool format, one byte less than the stored bytes
        valid_contract=True,
        invalid_before=None,
        invalid_hereafter=Decimal(500),
        cbor_row_id=7,
        cbor=memoryview(RAW),
    )
    row.update(changes)
    return row


def test_params_accept_exact_decimals_only() -> None:
    params = dbsync.params_by_epoch([param_row()])
    assert params[7].leios_max_eb_txs_size == 1000
    assert params[7].capacities_known
    with pytest.raises(ValueError, match="Nonintegral"):
        dbsync.params_by_epoch([param_row(max_tx_size=Decimal("1.5"))])
    with pytest.raises(ValueError, match="Duplicate parameter epoch"):
        dbsync.params_by_epoch([param_row(), param_row()])
    # NULL (pre-Dijkstra) stays unknown, never zero.
    assert (
        dbsync.params_by_epoch([param_row(leios_max_eb_txs_size=None)])[7].leios_max_eb_txs_size
        is None
    )


def test_block_projection() -> None:
    b = dbsync.project_block(block_row(), [member()], dbsync.params_by_epoch([param_row()]))
    assert (b.rb_hash, b.previous_hash, b.parent_eb, b.has_leios_cert) == (H, P, E, False)
    assert b.certified_eb_hash is None and b.parent_announcement_known
    assert b.params is not None and b.params is b.parent_params
    (m,) = b.members
    assert (m.txid, m.signed_bytes, m.canonical_slot, m.canonical_rb_hash) == (TXID, 5, 120, H)
    assert m.invalid_hereafter == 500


def test_certifying_block_certifies_the_parent_announcement() -> None:
    row = block_row(has_leios_cert=True, leios_cert_id=3, signer_count=600)
    b = dbsync.project_block(row, [member()], dbsync.params_by_epoch([param_row()]))
    assert b.certified_eb_hash == E
    # 20 slots >= ceil((3*1000 + 4000 + 7000) / 1000) = 14: certified.
    t = timing(b, 1000, True)
    assert (t.outcome, t.envelope, t.minimum_gap_slots) == (
        Outcome.CERTIFIED,
        Envelope.CERTIFIED_CLOSURE,
        14,
    )


@pytest.mark.parametrize(
    ("changes", "match"),
    [
        (dict(has_leios_cert=True), "disagree"),
        (dict(leios_cert_id=3), "disagree"),
        (dict(has_leios_cert=None), "boolean"),
        (dict(tx_count=2), "conservation"),
        (dict(slot_no=Decimal("1.5")), "Nonintegral"),
    ],
)
def test_block_rows_are_checked(changes: dict[str, Any], match: str) -> None:
    with pytest.raises(ValueError, match=match):
        dbsync.project_block(block_row(**changes), [member()], {})


def test_nested_transactions_are_counted_not_folded() -> None:
    nested = member(tx_row_id=100, txid="e" * 64, block_index=0, parent_tx_id=99, cbor=None)
    b = dbsync.project_block(block_row(), [member(), nested], {})
    assert (len(b.members), b.nested_count) == (1, 1)


def test_member_rows_are_checked() -> None:
    with pytest.raises(ValueError, match="Duplicate"):
        dbsync.project_block(block_row(tx_count=2), [member(), member(tx_row_id=100)], {})
    with pytest.raises(ValueError, match="another block"):
        dbsync.project_block(block_row(), [member(block_id=12)], {})


def test_unknown_parent_is_not_no_announcement() -> None:
    row = block_row(
        previous_id=None, previous_hash=None, parent_slot=None, parent_epoch=None, parent_eb=None
    )
    b = dbsync.project_block(row, [member()], dbsync.params_by_epoch([param_row()]))
    assert (b.previous_hash, b.parent_eb, b.parent_announcement_known, b.parent_params) == (
        None,
        None,
        False,
        None,
    )


def test_missing_epoch_params_stay_unknown() -> None:
    b = dbsync.project_block(block_row(), [member()], {})
    assert b.params is None and b.parent_params is None
    assert ProtocolParams().capacities_known is False


def test_plan_guard() -> None:
    ok = [
        {
            "Plan": {
                "Node Type": "Limit",
                "Plans": [{"Node Type": "Index Scan", "Relation Name": "block"}],
            }
        }
    ]
    dbsync.plan_guard(ok)
    bad = [
        {
            "Plan": {
                "Node Type": "Hash Join",
                "Plans": [{"Node Type": "Seq Scan", "Relation Name": "tx"}],
            }
        }
    ]
    with pytest.raises(ValueError, match="scan: tx"):
        dbsync.plan_guard(bad)
    params = [{"Plan": {"Node Type": "Seq Scan", "Relation Name": "epoch_param"}}]
    dbsync.plan_guard(params)  # one row per epoch
    for kind in ("Seq Scan", "Parallel Seq Scan"):
        with pytest.raises(ValueError, match="scan: block"):
            dbsync.plan_guard([{"Plan": {"Node Type": kind, "Relation Name": "block"}}])


def test_queries_name_only_w49_columns() -> None:
    # B-0054 read leios_cert_signers/_signature from block; w49 keeps them in leios_cert.
    assert "leios_cert_signers" not in dbsync.BLOCKS
    assert "FROM public.leios_cert\n   WHERE block_id = b.id LIMIT 2" in dbsync.BLOCKS
    assert all(c in dbsync.PARAMS for c in dbsync.PARAM_COLUMNS)
