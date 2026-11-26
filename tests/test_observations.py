"""Parser contracts, ported from B-0054 ``test_contracts.ParseTests``."""

import json
from typing import Any

import pytest
from builders import HOST, E, H, P, T, raw

from local_mempool_health import observations as o
from local_mempool_health.cbor import eb_body_hash
from local_mempool_health.observations import Action, Channel


def parse(e: dict[str, Any]) -> o.Observation:
    result = o.parse(json.dumps(e).encode(), HOST)
    assert result is not None
    return result


def test_literal_ordered_eb_body_hash() -> None:
    # Independently specified CBOR: a2 5820 aa*32 18f8 5820 bb*32 18fa.
    expected = "1ef59c9dd07c69229ce24a1e4a4d83cd974ebc950e245df7941b98f1c0d8fd26"
    assert eb_body_hash([(H, 248), (P, 250)]) == expected
    assert eb_body_hash([(P, 250), (H, 248)]) != expected
    with pytest.raises(ValueError, match="Word32"):
        eb_body_hash([(H, 2**32)])


def test_deployed_detailed_fork_kind() -> None:
    e = raw("ChainDB.AddBlockEvent.SwitchedToAFork", "TraceAddBlockEvent.SwitchedToAFork")
    e["data"].update(tipBlockHash=H, tipBlockParentHash=P, headers=[dict(hash='"' + H + '"')])
    r = parse(e)
    assert (r.action, r.rb, r.prior_local_tip, r.headers) == (Action.ADOPT, H, P, (H,))
    e["data"]["kind"] = "SwitchedToAFork"
    with pytest.raises(ValueError, match="Adoption namespace/kind"):
        parse(e)


def test_adopted_suffix_cannot_be_count_preserving_shifted() -> None:
    e = raw("ChainDB.AddBlockEvent.AddedToCurrentChain", "AddedToCurrentChain")
    e["data"].update(tipBlockHash=H, tipBlockParentHash=P, headers=[dict(hash=T), dict(hash=H)])
    assert parse(e).headers == (T, H)
    e["data"]["headers"].reverse()
    with pytest.raises(ValueError, match="suffix tip/order"):
        parse(e)


def test_exact_nanoseconds() -> None:
    assert o.timestamp("1970-01-01T00:00:01.000000001Z") == 1000000001
    assert o.timestamp("2026-11-19T17:19:15.160073608Z") == 1795108755160073608
    for bad in ("2026-11-19T17:19:15.0000000001Z", "2026-11-19T17:19:15+00:00"):
        with pytest.raises(ValueError, match="timestamp"):
            o.timestamp(bad)


def test_nanosecond_never_float() -> None:
    e = parse(raw())
    assert type(e.time_ns) is int
    assert e.txids == (T,)
    assert e.occupancy == 1


def test_namespace_kind_rejected() -> None:
    with pytest.raises(ValueError, match="namespace/kind"):
        parse(raw(kind="TraceMempoolRemoveTxs"))


def test_host_enforced() -> None:
    e = raw()
    e["host"] = "another"
    with pytest.raises(ValueError, match="Observer"):
        parse(e)


def test_duplicate_json_and_nonfinite() -> None:
    with pytest.raises(ValueError, match="Duplicate"):
        o.decode(b'{"a":1,"a":2}')
    with pytest.raises(ValueError, match="Nonfinite"):
        o.decode(b'{"a":NaN}')


def test_short_hash_rejected() -> None:
    e = raw()
    e["data"]["tx"]["txIdFull"] = "abcdef"
    with pytest.raises(ValueError, match="full hash"):
        parse(e)


def test_zero_occupancy_not_dropped() -> None:
    e = raw("Mempool.RemoveTxs", "TraceMempoolRemoveTxs")
    e["data"].update(txs=[], mempoolSize=dict(numTxs=0, bytes=0))
    r = parse(e)
    assert (r.txids, r.occupancy) == ((), 0)


def test_bitmap_literal_msb_order() -> None:
    assert o.bitmap_offsets(["0:0x8000000000000001", "2:0x4000000000000000"]) == (0, 63, 129)
    for bad in (["0:0x0"], ["1:0x1", "0:0x1"], ["0:0x1", "0:0x2"]):
        with pytest.raises(ValueError, match="Unordered"):
            o.bitmap_offsets(bad)


def test_typed_schema_domain_and_position() -> None:
    msg: dict[str, Any] = dict(
        txReferenceSchema=2,
        txReferenceDomain=o.SERIALIZED_DOMAIN,
        txEncoding=o.ENCODING,
        txReferences=[dict(index=0, serializedTxHash=H, bytes=248)],
    )
    assert o.typed_refs(msg, True) == ((H, 248),)
    for key, value in [
        ("txReferenceSchema", 2.0),
        ("txReferenceDomain", "ledger"),
        ("txEncoding", "legacy"),
    ]:
        with pytest.raises(ValueError, match="provenance"):
            o.typed_refs(dict(msg, **{key: value}), True)
    msg["txReferences"][0]["index"] = 1
    with pytest.raises(ValueError, match="index/order"):
        o.typed_refs(msg, True)


def test_reply_has_no_fabricated_eb() -> None:
    e = raw("LeiosFetch.Remote.Receive.BlockTxs", "Recv")
    e["data"] = dict(
        kind="Recv",
        msg=dict(
            kind="MsgLeiosBlockTxs",
            numTxs=1,
            txReferenceSchema=2,
            txReferenceDomain=o.SERIALIZED_DOMAIN,
            txEncoding=o.ENCODING,
            txReferences=[dict(serializedTxHash=H, bytes=248)],
        ),
    )
    r = parse(e)
    assert r.eb is None
    assert r.refs == ((H, 248),)
    assert r.channel is Channel.LEIOS_FETCH
    e["data"]["msg"]["numTxs"] = 2
    with pytest.raises(ValueError, match="count mismatch"):
        parse(e)


def test_identity_schema_boundary() -> None:
    tx: dict[str, Any] = dict(
        txIdFull=T,
        txIdentity=dict(
            schema=2,
            encoding=o.ENCODING,
            serializedDomain=o.SERIALIZED_DOMAIN,
            derivation="node-leios-serialization",
            ledgerTxId=T,
            status="mapped",
            serializedTxHash=H,
            bytes=248,
        ),
    )
    assert o.identity(tx) == o.Identity(T, H, 248)
    tx["txIdentity"]["ledgerTxId"] = P
    with pytest.raises(ValueError, match="provenance"):
        o.identity(tx)


def test_manual_requested_vs_invalidated_shape() -> None:
    e = raw("Mempool.ManuallyRemovedTxs", "TraceMempoolManuallyRemovedTxs")
    e["data"].update(txsRemovedFull=[H], txsInvalidated=[dict(txIdFull=T)])
    assert parse(e).txids == (H, T)


@pytest.mark.parametrize(
    ("ns", "data", "channel"),
    [
        (
            "TxSubmission.Remote.Receive.ReplyTxs",
            dict(kind="Recv", msg=dict(kind="MsgReplyTxs", numTxs=1, txIdsFull=[T])),
            Channel.REMOTE_SUBMISSION,
        ),
        ("TxSubmission.LocalServer.ReceivedTx", dict(txIdFull=T), Channel.LOCAL_SUBMISSION),
        (
            "TxSubmission.Local.Receive.SubmitTx",
            dict(msg=dict(txIdFull=T)),
            Channel.LOCAL_SUBMISSION,
        ),
        (
            "BlockFetch.Remote.Receive.Block",
            dict(kind="Recv", msg=dict(kind="MsgBlock", blockHash=H, txIds=[T])),
            Channel.RB_BODY,
        ),
    ],
)
def test_body_channels_are_kept(ns: str, data: dict[str, Any], channel: Channel) -> None:
    e = raw(ns)
    e["data"] = data
    r = parse(e)
    assert (r.txids, r.channel) == ((T,), channel)


def test_eb_membership_must_hash_to_its_identity() -> None:
    refs = [dict(index=0, serializedTxHash=H, bytes=248)]
    msg = dict(
        kind="MsgLeiosBlock",
        ebHash=eb_body_hash([(H, 248)]),
        txReferenceSchema=2,
        txReferenceDomain=o.SERIALIZED_DOMAIN,
        txEncoding=o.ENCODING,
        txReferences=refs,
    )
    e = raw("LeiosFetch.Remote.Receive.Block")
    e["data"] = dict(kind="Recv", msg=msg)
    assert parse(e).refs == ((H, 248),)
    msg["ebHash"] = E
    with pytest.raises(ValueError, match="Ordered EB body identity"):
        parse(e)


def test_unselected_namespace_is_ignored() -> None:
    assert o.parse(json.dumps(dict(raw(), ns="Forge.Loop.StartLeadershipCheck")), HOST) is None
