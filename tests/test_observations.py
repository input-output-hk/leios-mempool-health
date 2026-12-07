"""Parser contracts, ported from B-0054 ``test_contracts.ParseTests`` and moved to the
w49a relay's schema-3 output (``node/patches``)."""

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
    # The ledger's EbReferences rejects duplicate keys and an empty map.
    with pytest.raises(ValueError, match="Duplicate EB member"):
        eb_body_hash([(H, 248), (H, 248)])
    with pytest.raises(ValueError, match="Empty EB"):
        eb_body_hash([])


# A real record from the w49a relay (2026-12-07): a one-member EB of 38 bytes,
# a1 5820 <hash> 19 0644, whose hash the node computed, not this code.
REAL_EB = dict(
    ebBytesSize=38,
    ebHash="aabd6abe4310cb12f400fead1d2d79e8afb26a19ff9be1816904d51c6ef01a69",
    kind="MsgLeiosBlock",
    txEncoding="ledger-original-transaction",
    txReferenceDomain="blake2b-256-serialized-transaction",
    txReferenceSchema=3,
    txReferences=[
        dict(
            bytes=1604,
            index=0,
            serializedTxHash="91b2768fe751571ccfcdf2923d3ee4b76abdb02076c58c8828042b516bfc62ae",
        )
    ],
)

# A real request from the same relay, across the chunk 3/4 boundary.
REAL_REQUEST = dict(
    bitmaps=["3:0x000000000000003f", "4:0xf800000000000000"],
    ebHash="ffff641edb0b85339fde80deb8e1335f496e7e044374f5564d91a509bd06bf4e",
    ebSlot=322847,
    kind="MsgLeiosBlockTxsRequest",
    numTxs=11,
    txEncoding="ledger-original-transaction",
    txIndices=list(range(250, 261)),
    txReferenceDomain="blake2b-256-serialized-transaction",
    txReferenceSchema=3,
)


def test_real_w49a_eb_hashes_to_the_node_hash() -> None:
    e = raw("LeiosFetch.Remote.Receive.Block")
    e["data"] = dict(kind="Recv", msg=REAL_EB)
    r = parse(e)
    assert r.eb == REAL_EB["ebHash"]
    assert r.refs == (("91b2768fe751571ccfcdf2923d3ee4b76abdb02076c58c8828042b516bfc62ae", 1604),)


def test_undecodable_eb_is_an_error_not_empty() -> None:
    msg = {k: v for k, v in REAL_EB.items() if k != "txReferences"}
    msg["txReferencesError"] = "DecoderFailure"
    e = raw("LeiosFetch.Remote.Receive.Block")
    e["data"] = dict(kind="Recv", msg=msg)
    with pytest.raises(ValueError, match="could not decode"):
        parse(e)


def test_real_w49a_request_positions() -> None:
    e = raw("LeiosFetch.Remote.Send.BlockTxsRequest")
    e["data"] = dict(kind="Send", msg=REAL_REQUEST)
    r = parse(e)
    assert (r.action, r.eb, r.indices) == (
        Action.FETCH,
        REAL_REQUEST["ebHash"],
        tuple(range(250, 261)),
    )


@pytest.mark.parametrize(
    ("change", "match"),
    [
        (dict(txIndices=[*range(250, 260), 262]), "disagree with the bitmaps"),
        (dict(txIndices=[251, 250]), "ascending"),
        (dict(txIndices=[]), "Missing requested positions"),
        (dict(numTxs=12), "count mismatch"),
        (dict(txReferenceSchema=2), "provenance"),
    ],
)
def test_request_positions_are_checked(change: dict[str, Any], match: str) -> None:
    e = raw("LeiosFetch.Remote.Send.BlockTxsRequest")
    e["data"] = dict(kind="Send", msg=dict(REAL_REQUEST, **change))
    with pytest.raises(ValueError, match=match):
        parse(e)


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
        txReferenceSchema=3,
        txReferenceDomain=o.SERIALIZED_DOMAIN,
        txEncoding=o.ENCODING,
        txReferences=[dict(index=0, serializedTxHash=H, bytes=248)],
    )
    assert o.typed_refs(msg, True) == ((H, 248),)
    for key, value in [
        ("txReferenceSchema", 3.0),
        ("txReferenceSchema", 2),  # the prototype's re-encoded domain
        ("txReferenceDomain", "ledger"),
        ("txEncoding", "leios-block-transaction"),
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
            txReferenceSchema=3,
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
            schema=3,
            encoding=o.ENCODING,
            serializedDomain=o.SERIALIZED_DOMAIN,
            derivation="mempool-original-bytes",
            ledgerTxId=T,
            status="mapped",
            serializedTxHash=H,
            bytes=248,
        ),
    )
    assert o.identity(tx) == o.Identity(T, H, 248)
    for key, value in [
        ("ledgerTxId", P),
        ("schema", 2),
        ("derivation", "node-leios-serialization"),
        ("encoding", "leios-block-transaction"),
    ]:
        bad = dict(tx, txIdentity=dict(tx["txIdentity"], **{key: value}))
        with pytest.raises(ValueError, match="provenance"):
            o.identity(bad)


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
            dict(kind="Recv", msg=dict(kind="MsgBlock", blockHash=H, txIdsFull=[T])),
            Channel.RB_BODY,
        ),
    ],
)
def test_body_channels_are_kept(ns: str, data: dict[str, Any], channel: Channel) -> None:
    e = raw(ns)
    e["data"] = data
    r = parse(e)
    assert (r.txids, r.channel) == ((T,), channel)


@pytest.mark.parametrize(
    ("extra", "match"),
    [
        (dict(), "Missing RB transaction ids"),  # stock w49: blockHash and blockSize only
        (dict(txIds=[T]), "Missing RB transaction ids"),  # the prototype's field
        (dict(txIdsUnavailable="era-without-ledger-transaction-ids"), "unavailable"),
    ],
)
def test_rb_body_without_full_ids_is_an_error(extra: dict[str, Any], match: str) -> None:
    e = raw("BlockFetch.Remote.Receive.Block")
    e["data"] = dict(kind="Recv", msg=dict(kind="MsgBlock", blockHash=H, blockSize=971, **extra))
    with pytest.raises(ValueError, match=match):
        parse(e)


def test_empty_rb_body_is_kept_as_empty() -> None:
    e = raw("BlockFetch.Remote.Receive.Block")
    e["data"] = dict(kind="Recv", msg=dict(kind="MsgBlock", blockHash=H, txIdsFull=[]))
    r = parse(e)
    assert (r.action, r.rb, r.txids) == (Action.RB, H, ())


def test_eb_membership_must_hash_to_its_identity() -> None:
    refs = [dict(index=0, serializedTxHash=H, bytes=248)]
    msg = dict(
        kind="MsgLeiosBlock",
        ebHash=eb_body_hash([(H, 248)]),
        txReferenceSchema=3,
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
