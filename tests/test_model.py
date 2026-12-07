"""Stock, timing, resources and calculation contracts, ported from B-0054 ``test_contracts``."""

import hashlib
from dataclasses import replace
from decimal import Decimal

import pytest
from builders import SETTINGS, E, H, P, T, admit, block, obs

from local_mempool_health import resources
from local_mempool_health.calculation import BlockResult, Tally, calculate, category
from local_mempool_health.chain import ProtocolParams
from local_mempool_health.evidence import Evidence
from local_mempool_health.observations import Action, Identity
from local_mempool_health.resources import TxResources
from local_mempool_health.stock import StockState, stock_before
from local_mempool_health.timing import Outcome, timing


def stock(observations, cutoff, continuity=True):  # type: ignore[no-untyped-def]
    return stock_before([(1, o.time_ns, o) for o in observations], cutoff, continuity)


# Stock ---------------------------------------------------------------------------------


def test_no_assumed_empty_initial_pool() -> None:
    s = stock([], 100)
    assert not s.qualified
    assert s.observed_occupancy is None


def test_anchor_then_admit_literal() -> None:
    events = [obs(Action.REMOVE, 1, occupancy=0), admit(2, T, occupancy=1)]
    s = stock(events, 3)
    assert s.qualified
    assert list(s.resident) == [T]
    assert not stock(events, 3, continuity=False).qualified


def test_out_of_order_input_and_exclusive_cutoff() -> None:
    events = [admit(2, T, occupancy=1), obs(Action.REMOVE, 1, occupancy=0)]
    assert stock(events, 2).resident == {}
    assert list(stock(events, 3).resident) == [T]


def test_equal_nanosecond_opposite_transitions_unknown() -> None:
    events = [obs(Action.REMOVE, 1, occupancy=0), admit(2, T), obs(Action.REMOVE, 2, (T,))]
    s = stock(events, 3)
    assert not s.qualified
    assert s.ambiguous_ids == (T,)


def test_reset_discards_qualifying_anchor() -> None:
    s = stock([obs(Action.REMOVE, 1, occupancy=0), obs(Action.CAPTURE_BOUNDARY, 2)], 3)
    assert not s.qualified
    assert s.anchor_ns is None


def test_occupancy_mismatch_cannot_qualify() -> None:
    assert not stock([obs(Action.REMOVE, 1, occupancy=0), admit(2, T, occupancy=2)], 3).qualified


def test_admission_cannot_report_zero_occupancy() -> None:
    with pytest.raises(ValueError, match="zero occupancy"):
        StockState(True).apply(admit(1, T, occupancy=0))


# Categories ----------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("reference", "admission", "body", "expected"),
    [
        (100, 99, 101, "prior_admission"),
        (100, None, 99, "prior_body"),
        (100, None, 100, "body_0_1"),
        (100, None, 1_000_000_100, "body_1_2"),
        (100, None, 2_000_000_100, "body_2_5"),
        (100, None, 4_999_999_999 + 100, "body_2_5"),
        (100, None, 5_000_000_100, "body_5_plus"),
        (100, None, None, "unknown"),
        (None, 1, 1, "unknown"),
        (100, 100, None, "unknown"),  # admitted at, not before, the reference: see review S5
    ],
)
def test_category_boundaries(
    reference: int | None, admission: int | None, body: int | None, expected: str
) -> None:
    assert category(reference, admission, body) == expected


# Timing --------------------------------------------------------------------------------


def test_guarded_13_14_boundary() -> None:
    assert timing(block(13), 1000, True).outcome is Outcome.FORBIDDEN_BY_TIMING
    assert timing(block(14), 1000, True).outcome is Outcome.NOT_CERTIFIED_ELIGIBLE
    assert timing(block(14), 1000, False).outcome is Outcome.UNAVAILABLE


def test_dynamic_periods_not_fixed_fourteen() -> None:
    b = block(14)
    assert b.parent_params is not None
    b = replace(b, parent_params=replace(b.parent_params, leios_vote_period_length=4000))
    r = timing(b, 1000, True)
    assert r.minimum_gap_slots == 15
    assert r.outcome is Outcome.FORBIDDEN_BY_TIMING


def test_current_certificate_exact_parent_and_no_shift() -> None:
    b = block(has_leios_cert=True, certified_eb_hash=E)
    assert timing(b, 1000, True).outcome is Outcome.CERTIFIED
    with pytest.raises(ValueError, match="exact parent"):
        timing(replace(b, certified_eb_hash=P), 1000, True)


def test_epoch_and_unknown_certificate() -> None:
    b = block(epoch_no=2)
    assert timing(b, 1000, True).outcome is Outcome.EPOCH_BOUNDARY
    assert timing(replace(b, has_leios_cert=None), 1000, True).outcome is Outcome.UNAVAILABLE


def test_other_protocol_major_is_unavailable() -> None:
    assert (
        timing(block(params=ProtocolParams.from_row({"protocol_major": 13})), 1000, True).outcome
        is Outcome.UNAVAILABLE
    )


# Resources -----------------------------------------------------------------------------


def test_postgresql_numeric_validity_is_exact_integer() -> None:
    r = resources.from_row(dict(txid=T, cbor=None, invalid_before=Decimal("9007199254740993")))
    assert r.invalid_before == 9007199254740993
    assert type(r.invalid_before) is int
    with pytest.raises(ValueError, match="Nonintegral database resource field"):
        resources.from_row(dict(txid=T, cbor=None, invalid_before=Decimal("1.5")))


def test_cbor_body_signed_and_declared_zero_distinct() -> None:
    # Block format [body {}, witnesses {}, no auxiliary data, valid]: 84 a0 a0 f6 f5.
    raw = bytes.fromhex("84a0a0f6f5")
    txid = hashlib.blake2b(bytes.fromhex("a0"), digest_size=32).hexdigest()
    r = resources.from_row(dict(cbor=raw, size=4, valid_contract=True, txid=txid))
    # Body 1 byte; mempool format 4 (no flag); original bytes 5; no redeemers, so 0 declared.
    assert (r.body_bytes, r.mempool_serialized_bytes, r.signed_bytes, r.declared_memory) == (
        1,
        4,
        5,
        0,
    )
    assert r.serialized_hash == hashlib.blake2b(raw, digest_size=32).hexdigest()
    with pytest.raises(ValueError, match="ledger identity"):
        resources.from_row(dict(cbor=raw, size=4, valid_contract=True, txid=T))
    assert resources.from_row(dict(cbor=None, txid=T)).declared_memory is None


@pytest.mark.parametrize(
    ("cbor", "size", "valid", "match"),
    [
        ("83a0a0f6", 4, True, "Unqualified"),  # the prototype's mempool-format row
        ("84a0a0f6f5", 5, True, "size/trailing"),  # tx.size is the mempool format, S - 1
        ("84a0a0f6f5", 4, False, "flag disagrees"),
        ("84a0a0f6f500", 4, True, "size/trailing"),
    ],
)
def test_cbor_representation_is_checked(cbor: str, size: int, valid: bool, match: str) -> None:
    txid = hashlib.blake2b(bytes.fromhex("a0"), digest_size=32).hexdigest()
    with pytest.raises(ValueError, match=match):
        resources.from_row(
            dict(cbor=bytes.fromhex(cbor), size=size, valid_contract=valid, txid=txid)
        )


# A real transaction (Musashi, slot 416072), as db-sync leios-w49 stored it, and the
# identity pair the w49a relay logged when it admitted it. The two come from different
# programs; from_row must reproduce the node's hash and size from db-sync's bytes.
REAL_TX = bytes.fromhex(
    "84a300d90102828258204114f394ab8053e4c90bbf3dc9405f9a02ec8ba0cc16c1683ce156ab94f597"
    "99008258207be08ce6507e69902f60d03a3e27ed342d0c14423fd4cd9835c4bdc4192e24e618400181"
    "82581d6032009832a7fb73319574e1ab2093225dcd72801cf6ddf583acd825e61b0000000aa6a09c2d"
    "021a0002aa69a100d90102818258204e84bc5e4e14ba64531bab8db8a4cb00155805b5018ef9b41def"
    "6378b90078d05840ab252e9a39b78359ed26218e11986eb6fdf76b41f7f8470f8c54cd219b9a88cd39"
    "53d935caae68ea12f82203d373acc7c3f92850ceb4c8db036b4210ea74600af6f5"
)


def test_real_dbsync_row_matches_the_node_identity_pair() -> None:
    r = resources.from_row(
        dict(
            cbor=REAL_TX,
            size=237,
            valid_contract=True,
            txid="6c4f7029370091950d187b93f346d6b0b8664ac6f69015607f9bcb86cefcc59c",
        )
    )
    assert (r.serialized_hash, r.signed_bytes) == (
        "41285abdb24e806eb9508793dc914f0611c24e8273ffdd84bffa46bf621b6806",
        238,
    )
    assert (r.mempool_serialized_bytes, r.declared_steps, r.declared_memory) == (237, 0, 0)
    assert len(r.inputs) == 2


def test_nested_resource_is_not_top_level_zero() -> None:
    r = resources.from_row(dict(txid=T, parent_tx_id=100, cbor=b"anything"))
    assert r.signed_bytes is None
    assert r.reason == "nested_transaction_not_modeled"


# Calculation ---------------------------------------------------------------------------


def run(b, observations=(), resources_=None, settings=SETTINGS):  # type: ignore[no-untyped-def]
    evidence = Evidence.from_observations(observations)
    receipts = evidence.rb_receipts.get(b.rb_hash)
    snapshot = None
    if receipts:
        mutations = [(1, o.time_ns, o) for o in observations if o.mutates_stock]
        snapshot = stock_before(
            mutations, min(t for t, _ in receipts), settings.continuity_qualified
        )
    return calculate(b, evidence, snapshot, resources_ or {}, settings)


def test_fork_old_tip_is_not_new_canonical_parent() -> None:
    e = obs(
        Action.ADOPT,
        1,
        rb=H,
        headers=(H,),
        prior_local_tip=E,
        namespace="ChainDB.AddBlockEvent.SwitchedToAFork",
    )
    assert run(block(), [e]).local_adoption_ns == 1
    e = replace(e, namespace="ChainDB.AddBlockEvent.AddedToCurrentChain")
    with pytest.raises(ValueError, match="Local adoption exact parent"):
        run(block(), [e])


def test_indexed_fetch_resolves_late_but_not_body() -> None:
    fetch = obs(Action.FETCH, 1, eb=E, indices=(0,))
    assert run(block(), [fetch]).unresolved_fetch_references == 1
    eb = obs(Action.EB, 2, eb=E, refs=((H, 248),))
    r = run(block(), [fetch, eb])
    assert r.unresolved_fetch_references == 0
    assert r.reference_ns is None
    with pytest.raises(ValueError, match="outside EB"):
        run(block(), [replace(fetch, indices=(1,)), eb])


def test_unknown_additions_not_zero() -> None:
    r = run(block())
    assert r.additions["count"] is None
    assert r.actual["count"] == 0


def _result() -> BlockResult:
    return run(block())


def test_conservation_negative() -> None:
    r = _result()
    r.actual["count"] = 1
    with pytest.raises(ValueError, match="conservation"):
        r.validate()


def test_negative_units_do_not_pass_conservation() -> None:
    r = _result()
    r.groups["unknown"]["count"] = Tally(-1, 0)
    r.actual["count"] = -1
    with pytest.raises(ValueError, match="Nonnegative integer"):
        r.validate()


def test_integer_plot_segment_conservation() -> None:
    r = _result()
    r.additions["count"], r.remaining["count"], r.top["count"] = 1, 1, 1
    with pytest.raises(ValueError, match="Plot segment conservation"):
        r.validate()


def test_unknown_candidate_stays_in_denominator() -> None:
    member = TxResources(T, signed_bytes=5, declared_steps=0, declared_memory=0, serialized_hash=H)
    b = block(members=(member,))
    events = [
        obs(Action.REMOVE, 1, occupancy=0),
        admit(2, T, occupancy=1, identity=(H, 5)),
        admit(3, P, occupancy=2, identity=(E, 5)),
        obs(Action.RB, 10, (T,), rb=H),
    ]
    r = run(b, events, {T: member})
    assert (r.candidate_count, r.missing_resource_candidates) == (2, 1)
    assert r.additions["count"] is None
    assert r.additions_unknown_reason == "candidate_missing_resources"
    assert r.actual["count"] == 1


def test_direct_rb_membership_must_match_chain() -> None:
    with pytest.raises(ValueError, match="Direct raw RB membership"):
        run(block(), [obs(Action.RB, 10, (T,), rb=H)])


def test_conflicting_identity_bridge_rejected() -> None:
    member = TxResources(T, signed_bytes=5, declared_steps=0, declared_memory=0, serialized_hash=H)
    pair = obs(Action.ATTEMPT, 1, (P,), identities=(Identity(P, H, 5),))
    with pytest.raises(ValueError, match="identity bridge conflict"):
        run(block(members=(member,)), [pair])
