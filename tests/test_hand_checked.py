"""Examples whose expected values were worked out by hand, not by running any parser.

Each docstring shows the arithmetic, under the w49 (Dijkstra) ledger rules: a
transaction's size S is its original block-format length; an EB charges S with no
overhead and a reference 34 + uint_size(S); an RB body adds 3 + uint_size(n) framing
bytes; max_tx_size limits S - 1. They exercise the RB framing jumps (24 and 256), EB
reference limits, the count ceiling, and channel attribution.
"""

from dataclasses import replace

from builders import PARAMS, E, H, obs
from test_model import run

from local_mempool_health.observations import Action, Channel, Identity, Observation
from local_mempool_health.packing import body_framing, reference_charge
from local_mempool_health.resources import TxResources

S = 10**9
T0 = 1_000 * S  # local receipt of the RB (or of the certified EB)


def tx(i: int, size: int) -> TxResources:
    return TxResources(
        f"{i:064x}",
        signed_bytes=size,
        declared_steps=0,
        declared_memory=0,
        serialized_hash=f"{i + 10**6:064x}",
    )


def anchored(candidates: list[TxResources]) -> list:  # type: ignore[type-arg]
    """Zero occupancy at t=1, then admit each candidate in order."""
    events = [obs(Action.REMOVE, 1, occupancy=0)]
    for n, c in enumerate(candidates, 1):
        events.append(
            obs(
                Action.ADMIT,
                1 + n,
                (c.txid,),
                occupancy=n,
                identities=(Identity(c.txid, c.serialized_hash, c.signed_bytes),),
            )
        )
    return events


def test_rb_framing_jump_at_24_transactions() -> None:
    """22 actual txs of 100 B; three 98 B candidates; max_block_size 2400.

    used = 22*100 + 4 (framing for <=23) = 2204
    1st: 23 txs, framing still 4: 2204 + 98 = 2302 <= 2400  -> selected
    2nd: 24 txs, framing 4 -> 5: 2302 + 98 + 1 = 2401 > 2400 -> joint_capacity
    additions: 1 tx, 98 B; accounting = 2302 - 2298 = 4; remaining = 98; top = 2400
    count ceiling: 23 txs averaging 2298 B. k copies fit while
        k*2298 + 23*framing(k) <= 23*2400 = 55200
        k=23: 52854 + 92 = 52946 fits; k=24: 55152 + 115 = 55267 does not -> 23 (remaining 0)
    Steps and memory are zero, so they impose no bound.
    """
    actual = [tx(i, 100) for i in range(22)]
    candidates = [tx(100 + i, 98) for i in range(3)]
    # No parent announcement, so the RB body is the envelope.
    b = _direct_block(actual, parent_eb=None, params=replace(PARAMS, max_block_size=2400))
    events = [*anchored(candidates), obs(Action.RB, T0, tuple(m.txid for m in actual), rb=H)]
    r = run(b, events, {c.txid: c for c in candidates})
    assert r.additions == dict(count=1, signed_bytes=98, declared_steps=0, declared_memory=0)
    assert (r.accounting_bytes, r.remaining["signed_bytes"], r.top["signed_bytes"]) == (4, 98, 2400)
    assert r.count_projection is not None
    assert r.count_projection.bounds == dict(bytes=23, steps=None, memory=None, references=None)
    assert (r.top["count"], r.remaining["count"]) == (23, 0)


def test_framing_and_reference_boundaries() -> None:
    """CBOR heads: a uint/list length below 24 takes 1 byte, below 256 2, below 65536 3,
    below 2**32 5.

    RB framing 3 + head(n): n=23 -> 4, 24 -> 5, 255 -> 5, 256 -> 6.
    Reference 34 + head(S): S=23 -> 35, 24 -> 36, 255 -> 36, 256 -> 37, 65535 -> 37,
    65536 -> 39.
    """
    assert [body_framing(n) for n in (0, 23, 24, 255, 256)] == [4, 4, 5, 5, 6]
    sizes = (23, 24, 255, 256, 65535, 65536)
    assert [reference_charge(s) for s in sizes] == [35, 36, 36, 37, 37, 39]


def test_rb_framing_jump_at_256_transactions() -> None:
    """255 actual txs of 10 B; two 10 B candidates; max_block_size 2565.

    used = 255*10 + 5 (framing for 24..255) = 2555
    1st: 256 txs, framing 5 -> 6: 2555 + 10 + 1 = 2566 > 2565 -> joint_capacity
    2nd: the same -> joint_capacity
    No additions; remaining = 2565 - 2555 = 10 bytes, but no 10 B transaction fits it.
    """
    actual = [tx(i, 10) for i in range(255)]
    candidates = [tx(1000 + i, 10) for i in range(2)]
    b = _direct_block(actual, parent_eb=None, params=replace(PARAMS, max_block_size=2565))
    events = [*anchored(candidates), obs(Action.RB, T0, tuple(m.txid for m in actual), rb=H)]
    r = run(b, events, {c.txid: c for c in candidates})
    assert r.additions == dict(count=0, signed_bytes=0, declared_steps=0, declared_memory=0)
    assert (r.accounting_bytes, r.remaining["signed_bytes"]) == (5, 10)
    # With one more byte of block, the first candidate fits and the second does not.
    b = _direct_block(actual, parent_eb=None, params=replace(PARAMS, max_block_size=2566))
    r = run(b, events, {c.txid: c for c in candidates})
    assert r.additions == dict(count=1, signed_bytes=10, declared_steps=0, declared_memory=0)


def test_max_tx_size_limits_the_mempool_format() -> None:
    """max_tx_size 1000 limits S - 1: S = 1001 is allowed, S = 1002 is not.

    RB with 1 actual tx of 100 B, max_block_size 10000: both candidates fit by bytes, so
    only the per-transaction limit decides. additions: the 1001 B candidate alone.
    """
    actual = [tx(1, 100)]
    candidates = [tx(2, 1001), tx(3, 1002)]
    b = _direct_block(actual, parent_eb=None)
    events = [*anchored(candidates), obs(Action.RB, T0, (actual[0].txid,), rb=H)]
    r = run(b, events, {c.txid: c for c in candidates})
    assert r.additions == dict(count=1, signed_bytes=1001, declared_steps=0, declared_memory=0)


def test_certified_closure_reference_limit() -> None:
    """Certified EB with two 200 B members; references size 113 (capacity 113 - 5 = 108).

    charge per tx: 200 B (no overhead); reference: 34 + uint_size(200) = 34 + 2 = 36 B
    actual: 400 B, 72 reference bytes
    1st candidate (200 B): 600 B <= 1000, references 108 <= 108 -> selected
    2nd candidate: references 144 > 108 -> joint_capacity
    accounting = 600 - 600 = 0; remaining = 1000 - 600 = 400; 400 + 200 + 400 + 0 = 1000
    count ceiling (n=3, 600 B): bytes k*600 <= 3000 -> 5; references 108*3//108 = 3
    -> ceiling 3, limited by references, remaining 0
    """
    actual = [tx(1, 200), tx(2, 200)]
    candidates = [tx(3, 200), tx(4, 200)]
    params = replace(PARAMS, leios_max_eb_txs_size=1000, leios_max_eb_references_size=113)
    refs = tuple((m.serialized_hash, m.signed_bytes) for m in actual)
    b = _direct_block(actual, has_leios_cert=True, certified_eb_hash=E, params=params)
    events = [
        *anchored(candidates),
        obs(Action.RB, T0 - S, (), rb=H),
        obs(Action.EB, T0, eb=E, refs=refs),
    ]
    r = run(b, events, {c.txid: c for c in candidates})
    assert r.reference_ns == T0
    assert r.additions["count"] == 1
    assert (r.accounting_bytes, r.remaining["signed_bytes"]) == (0, 400)
    assert r.count_projection is not None
    assert r.count_projection.bounds is not None
    assert (r.count_projection.bounds["bytes"], r.count_projection.bounds["references"]) == (5, 3)
    assert r.count_projection.limiting_dimensions == ("references",)
    assert (r.top["count"], r.remaining["count"]) == (3, 0)


def test_preparation_categories_and_channels() -> None:
    """Certified EB received at T0. Members and their first local evidence:

    m1 admitted at T0-1 ns                        -> prior_admission (channel none)
    m2 remote body at T0-5 s                      -> prior_body       (remote_submission)
    m3 Leios fetch +1.5 s (node pair = CBOR hash) -> body_1_2         (leios_fetch)
    m4 Leios fetch +3 s (via canonical CBOR hash) -> body_2_5         (leios_fetch)
    m5 local submission +7 s                      -> body_5_plus      (local_submission)
    m6 nothing                                    -> unknown          (none)
    m7 local submission +0.2 s, fetch +0.1 s      -> body_0_1         (leios_fetch, earlier)
    """
    m = [tx(i, 100) for i in range(1, 8)]
    refs = tuple((x.serialized_hash, x.signed_bytes) for x in m)
    b = _direct_block(m, has_leios_cert=True, certified_eb_hash=E)

    def wire(t: int, x: TxResources) -> Observation:
        refs = ((x.serialized_hash, x.signed_bytes),)
        return obs(Action.WIRE_BODY, t, refs=refs, channel=Channel.LEIOS_FETCH)

    def local(t: int, x: TxResources) -> Observation:
        return obs(Action.BODY, t, (x.txid,), channel=Channel.LOCAL_SUBMISSION)

    events = [
        obs(Action.EB, T0, eb=E, refs=refs),
        obs(Action.ADMIT, T0 - 1, (m[0].txid,)),
        obs(Action.BODY, T0 - 5 * S, (m[1].txid,), channel=Channel.REMOTE_SUBMISSION),
        obs(
            Action.ATTEMPT,
            1,
            (m[2].txid,),
            identities=(Identity(m[2].txid, m[2].serialized_hash, 100),),
        ),
        wire(T0 + 3 * S // 2, m[2]),
        wire(T0 + 3 * S, m[3]),
        local(T0 + 7 * S, m[4]),
        local(T0 + S // 5, m[6]),
        wire(T0 + S // 10, m[6]),
    ]
    r = run(b, events)
    counts = {c: r.groups[c]["count"].known_sum for c in r.groups}
    assert counts == dict(
        prior_admission=1,
        prior_body=1,
        body_0_1=1,
        body_1_2=1,
        body_2_5=1,
        body_5_plus=1,
        unknown=1,
    )
    assert r.channels == dict(
        prior_admission={"none": 1},
        prior_body={"remote_submission": 1},
        body_0_1={"leios_fetch": 1},
        body_1_2={"leios_fetch": 1},
        body_2_5={"leios_fetch": 1},
        body_5_plus={"local_submission": 1},
        unknown={"none": 1},
    )
    assert r.groups["body_2_5"]["signed_bytes"].known_sum == 100


def _direct_block(members, **changes):  # type: ignore[no-untyped-def]
    from builders import block

    return block(members=tuple(members), **changes)
