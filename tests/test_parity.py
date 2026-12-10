"""Parity with the B-0054 implementation (arc-leios-ha ``3e9e7742``).

Random scenarios run through both the vendored B-0054 code and this package; every
scientific field must agree. The new data keeps ``body_2_5`` and ``body_5_plus`` apart
and records body channels; for comparison these are folded back into B-0054's shape.

Agreement here is *regression* evidence only: both sides share a design. The
independent evidence is in ``test_hand_checked.py``.

W1-W3 (design/discussion/w49-model-changes.md, agreed 2026-12-07) moved the core to the w49
rules, where B-0054 no longer applies (W7):

* EB byte accounting (no +3 per transaction, references ``34 + uint_size(S)``), so in
  scenarios packed as a certified closure (every certification-eligible block, certificate
  or not) the packing-derived fields are not compared;
* RB framing from 256 transactions (B-0054 used 5 bytes for every count from 24), so
  where the byte count bound reaches 256 the packing-derived fields are not compared;
* the trace shapes of ``BlockFetch.Remote.Receive.Block`` (``txIdsFull``) and of LeiosFetch
  schema 3, which B-0054's parser cannot read; the real-record tests cover them;
* db-sync's CBOR, now the block format. Resource parity still holds exactly: B-0054's
  synthetic ``0x84 || raw[1:] || flag`` is byte for byte the Dijkstra block format.

Skipped (and so unexecuted) when ``vendor-review/`` is absent; see design/AGENTS.md section 4.
"""

import hashlib
import importlib
import json
import sys
from dataclasses import asdict
from pathlib import Path
from types import ModuleType
from typing import Any

import cbor2
import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from local_mempool_health import observations, resources
from local_mempool_health.calculation import BlockResult, Settings, calculate
from local_mempool_health.chain import Block, ProtocolParams
from local_mempool_health.compact import compact
from local_mempool_health.evidence import Evidence
from local_mempool_health.observations import Action, Channel, Identity, Observation
from local_mempool_health.resources import TxResources
from local_mempool_health.stock import stock_before

pytestmark = pytest.mark.parity

ROOT = Path(__file__).resolve().parents[1]
B0054 = ROOT / "vendor-review/ouroboros-leios-exploration/workers/worktrees/B-0054"
DIRECT = B0054 / "baselining/analytics/direct-log-utilization"
if not DIRECT.is_dir():
    pytest.skip("vendor-review B-0054 checkout absent", allow_module_level=True)


def _load() -> dict[str, ModuleType]:
    # B-0054 imports its siblings lazily (``presentation``), so its directory stays on the
    # path, appended so it cannot shadow anything else.
    sys.path.append(str(DIRECT))
    return {n: importlib.import_module(n) for n in ("parser", "model", "chain", "render")}


OLD = _load()
REVISION = OLD["parser"].REVISION
SYSTEM_START = "2026-10-18T00:00:00Z"
BINDING = dict(node_revision=REVISION, slot_ms=1000, system_start=SYSTEM_START)
SETTINGS = Settings(slot_ms=1000, qualified_node=True, continuity_qualified=True)
S = 10**9
T0 = 10_000 * S


def h(n: int) -> str:
    return hashlib.blake2b(n.to_bytes(8, "big"), digest_size=32).hexdigest()


# Scenario generation -------------------------------------------------------------------

PARAM_KEYS = [f for f in ProtocolParams.__dataclass_fields__ if f != "protocol_major"]


@st.composite
def scenario(draw: st.DrawFn) -> dict[str, Any]:
    n = draw(st.integers(1, 14))
    txs = []
    for i in range(n):
        size = draw(st.integers(1, 400))
        known = draw(st.integers(0, 9)) > 0
        txs.append(
            dict(
                txid=h(i),
                serialized_hash=h(1000 + i),
                signed_bytes=size,
                declared_steps=draw(st.integers(0, 40)) if known else None,
                declared_memory=draw(st.integers(0, 40)) if known else None,
                inputs=sorted(
                    {
                        f"{h(5000 + draw(st.integers(0, 2 * n)))}#0"
                        for _ in range(draw(st.integers(0, 2)))
                    }
                ),
                canonical_slot=draw(st.sampled_from([None, None, None, 90, 200])),
                invalid_before=draw(st.sampled_from([None, None, 50, 150])),
                invalid_hereafter=draw(st.sampled_from([None, None, 110, 300])),
                valid_contract=draw(st.sampled_from([True, True, True, False])),
            )
        )
    members = txs[: draw(st.integers(0, n))]
    for m in members:
        m.update(
            canonical_slot=None, invalid_before=None, invalid_hereafter=None, valid_contract=True
        )
        if m["declared_steps"] is None and draw(st.booleans()):
            m.update(declared_steps=0, declared_memory=0)
    gap = draw(st.integers(10, 20))
    parent_eb = draw(st.sampled_from([None, h(9000)]))
    epoch_boundary = draw(st.integers(0, 9)) == 0
    eligible = parent_eb is not None and gap >= 14 and not epoch_boundary
    cert = eligible and draw(st.booleans())
    params = {k: draw(st.integers(1, 3000)) for k in PARAM_KEYS}
    params.update(
        protocol_major=draw(st.sampled_from([12, 12, 12, 11])),
        leios_announcement_period_length=2000,
        leios_vote_period_length=3000,
        leios_diffusion_period_length=5000,
        leios_max_eb_references_size=draw(st.integers(5, 800)),
    )
    block = dict(
        rb_hash=h(7000),
        previous_hash=h(7001),
        slot_no=100 + gap,
        parent_slot=100,
        epoch_no=2 if epoch_boundary else 1,
        parent_epoch=1,
        block_no=2,
        parent_eb=parent_eb,
        params=params,
        parent_params=params,
        has_leios_cert=cert,
        certified_eb_hash=parent_eb if cert else None,
        members=members,
        nested_count=draw(st.sampled_from([0, 0, 0, 0, 1])),
    )

    events: list[dict[str, Any]] = []

    def ev(action: str, t: int, **kw: Any) -> None:
        events.append(dict(action=action, time_ns=t, **kw))

    rb_receipt = T0 + draw(st.integers(-3, 3)) * S
    if draw(st.integers(0, 4)):
        ev("remove", T0 - 30 * S, ids=[], occupancy=0)
    resident = 0
    for tx in txs:
        choice = draw(st.integers(0, 5))
        t = T0 + draw(st.integers(-20, 8)) * S + draw(st.integers(0, 999))
        if choice <= 2:
            mapped = draw(st.integers(0, 4)) > 0
            identity = [
                tx["txid"],
                tx["serialized_hash"] if mapped else None,
                tx["signed_bytes"] if mapped else None,
            ]
            resident += 1
            ev(
                "admit",
                t,
                ids=[tx["txid"]],
                identities=[identity],
                occupancy=resident if draw(st.integers(0, 6)) else resident + 1,
            )
            if choice == 2:
                resident -= 1
                ev("remove", t + draw(st.integers(0, 3)) * S, ids=[tx["txid"]], occupancy=resident)
        elif choice == 3:
            channel = draw(
                st.sampled_from(
                    ["TxSubmission.Remote.Receive.ReplyTxs", "TxSubmission.LocalServer.ReceivedTx"]
                )
            )
            ev("body", t, ids=[tx["txid"]], namespace=channel)
        elif choice == 4:
            ev("wire_body", t, refs=[[tx["serialized_hash"], tx["signed_bytes"]]])
    member_refs = [[m["serialized_hash"], m["signed_bytes"]] for m in members]

    # Occasionally contradict the chain, so both implementations must reject the same cases.
    def contradict() -> bool:
        return draw(st.integers(0, 24)) == 0

    if draw(st.integers(0, 5)):
        ids = [] if cert else [m["txid"] for m in members]
        if contradict():
            ids = [*ids, h(4242)]
        ev("rb", rb_receipt, rb=block["rb_hash"], ids=ids)
    if parent_eb is not None and draw(st.booleans()):
        refs = (
            list(reversed(member_refs))
            if len(set(map(tuple, member_refs))) > 1 and contradict()
            else member_refs
        )
        ev("eb", rb_receipt + draw(st.integers(-2, 2)) * S, eb=parent_eb, refs=refs)
    if draw(st.booleans()):
        target = draw(st.sampled_from([parent_eb or h(9001), h(9002)]))
        size = len(member_refs) if target == parent_eb else 5
        if size:
            index = size if contradict() else draw(st.integers(0, size - 1))
            ev("fetch", T0, eb=target, indices=[index])
    if draw(st.booleans()):
        ev(
            "adopt",
            rb_receipt + S,
            rb=block["rb_hash"],
            headers=[block["rb_hash"]],
            prior_local_tip=h(4343) if contradict() else block["previous_hash"],
            namespace="ChainDB.AddBlockEvent.AddedToCurrentChain",
        )
    # Eligible blocks are packed as a certified closure, certificate or not.
    return dict(block=block, txs=txs, events=events, eligible=eligible)


# Running both implementations ----------------------------------------------------------

CHANNELS = {
    "TxSubmission.Remote.Receive.ReplyTxs": Channel.REMOTE_SUBMISSION,
    "TxSubmission.LocalServer.ReceivedTx": Channel.LOCAL_SUBMISSION,
}


def run_old(s: dict[str, Any]) -> dict[str, Any]:
    parser, model = OLD["parser"], OLD["model"]
    vectors: dict[str, Any] = {}
    identities: dict[str, Any] = {}
    events = []
    for i, e in enumerate(s["events"]):
        vector = None
        if "refs" in e:
            vector = parser.digest(parser.canonical(e["refs"]).encode())
            vectors[vector] = e["refs"]
        for tx, wire, size in e.get("identities", []):
            if wire is not None:
                identities[wire] = dict(txid=tx, signed_bytes=size)
        payload = dict(
            ids=e.get("ids", []),
            occupancy=e.get("occupancy"),
            identities=e.get("identities", []),
            indices=e.get("indices", []),
        )
        if e["action"] == "adopt":
            payload.update(
                ids=e["headers"], namespace=e["namespace"], prior_local_tip=e["prior_local_tip"]
            )
        events.append(
            dict(
                event_id=i,
                source_id=1,
                offset_bytes=i,
                time_ns=e["time_ns"],
                action=e["action"],
                rb=e.get("rb"),
                eb=e.get("eb"),
                vector_hash=vector,
                payload=payload,
            )
        )
    for m in s["block"]["members"]:
        identities.setdefault(
            m["serialized_hash"], dict(txid=m["txid"], signed_bytes=m["signed_bytes"])
        )
    resources_ = {t["txid"]: dict(t) for t in s["txs"]}
    return model.calculate(
        json.loads(json.dumps(s["block"])),
        events,
        vectors,
        identities,
        resources_,
        BINDING,
        continuity_qualified=True,
    )


def to_resources(t: dict[str, Any]) -> TxResources:
    return TxResources(**{k: tuple(v) if k == "inputs" else v for k, v in t.items()})


def run_new(s: dict[str, Any]) -> BlockResult:
    b = s["block"]
    params = ProtocolParams.from_row(b["params"])
    block = Block(
        rb_hash=b["rb_hash"],
        previous_hash=b["previous_hash"],
        slot_no=b["slot_no"],
        block_no=b["block_no"],
        epoch_no=b["epoch_no"],
        parent_slot=b["parent_slot"],
        parent_epoch=b["parent_epoch"],
        parent_eb=b["parent_eb"],
        has_leios_cert=b["has_leios_cert"],
        certified_eb_hash=b["certified_eb_hash"],
        params=params,
        parent_params=params,
        members=tuple(to_resources(m) for m in b["members"]),
        nested_count=b["nested_count"],
    )
    obs: list[Observation] = []
    for e in s["events"]:
        action = Action(e["action"])
        channel = {Action.RB: Channel.RB_BODY, Action.WIRE_BODY: Channel.LEIOS_FETCH}.get(
            action, CHANNELS.get(e.get("namespace", ""))
        )
        obs.append(
            Observation(
                time_ns=e["time_ns"],
                namespace=e.get("namespace", ""),
                action=action,
                txids=tuple(e.get("ids", [])),
                identities=tuple(Identity(*i) for i in e.get("identities", [])),
                refs=tuple(tuple(r) for r in e.get("refs", [])),
                indices=tuple(e.get("indices", [])),
                headers=tuple(e.get("headers", [])),
                rb=e.get("rb"),
                eb=e.get("eb"),
                occupancy=e.get("occupancy"),
                prior_local_tip=e.get("prior_local_tip"),
                channel=channel,
            )
        )
    evidence = Evidence.from_observations(obs)
    receipts = evidence.rb_receipts.get(block.rb_hash)
    snapshot = None
    if receipts:
        mutations = [(1, i, o) for i, o in enumerate(obs) if o.mutates_stock]
        snapshot = stock_before(mutations, min(t for t, _ in receipts), True)
    return calculate(
        block, evidence, snapshot, {t["txid"]: to_resources(t) for t in s["txs"]}, SETTINGS
    )


def fold(r: BlockResult) -> dict[str, Any]:
    """The new result in B-0054's shape."""
    groups = {c: {m: asdict(t) for m, t in r.groups[c].items()} for c in r.groups}
    groups["body_2_plus"] = {
        m: {
            k: groups["body_2_5"][m][k] + groups["body_5_plus"][m][k]
            for k in ("known_sum", "missing")
        }
        for m in groups["body_2_5"]
    }
    del groups["body_2_5"], groups["body_5_plus"]
    cp = r.count_projection
    projection = (
        None
        if cp is None
        else dict(
            count_capacity=cp.count_capacity,
            count_remaining=cp.count_remaining,
            count_status=cp.status,
            limiting_dimensions=list(cp.limiting_dimensions),
            dimension_count_bounds=cp.bounds or {},
            composition_count=cp.composition_count,
            unknown_reason=cp.unknown_reason,
        )
    )
    return dict(
        groups=groups,
        actual=r.actual,
        additions=r.additions,
        accounting_bytes=r.accounting_bytes,
        remaining=r.remaining,
        top=r.top,
        timing=(
            str(r.timing.outcome),
            r.timing.envelope and str(r.timing.envelope),
            r.timing.minimum_gap_slots,
            r.timing.reason,
        ),
        local_rb_receipt_ns=r.local_rb_receipt_ns,
        reference_ns=r.reference_ns,
        local_adoption_ns=r.local_adoption_ns,
        stock=dict(
            qualified=r.stock.qualified,
            anchor_ns=r.stock.anchor_ns,
            observed_occupancy=r.stock.observed_occupancy,
            ambiguous_ids=list(r.stock.ambiguous_ids),
            reason=r.stock.reason,
        ),
        candidate_count=r.candidate_count,
        missing_resource_candidates=r.missing_resource_candidates,
        unresolved_fetch_references=r.unresolved_fetch_references,
        nested_count=r.nested_count,
        count_projection=projection,
    )


def shape(old: dict[str, Any]) -> dict[str, Any]:
    t = old["timing"]
    return dict(
        groups=old["groups"],
        actual=old["actual"],
        additions=old["additions"],
        accounting_bytes=old["accounting_bytes"],
        remaining=old["remaining"],
        top=old["top"],
        timing=(t["outcome"], t["envelope"], t["minimum_gap_slots"], t["reason"]),
        local_rb_receipt_ns=old["local_rb_receipt_ns"],
        reference_ns=old["reference_ns"],
        local_adoption_ns=old["local_adoption_ns"],
        stock={
            k: old["stock"][k]
            for k in ("qualified", "anchor_ns", "observed_occupancy", "ambiguous_ids", "reason")
        },
        candidate_count=old["candidate_count"],
        missing_resource_candidates=old["missing_resource_candidates"],
        unresolved_fetch_references=old["unresolved_fetch_references"],
        nested_count=old["nested_count"],
        # "assumption" is a constant sentence; the new code keeps it in the docstring.
        count_projection=old["count_projection"]
        and {k: v for k, v in old["count_projection"].items() if k != "assumption"},
    )


def outcome(fn: Any, s: dict[str, Any]) -> tuple[str, Any]:
    try:
        return "ok", fn(s)
    except ValueError as e:
        return "error", str(e)


TALLY: dict[str, int] = {}

#: Fields produced by byte accounting, which W3 changed for certified-closure envelopes.
PACKING_FIELDS = ("additions", "accounting_bytes", "remaining", "top", "count_projection")


@settings(max_examples=3000, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(scenario())
def test_calculation_parity(s: dict[str, Any]) -> None:
    certified = bool(s["eligible"])
    old_kind, old = outcome(run_old, s)
    new_kind, new = outcome(run_new, s)
    if certified and old_kind != new_kind:
        # Only byte accounting may differ; the new side's verdict stands on the w49 rules.
        TALLY["certified_accounting_divergence"] = (
            TALLY.get("certified_accounting_divergence", 0) + 1
        )
        return
    assert (old_kind, new_kind) in {("ok", "ok"), ("error", "error")}, (old, new)
    if old_kind == "error":
        assert old == new
        TALLY["error"] = TALLY.get("error", 0) + 1
        return
    folded, expected = fold(new), shape(old)
    # B-0054 framed any RB of 24 or more transactions with 5 bytes; from 256 the list head
    # takes 3 bytes, so a byte bound that reaches 256 follows the w49 framing instead.
    projection = old.get("count_projection") or {}
    framing_256 = ((projection.get("dimension_count_bounds") or {}).get("bytes") or 0) >= 256
    if framing_256:
        TALLY["rb_framing_256"] = TALLY.get("rb_framing_256", 0) + 1
    if certified or framing_256:
        for k in PACKING_FIELDS:
            del folded[k], expected[k]
    assert {k: v for k, v in folded.items() if v != expected[k]} == {
        k: v for k, v in expected.items() if v != folded[k]
    }
    key = "additions_known" if new.additions["count"] is not None else "additions_unknown"
    TALLY[key] = TALLY.get(key, 0) + 1
    if certified or framing_256:
        if certified:
            TALLY["certified"] = TALLY.get("certified", 0) + 1
        return
    # The renderer input must also agree, cell for cell.
    old_compact = OLD["render"].compact_input([old]).scientific_rows()
    new_compact = compact([new], observations.timestamp(SYSTEM_START), 1000).scientific_rows()
    assert new_compact == old_compact


def test_parity_scenarios_cover_the_interesting_paths() -> None:
    """Guard against a generator that only ever exercises one branch."""
    test_calculation_parity()
    print("parity outcomes:", TALLY)
    assert TALLY.get("additions_known", 0) > 100, TALLY
    assert TALLY.get("additions_unknown", 0) > 100, TALLY
    assert TALLY.get("error", 0) > 10, TALLY
    assert TALLY.get("certified", 0) > 50, TALLY


# Parser and CBOR parity ----------------------------------------------------------------


def corpus() -> list[dict[str, Any]]:
    """One line per selected namespace whose shape w49 left unchanged (see module doc)."""
    from builders import raw

    lines = []
    for ns, data in [
        ("Mempool.AddedTx", None),
        (
            "Mempool.RemoveTxs",
            dict(
                kind="TraceMempoolRemoveTxs",
                txs=[dict(tx=dict(txIdFull=h(1)))],
                mempoolSize=dict(numTxs=0, bytes=0),
            ),
        ),
        (
            "Mempool.ManuallyRemovedTxs",
            dict(
                kind="TraceMempoolManuallyRemovedTxs",
                txsRemovedFull=[h(2)],
                txsInvalidated=[dict(txIdFull=h(3))],
            ),
        ),
        (
            "TxSubmission.Remote.Receive.ReplyTxs",
            dict(kind="Recv", msg=dict(kind="MsgReplyTxs", numTxs=2, txIdsFull=[h(1), h(2)])),
        ),
        ("TxSubmission.LocalServer.ReceivedTx", dict(txIdFull=h(4))),
        (
            "ChainDB.AddBlockEvent.AddedToCurrentChain",
            dict(
                kind="AddedToCurrentChain",
                tipBlockHash=h(8),
                tipBlockParentHash=h(9),
                headers=[dict(hash=h(8))],
            ),
        ),
        ("ChainSync.Client.RolledBack", dict()),
        ("Forge.Loop.Ignored", dict()),
    ]:
        line = raw(ns)
        if data is not None:
            line["data"] = data
        lines.append(line)
    return lines


@pytest.mark.parametrize("line", corpus(), ids=lambda line: line["ns"])
def test_parser_parity(line: dict[str, Any]) -> None:
    from builders import HOST

    encoded = json.dumps(line).encode()
    old = OLD["parser"].project(encoded, HOST, REVISION)
    new = observations.parse(encoded, HOST)
    if old is None:
        assert new is None
        return
    assert new is not None
    assert (new.time_ns, str(new.action), new.rb, new.eb, new.occupancy) == (
        old["time_ns"],
        old["action"],
        old["rb"],
        old["eb"],
        old["occupancy"],
    )
    assert list(new.headers if new.action is Action.ADOPT else new.txids) == old["ids"]
    assert [[i.txid, i.serialized_hash, i.signed_bytes] for i in new.identities] == old[
        "identities"
    ]
    assert [list(r) for r in new.refs] == old["refs"]
    assert list(new.indices) == old["indices"]


@settings(max_examples=500, deadline=None)
@given(
    inputs=st.lists(
        st.tuples(st.binary(min_size=32, max_size=32), st.integers(0, 300)), max_size=4
    ),
    budgets=st.lists(st.tuples(st.integers(0, 2**40), st.integers(0, 2**40)), max_size=3),
    as_map=st.booleans(),
    as_set=st.booleans(),
    valid=st.booleans(),
)
def test_resource_parity(
    inputs: list[tuple[bytes, int]],
    budgets: list[tuple[int, int]],
    as_map: bool,
    as_set: bool,
    valid: bool,
) -> None:
    ins: Any = [list(i) for i in inputs]
    if as_set:
        ins = cbor2.CBORTag(258, ins)
    redeemers: Any = [[0, i, 0, list(b)] for i, b in enumerate(budgets)]
    if as_map:
        redeemers = {(0, i): [0, list(b)] for i, b in enumerate(budgets)}
    body = cbor2.dumps({0: ins, 2: 1000})
    raw = b"\x83" + body + cbor2.dumps({5: redeemers} if budgets else {}) + b"\xf6"
    row = dict(
        txid=hashlib.blake2b(body, digest_size=32).hexdigest(),
        cbor=raw,
        size=len(raw),
        valid_contract=valid,
    )
    # B-0054 read the prototype's mempool-format row; w49 db-sync stores the block format,
    # which is what B-0054 built from it to hash.
    block_format = b"\x84" + raw[1:] + (b"\xf5" if valid else b"\xf4")
    old = OLD["chain"].resource(dict(row))
    new = resources.from_row(dict(row, cbor=block_format))
    assert (
        new.signed_bytes,
        new.serialized_hash,
        new.declared_steps,
        new.declared_memory,
        list(new.inputs),
        new.body_bytes,
        new.reason,
    ) == (
        old["signed_bytes"],
        old["serialized_hash"],
        old["declared_steps"],
        old["declared_memory"],
        old["inputs"],
        old["body_bytes"],
        old["resource_reason"],
    )


# Figure parity -------------------------------------------------------------------------


def structure(fig: Any) -> dict[str, Any]:
    """Everything drawn, as in B-0054 ``test_shared_renderer.structure``."""
    fig.canvas.draw()
    return dict(
        axes=[
            dict(
                bounds=list(ax.get_position().bounds),
                ylim=ax.get_ylim(),
                ylabel=ax.get_ylabel(),
                patches=[
                    (
                        p.get_gid(),
                        p.get_x(),
                        p.get_y(),
                        p.get_width(),
                        p.get_height(),
                        p.get_hatch(),
                        p.get_facecolor(),
                    )
                    for p in ax.patches
                ],
                lines=[(p.get_gid(), list(p.get_xdata()), list(p.get_ydata())) for p in ax.lines],
                ticks=[t.get_text() for t in ax.get_xticklabels()],
            )
            for ax in fig.axes
        ],
        legends=[[t.get_text() for t in legend.get_texts()] for legend in fig.legends],
        numbers=[t.get_text() for t in fig.axes[0].child_axes[0].get_xticklabels()],
        texts=[t.get_text() for t in fig.texts],
    )


def test_figure_parity_on_archived_production_view() -> None:
    """The copied renderer draws the accepted 181-block production view identically."""
    import importlib.util

    import matplotlib.pyplot as plt

    from local_mempool_health import figure as new_figure

    history = DIRECT.parent / "single-relay-stock-flow/disruption-20261104"
    spec = importlib.util.spec_from_file_location(
        "historical_production_view", history / "production-view/render_production.py"
    )
    assert spec is not None and spec.loader is not None
    historical = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(historical)
    actual, data = historical.load_inputs(
        history / "completion/plot-data.json", history / "count-capacity/count-data.json"
    )
    blocks, keyed, rows, _cells, _ = historical.prepare(actual, data)
    outcomes, _ = historical.current_outcomes(blocks, data)
    old = historical.compact_input(blocks, keyed, rows, outcomes)
    new = new_figure.CompactFigure(
        tuple(
            new_figure.Column(
                c.rb_hash,
                c.block_no,
                c.canonical_ns,
                c.canonical_time_utc,
                c.outcome,
                tuple(new_figure.Cell(**asdict(x)) for x in c.cells),
            )
            for c in old.columns
        ),
        old.note,
    )
    assert new.scientific_rows() == old.scientific_rows()
    with plt.rc_context(historical.SETTINGS):
        first, first_usage = historical.figure(old)
        second, second_usage = new_figure.figure(new)
    try:
        assert structure(second) == structure(first)
        assert second_usage == first_usage
    finally:
        plt.close("all")
    assert new_figure.SETTINGS == historical.SETTINGS
