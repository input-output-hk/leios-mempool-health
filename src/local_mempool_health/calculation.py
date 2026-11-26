"""Per-block calculation: how the observer had prepared each canonical member, and what
hypothetical resource-only packing of its local mempool could have added.

Preparation is relative to the block's *reference* time at this observer: receipt of
the certified EB's membership for a certified RB, otherwise receipt of the RB body.

=====================  =============================================================
category               meaning (``admission``/``body``: first local times)
=====================  =============================================================
``prior_admission``    admitted to the local mempool before the reference time
``prior_body``         not admitted before, but a body arrived before the reference
``body_0_1``           first body ``[0, 1)`` s after the reference
``body_1_2``           ``[1, 2)`` s
``body_2_5``           ``[2, 5)`` s
``body_5_plus``        ``>= 5`` s
``unknown``            no reference time, or no body evidence at all
=====================  =============================================================

The figure still draws ``body_2_5`` and ``body_5_plus`` together as "≥ 2 s".
"""

from collections.abc import Mapping
from dataclasses import asdict, dataclass, field, replace
from typing import Any

from .chain import Block
from .evidence import Evidence
from .observations import Channel
from .packing import METRICS, RESOURCES, Candidate, CountProjection, Packing, count_projection, pack
from .resources import TxResources
from .stock import NO_RECEIPT, StockSnapshot
from .timing import Timing, timing

SECOND = 10**9
CATEGORIES = (
    "prior_admission",
    "prior_body",
    "body_0_1",
    "body_1_2",
    "body_2_5",
    "body_5_plus",
    "unknown",
)
NO_BODY = "none"  # channel attribution when no body was observed


def category(reference: int | None, admission: int | None, body: int | None) -> str:
    if reference is None:
        return "unknown"
    if admission is not None and admission < reference:
        return "prior_admission"
    if body is None:
        return "unknown"
    delta = body - reference
    if delta < 0:
        return "prior_body"
    if delta < 1 * SECOND:
        return "body_0_1"
    if delta < 2 * SECOND:
        return "body_1_2"
    if delta < 5 * SECOND:
        return "body_2_5"
    return "body_5_plus"


def first_channel(bodies: Mapping[Channel, int]) -> tuple[int | None, str]:
    """Earliest body time and its channel (ties go to the first listed ``Channel``)."""
    if not bodies:
        return None, NO_BODY
    channel = min(bodies, key=lambda c: (bodies[c], list(Channel).index(c)))
    return bodies[channel], str(channel)


@dataclass(frozen=True)
class Settings:
    slot_ms: int
    #: The observer runs a node build whose trace format and timing were qualified.
    qualified_node: bool
    #: The caller vouches for capture continuity (no unobserved gaps in mempool events).
    continuity_qualified: bool


@dataclass
class Tally:
    known_sum: int = 0
    missing: int = 0


@dataclass(frozen=True)
class StockSummary:
    qualified: bool
    anchor_ns: int | None
    observed_occupancy: int | None
    ambiguous_ids: tuple[str, ...]
    reason: str

    @classmethod
    def of(cls, s: StockSnapshot) -> "StockSummary":
        return cls(s.qualified, s.anchor_ns, s.observed_occupancy, s.ambiguous_ids, s.reason)


@dataclass
class BlockResult:
    rb_hash: str
    parent_hash: str | None
    slot_no: int
    block_no: int
    groups: dict[str, dict[str, Tally]]
    #: category -> first-body channel (or ``none``) -> member count
    channels: dict[str, dict[str, int]]
    actual: dict[str, int | None]
    timing: Timing
    stock: StockSummary
    local_rb_receipt_ns: int | None
    reference_ns: int | None
    local_adoption_ns: int | None
    candidate_count: int
    missing_resource_candidates: int
    unresolved_fetch_references: int
    nested_count: int
    additions: dict[str, int | None] = field(default_factory=lambda: dict.fromkeys(METRICS))
    remaining: dict[str, int | None] = field(default_factory=lambda: dict.fromkeys(METRICS))
    top: dict[str, int | None] = field(default_factory=lambda: dict.fromkeys(METRICS))
    accounting_bytes: int | None = None
    count_projection: CountProjection | None = None
    #: Why ``additions`` is unknown (``None`` when it is known).
    additions_unknown_reason: str | None = "not_packed"

    def to_json(self) -> dict[str, Any]:
        return asdict(self)

    def validate(self) -> None:
        for m in METRICS:
            tallies = [self.groups[c][m] for c in CATEGORIES]
            if any(type(v) is not int or v < 0 for t in tallies for v in (t.known_sum, t.missing)):
                raise ValueError("Nonnegative integer plot units required")
            missing = sum(t.missing for t in tallies)
            if self.actual[m] != (None if missing else sum(t.known_sum for t in tallies)):
                raise ValueError("Semantic resource/category conservation failed")
            parts = (self.actual[m], self.additions[m], self.remaining[m], self.top[m])
            if all(v is not None for v in parts):
                overhead = self.accounting_bytes if m == "signed_bytes" else 0
                actual, addition, remaining, top = parts
                if overhead is None or actual + addition + remaining + overhead != top:  # type: ignore[operator]
                    raise ValueError("Plot segment conservation failed")
        if sum(sum(c.values()) for c in self.channels.values()) != self.actual["count"]:
            raise ValueError("Channel attribution conservation failed")


def _receipts(block: Block, evidence: Evidence) -> tuple[int | None, int | None]:
    """Local RB receipt and certified-EB receipt, after checking both match the chain."""
    member_ids = sorted(m.txid for m in block.members)
    rb_receipt = None
    for t, ids in evidence.rb_receipts.get(block.rb_hash, []):
        if not block.has_leios_cert and sorted(ids) != member_ids:
            raise ValueError("Direct raw RB membership disagrees with canonical identities")
        rb_receipt = t if rb_receipt is None else min(rb_receipt, t)
    eb_receipt = None
    if block.certified_eb_hash is not None and block.certified_eb_hash in evidence.eb_receipts:
        t, observed = evidence.eb_receipts[block.certified_eb_hash]
        expected = tuple((m.serialized_hash, m.signed_bytes) for m in block.members)
        if all(h is not None for h, _ in expected) and observed != expected:
            raise ValueError(
                "Certified EB exact ordered membership disagrees with canonical resources"
            )
        eb_receipt = t
    return rb_receipt, eb_receipt


def _check_adoptions(block: Block, evidence: Evidence) -> int | None:
    adoptions = evidence.adoptions.get(block.rb_hash, [])
    for a in adoptions:
        # A single-header extension's prior tip *is* the parent; a fork's is not.
        if (
            a.rb == block.rb_hash
            and a.namespace == "ChainDB.AddBlockEvent.AddedToCurrentChain"
            and a.headers == (block.rb_hash,)
            and a.prior_local_tip != block.previous_hash
        ):
            raise ValueError("Local adoption exact parent disagrees with canonical parent")
    return min((a.time_ns for a in adoptions), default=None)


def _candidates(stock: StockSnapshot, resources: Mapping[str, TxResources]) -> list[Candidate]:
    """Resident transactions with resources; the node's size wins when it is unambiguous.

    If the node's (serialized hash, size) pair disagrees with db-sync's CBOR, the CBOR
    describes a different encoding, so its budgets and inputs are not trusted.
    """
    candidates = []
    for txid, resident in stock.resident.items():
        r = resources.get(txid, TxResources(txid))
        pairs = {
            (i.serialized_hash, i.signed_bytes)
            for i in resident.identities
            if i.txid == txid and i.serialized_hash is not None
        }
        if len(pairs) == 1:
            h, n = next(iter(pairs))
            if (h, n) != (r.serialized_hash, r.signed_bytes):
                r = r.unknown_budgets()
            r = replace(r, signed_bytes=n, serialized_hash=h)
        else:
            r = replace(r.unknown_budgets(), signed_bytes=None)
        candidates.append(Candidate(r, resident.admitted_ns))
    return candidates


def _additions_unknown(p: Packing, stock: StockSnapshot) -> str | None:
    if not stock.qualified:
        return "stock_unqualified"
    if p.actual_over_capacity:
        return "actual_over_capacity"
    if p.any_missing_resources:
        # A known bug (review S1): one unknown candidate makes every addition unknown.
        return "candidate_missing_resources"
    return None


def calculate(
    block: Block,
    evidence: Evidence,
    stock: StockSnapshot | None,
    resources: Mapping[str, TxResources],
    settings: Settings,
) -> BlockResult:
    """``stock`` is the snapshot strictly before the local RB receipt (``None``: none)."""
    by_id = {m.txid: m for m in block.members}
    if len(by_id) != len(block.members):
        raise ValueError("Duplicate canonical membership")
    adoption = _check_adoptions(block, evidence)
    rb_receipt, eb_receipt = _receipts(block, evidence)
    reference = eb_receipt if block.has_leios_cert else rb_receipt
    if rb_receipt is None or stock is None:
        stock = NO_RECEIPT
    timing_result: Timing = timing(block, settings.slot_ms, settings.qualified_node)

    groups = {c: {m: Tally() for m in METRICS} for c in CATEGORIES}
    channels: dict[str, dict[str, int]] = {c: {} for c in CATEGORIES}
    for txid, member in by_id.items():
        body, channel = first_channel(evidence.bodies(member))
        c = category(reference, evidence.first_admission.get(txid), body)
        channels[c][channel] = channels[c].get(channel, 0) + 1
        for m in METRICS:
            value = 1 if m == "count" else getattr(member, m)
            if value is None:
                groups[c][m].missing += 1
            else:
                groups[c][m].known_sum += value
    actual: dict[str, int | None] = {
        m: None
        if any(groups[c][m].missing for c in CATEGORIES)
        else sum(groups[c][m].known_sum for c in CATEGORIES)
        for m in METRICS
    }
    candidates = _candidates(stock, resources)
    result = BlockResult(
        rb_hash=block.rb_hash,
        parent_hash=block.previous_hash,
        slot_no=block.slot_no,
        block_no=block.block_no,
        groups=groups,
        channels=channels,
        actual=actual,
        timing=timing_result,
        stock=StockSummary.of(stock),
        local_rb_receipt_ns=rb_receipt,
        reference_ns=reference,
        local_adoption_ns=adoption,
        candidate_count=len(candidates),
        missing_resource_candidates=sum(not c.resources.complete for c in candidates),
        unresolved_fetch_references=evidence.unresolved_fetch_references(),
        nested_count=block.nested_count,
    )

    envelope, params = timing_result.envelope, block.params
    if envelope is None or params is None or not params.capacities_known:
        result.additions_unknown_reason = "envelope_or_parameters_unknown"
    elif any(actual[m] is None for m in METRICS):
        result.additions_unknown_reason = "actual_resources_unknown"
    elif block.nested_count:
        result.additions_unknown_reason = "nested_transactions_not_modeled"
    else:
        packing = pack(block.members, candidates, params, envelope, block.slot_no, stock.qualified)
        result.additions_unknown_reason = _additions_unknown(packing, stock)
        if result.additions_unknown_reason is None:
            estimated = packing.estimated
            result.additions = {m: estimated[m] - actual[m] for m in METRICS}  # type: ignore[operator]
            result.accounting_bytes = packing.charged[0] - estimated["signed_bytes"]  # type: ignore[operator]
            for i, m in enumerate(RESOURCES):
                result.remaining[m] = packing.limits[i] - packing.charged[i]
                result.top[m] = packing.limits[i]
            projection = count_projection(packing, envelope)
            result.count_projection = projection
            result.top["count"] = projection.count_capacity
            result.remaining["count"] = projection.count_remaining
    result.validate()
    return result
