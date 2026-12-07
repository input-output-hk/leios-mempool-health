"""Hypothetical resource-only packing of the local mempool into one block.

This is *not* executable or optimal block construction. Candidates are taken in
admission order and accepted while every joint limit still holds; it ignores producer
possession, dependencies, reference scripts and ledger feasibility.

Byte accounting follows the w49 (Dijkstra) ledger rules, where a transaction's size ``S``
(``signed_bytes``) is the length of its original block-format bytes:

* An RB body is ``[txs, null, null]`` (an RB carrying a certificate has no
  transactions), so it adds ``3 + uint_size(n)`` framing bytes to the sum of ``S``: 4 for
  at most 23 transactions, 5 from 24, 6 from 256 (the CBOR list head grows).
* A certified EB charges each transaction ``S`` against ``leios_max_eb_txs_size``, as the
  ledger's ``validateEbTxsSize`` does, with no per-transaction overhead. (The producer's
  mempool measures the mempool format, ``S - 1``, plus 4; that is its own margin, not a
  validity rule.) Each EB reference costs ``34 + uint_size(S)`` against
  ``leios_max_eb_references_size - 5``, reserving the largest map head.
* ``max_tx_size`` limits the mempool format, ``S - 1`` (the ledger's ``sizeTxF``).
"""

from collections.abc import Sequence
from dataclasses import dataclass

from .cbor import uint_size
from .chain import ProtocolParams
from .resources import TxResources
from .timing import Envelope

METRICS = ("count", "signed_bytes", "declared_steps", "declared_memory")
RESOURCES = METRICS[1:]


@dataclass(frozen=True)
class Candidate:
    resources: TxResources
    admitted_ns: int


@dataclass(frozen=True)
class Decision:
    txid: str
    order: int
    reason: str


@dataclass(frozen=True)
class Packing:
    selected: tuple[TxResources, ...]
    audit: tuple[Decision, ...]
    estimated: dict[str, int | None]  # actual + selected, per metric
    charged: tuple[int, int, int]  # bytes (with framing/overhead), steps, memory
    limits: tuple[int, int, int]
    reference_bytes: int
    reference_capacity: int | None
    actual_over_capacity: bool

    @property
    def any_missing_resources(self) -> bool:
        return any(d.reason == "missing_resources" for d in self.audit)


def body_framing(count: int) -> int:
    """Bytes of ``[txs, null, null]`` around ``count`` transactions in an RB body."""
    return 3 + uint_size(count)


def reference_charge(signed_bytes: int) -> int:
    """EB reference cost of one transaction: a 32-byte hash key and its size value."""
    if type(signed_bytes) is not int or signed_bytes < 1:
        raise ValueError("Positive exact signed size required")
    return 34 + uint_size(signed_bytes)


def _charge(r: TxResources) -> tuple[int, int, int]:
    assert r.signed_bytes is not None and r.declared_steps is not None
    assert r.declared_memory is not None
    return (r.signed_bytes, r.declared_steps, r.declared_memory)


def capacity(params: ProtocolParams, certifying: bool) -> tuple[int, int, int]:
    if certifying:
        values = (
            params.leios_max_eb_txs_size,
            params.leios_max_eb_ex_steps,
            params.leios_max_eb_ex_mem,
        )
    else:
        values = (params.max_block_size, params.max_block_ex_steps, params.max_block_ex_mem)
    if any(v is None for v in values):
        raise ValueError("Packing capacity unknown")
    return values  # type: ignore[return-value]


def _check(rows: Sequence[TxResources]) -> None:
    for r in rows:
        for k in RESOURCES:
            v = getattr(r, k)
            if v is not None and (type(v) is not int or v < 0):
                raise ValueError("Nonnegative integer resource required")


def _exclusion(
    r: TxResources, params: ProtocolParams, slot: int, actual_ids: set[str]
) -> str | None:
    """Why a candidate cannot be considered at all, independent of capacity."""
    assert params.max_tx_size is not None and params.max_tx_ex_steps is not None
    assert params.max_tx_ex_mem is not None
    if r.txid in actual_ids:
        return "in_actual_block"
    if r.canonical_slot is not None and r.canonical_slot < slot:
        return "already_in_canonical_prefix"
    if r.invalid_hereafter is not None and slot >= r.invalid_hereafter:
        return "known_expired"
    if r.invalid_before is not None and slot < r.invalid_before:
        return "known_not_yet_valid"
    if not r.complete:
        return "missing_resources"
    if r.valid_contract is False:
        return "canonical_phase2_invalid_not_modeled"
    assert r.signed_bytes is not None and r.declared_steps is not None
    assert r.declared_memory is not None
    # max_tx_size limits the mempool format, which omits the trailing phase-2 flag.
    if (
        r.signed_bytes - 1 > params.max_tx_size
        or r.declared_steps > params.max_tx_ex_steps
        or r.declared_memory > params.max_tx_ex_mem
    ):
        return "per_tx_limit"
    return None


def pack(
    actual: Sequence[TxResources],
    candidates: Sequence[Candidate],
    params: ProtocolParams,
    envelope: Envelope,
    slot: int,
    qualified: bool = True,
) -> Packing:
    """Add mempool candidates, oldest admission first, to the block's actual members."""
    if len({r.txid for r in actual}) != len(actual) or len(
        {c.resources.txid for c in candidates}
    ) != len(candidates):
        raise ValueError("Duplicate membership/candidate grain")
    _check([*actual, *(c.resources for c in candidates)])
    if not all(r.complete for r in actual):
        raise ValueError("Actual resources missing")
    assert params.leios_max_eb_references_size is not None
    certifying = envelope is Envelope.CERTIFIED_CLOSURE
    limits = capacity(params, certifying)
    used = [sum(_charge(r)[i] for r in actual) for i in range(3)]
    if not certifying:
        used[0] += body_framing(len(actual))
    references = sum(reference_charge(_charge(r)[0]) for r in actual)
    reference_capacity = params.leios_max_eb_references_size - 5
    overflow = any(u > lim for u, lim in zip(used, limits, strict=True)) or (
        certifying and references > reference_capacity
    )

    actual_ids = {r.txid for r in actual}
    spent = {i for r in actual for i in r.inputs}
    selected: list[TxResources] = []
    audit: list[Decision] = []
    ordered = sorted(candidates, key=lambda c: (c.admitted_ns, c.resources.txid))
    for order, c in enumerate(ordered):
        r = c.resources
        reason = _exclusion(r, params, slot, actual_ids)
        if reason is None:
            if not qualified:
                reason = "state_unresolved"
            elif overflow:
                reason = "actual_over_capacity"
            elif spent.intersection(r.inputs):
                reason = "known_input_conflict"
            else:
                cost = list(_charge(r))
                if not certifying:
                    n = len(actual) + len(selected)
                    cost[0] += body_framing(n + 1) - body_framing(n)
                ref = reference_charge(r.signed_bytes)  # type: ignore[arg-type]
                fits = all(
                    u + k <= lim for u, k, lim in zip(used, cost, limits, strict=True)
                ) and not (certifying and references + ref > reference_capacity)
                if fits:
                    selected.append(r)
                    used = [u + k for u, k in zip(used, cost, strict=True)]
                    references += ref
                    spent.update(r.inputs)
                    reason = "selected"
                else:
                    reason = "joint_capacity"
        audit.append(Decision(r.txid, order, reason))

    members = [*actual, *selected]
    estimated: dict[str, int | None]
    if qualified and not overflow:
        estimated = {"count": len(members)}
        estimated |= {k: sum(getattr(r, k) for r in members) for k in RESOURCES}
    else:
        estimated = dict.fromkeys(METRICS)
    return Packing(
        selected=tuple(selected),
        audit=tuple(audit),
        estimated=estimated,
        charged=(used[0], used[1], used[2]),
        limits=limits,
        reference_bytes=references,
        reference_capacity=reference_capacity if certifying else None,
        actual_over_capacity=overflow,
    )


@dataclass(frozen=True)
class CountProjection:
    """How many transactions of this block's resource mix would fit.

    The mix is the mean of actual + selected, repeated proportionally. This is a
    workload-conditioned estimate, not a ledger-valid construction. An empty mix has
    no size to repeat, so its ceiling is undefined (``unknown_reason`` says why).
    """

    count_capacity: int | None = None
    count_remaining: int | None = None
    status: str = "unavailable"
    limiting_dimensions: tuple[str, ...] = ()
    bounds: dict[str, int | None] | None = None
    composition_count: int | None = None
    unknown_reason: str | None = None


def count_projection(packing: Packing, envelope: Envelope) -> CountProjection:
    totals = packing.estimated
    n = totals["count"]
    if n is None:
        return CountProjection(unknown_reason="unknown_envelope_or_joint_estimate")
    if n == 0:
        return CountProjection(
            composition_count=0, unknown_reason="empty_composition_no_size_assumption"
        )
    signed, steps, memory = (totals[k] for k in RESOURCES)
    if any(type(v) is not int or v < 0 for v in (signed, steps, memory)):
        raise ValueError("Known nonnegative integer composition required")
    assert signed is not None and steps is not None and memory is not None
    if signed <= 0:
        raise ValueError("Nonempty composition requires positive signed bytes")
    certifying = envelope is Envelope.CERTIFIED_CLOSURE
    byte_limit, step_limit, memory_limit = packing.limits

    def byte_fits(k: int) -> bool:
        # Compare k copies of the mean, scaled by n to stay in exact integers.
        cost = k * signed
        if not certifying:
            cost += n * body_framing(k)
        return cost <= n * byte_limit

    # Binary search: exact at the framing jumps (24, 256), with no float rounding.
    low, high = 0, byte_limit * n // signed + 1
    while low + 1 < high:
        mid = (low + high) // 2
        if byte_fits(mid):
            low = mid
        else:
            high = mid
    bounds: dict[str, int | None] = {
        "bytes": low,
        "steps": step_limit * n // steps if steps else None,  # zero budget: no bound
        "memory": memory_limit * n // memory if memory else None,
        "references": None,  # an RB has no EB reference budget
    }
    if certifying:
        refs = packing.reference_bytes
        if type(refs) is not int or refs <= 0:
            raise ValueError("Exact positive reference sum required")
        assert packing.reference_capacity is not None
        bounds["references"] = packing.reference_capacity * n // refs
    ceiling = min(v for v in bounds.values() if v is not None)
    if ceiling < n:
        raise ValueError("Modeled composition already exceeds a joint limit")
    return CountProjection(
        count_capacity=ceiling,
        count_remaining=ceiling - n,
        status="workload_conditioned_estimate",
        limiting_dimensions=tuple(k for k, v in bounds.items() if v == ceiling),
        bounds=bounds,
        composition_count=n,
    )
