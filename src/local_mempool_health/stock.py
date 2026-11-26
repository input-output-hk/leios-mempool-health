"""Reconstruct the local mempool's resident set from admissions and removals.

Nothing is assumed about the pool before the first time the node reports zero
occupancy: that report is the *anchor*. After it, the reconstruction is qualified only
while (a) capture continuity is asserted by the caller, (b) every reported occupancy
equals the reconstructed count, and (c) no transaction has opposing transitions at the
same nanosecond (which a file offset cannot order). The result remains conditional:
it assumes the node's mempool events are not sampled or lost.
"""

from dataclasses import dataclass, field

from .observations import Action, Identity, Observation


@dataclass(frozen=True)
class Resident:
    txid: str
    admitted_ns: int
    identities: tuple[Identity, ...]


@dataclass(frozen=True)
class StockSnapshot:
    resident: dict[str, Resident]
    qualified: bool
    anchor_ns: int | None
    observed_occupancy: int | None
    ambiguous_ids: tuple[str, ...]
    missing_receipt: bool = False

    @property
    def reason(self) -> str:
        if self.missing_receipt:
            return "missing_local_rb_receipt"
        if self.qualified:
            return "conditional_anchor_and_reconciled_occupancy"
        return "unqualified_initial_state_or_capture_continuity"


#: Used when the observer never received the RB, so there is no cutoff time.
NO_RECEIPT = StockSnapshot({}, False, None, None, (), missing_receipt=True)


@dataclass
class StockState:
    """A chronological sweep. Apply mutations in (time, source, offset) order."""

    continuity_qualified: bool = False
    resident: dict[str, Resident] = field(default_factory=dict)
    anchor_ns: int | None = None
    qualified: bool = False
    last_occupancy: int | None = None
    ambiguous: set[str] = field(default_factory=set)
    last_change: dict[str, tuple[int, Action]] = field(default_factory=dict)

    def _reset(self) -> None:
        self.resident.clear()
        self.last_change.clear()
        self.ambiguous.clear()

    def apply(self, o: Observation) -> None:
        t = o.time_ns
        if o.action is Action.CAPTURE_BOUNDARY:
            self._reset()
            self.anchor_ns, self.qualified, self.last_occupancy = None, False, None
        if o.action in (Action.ADMIT, Action.REMOVE, Action.MANUAL):
            for txid in o.txids:
                previous = self.last_change.get(txid)
                if previous and previous[0] == t and previous[1] != o.action:
                    self.ambiguous.add(txid)
                    self.qualified = False
                self.last_change[txid] = (t, o.action)
                if o.action is Action.ADMIT:
                    self.resident[txid] = Resident(txid, t, o.identities)
                else:
                    self.resident.pop(txid, None)
        if o.occupancy is None:
            return
        self.last_occupancy = o.occupancy
        if o.occupancy == 0:
            if o.action is Action.ADMIT:
                raise ValueError("Admission cannot produce zero occupancy")
            same_instant = any(when == t for when, _ in self.last_change.values())
            if same_instant and self.ambiguous:
                self.qualified = False
            else:
                self._reset()
                self.anchor_ns, self.qualified = t, self.continuity_qualified
        elif self.anchor_ns is not None and o.occupancy != len(self.resident):
            self.qualified = False

    def snapshot(self) -> StockSnapshot:
        return StockSnapshot(
            resident=dict(self.resident),
            qualified=self.qualified and not self.ambiguous,
            anchor_ns=self.anchor_ns,
            observed_occupancy=self.last_occupancy,
            ambiguous_ids=tuple(sorted(self.ambiguous)),
        )


def stock_before(
    mutations: list[tuple[int, int, Observation]], cutoff: int, continuity_qualified: bool
) -> StockSnapshot:
    """Stock strictly before ``cutoff`` from ``(source, offset, observation)`` triples."""
    state = StockState(continuity_qualified)
    for _, _, o in sorted(
        (m for m in mutations if m[2].time_ns < cutoff), key=lambda m: (m[2].time_ns, m[0], m[1])
    ):
        state.apply(o)
    return state.snapshot()
