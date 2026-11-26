"""First-seen facts the calculation needs, accumulated from observations.

``Evidence`` is the in-memory reference form. A durable store must keep the same
minima (it never needs whole histories) and must give identical answers.

Body evidence is kept *per channel* (remote submission, local submission, RB body,
Leios fetch). The classification uses the earliest of them; the channel shows where
that earliest body came from.
"""

from collections.abc import Iterable
from dataclasses import dataclass, field

from .observations import Action, Channel, Identity, Observation
from .resources import TxResources


@dataclass(frozen=True)
class Adoption:
    time_ns: int
    rb: str
    namespace: str
    headers: tuple[str, ...]
    prior_local_tip: str | None


@dataclass
class Evidence:
    first_admission: dict[str, int] = field(default_factory=dict)
    #: txid -> channel -> first ns; Leios-fetched bodies are keyed by serialized hash instead.
    first_body: dict[str, dict[Channel, int]] = field(default_factory=dict)
    #: serialized hash -> (signed bytes, first ns) for Leios-fetched bodies.
    first_wire: dict[str, tuple[int, int]] = field(default_factory=dict)
    #: Node-reported identity pairs: serialized hash -> (txid, signed bytes).
    identity_pairs: dict[str, tuple[str, int]] = field(default_factory=dict)
    hashes_by_txid: dict[str, set[str]] = field(default_factory=dict)
    rb_receipts: dict[str, list[tuple[int, tuple[str, ...]]]] = field(default_factory=dict)
    #: EB hash -> (first ns, ordered membership).
    eb_receipts: dict[str, tuple[int, tuple[tuple[str, int], ...]]] = field(default_factory=dict)
    #: EB hash -> requested indices, kept until the EB's membership is known.
    fetches: list[tuple[str, tuple[int, ...]]] = field(default_factory=list)
    adoptions: dict[str, list[Adoption]] = field(default_factory=dict)

    # Accumulation ----------------------------------------------------------------------

    def add_identity(self, i: Identity) -> None:
        if i.serialized_hash is None or i.signed_bytes is None:
            return
        prior = self.identity_pairs.get(i.serialized_hash)
        if prior and prior != (i.txid, i.signed_bytes):
            raise ValueError("Conflicting serialized identity mapping")
        self.identity_pairs[i.serialized_hash] = (i.txid, i.signed_bytes)
        self.hashes_by_txid.setdefault(i.txid, set()).add(i.serialized_hash)

    def _body(self, txid: str, channel: Channel, t: int) -> None:
        seen = self.first_body.setdefault(txid, {})
        seen[channel] = min(seen.get(channel, t), t)

    def add(self, o: Observation) -> None:
        for i in o.identities:
            self.add_identity(i)
        t = o.time_ns
        match o.action:
            case Action.ADMIT:
                for txid in o.txids:
                    self.first_admission[txid] = min(self.first_admission.get(txid, t), t)
            case Action.BODY | Action.RB:
                assert o.channel is not None
                for txid in o.txids:
                    self._body(txid, o.channel, t)
                if o.action is Action.RB:
                    assert o.rb is not None
                    self.rb_receipts.setdefault(o.rb, []).append((t, o.txids))
            case Action.WIRE_BODY:
                for h, size in o.refs:
                    prior = self.first_wire.get(h)
                    if prior and prior[0] != size:
                        raise ValueError("Conflicting wire reference size")
                    self.first_wire[h] = (size, min(prior[1], t) if prior else t)
            case Action.EB:
                assert o.eb is not None
                prior_eb = self.eb_receipts.get(o.eb)
                if prior_eb and prior_eb[1] != o.refs:
                    raise ValueError("Conflicting EB membership vectors")
                self.eb_receipts[o.eb] = (min(prior_eb[0], t) if prior_eb else t, o.refs)
            case Action.FETCH:
                assert o.eb is not None
                self.fetches.append((o.eb, o.indices))
            case Action.ADOPT:
                assert o.rb is not None
                a = Adoption(t, o.rb, o.namespace, o.headers, o.prior_local_tip)
                for h in {*o.headers, o.rb}:
                    self.adoptions.setdefault(h, []).append(a)
            case _:
                pass

    @classmethod
    def from_observations(cls, observations: Iterable[Observation]) -> "Evidence":
        evidence = cls()
        for o in observations:
            evidence.add(o)
        evidence.unresolved_fetch_references()  # validates fetch indices
        return evidence

    # Queries ---------------------------------------------------------------------------

    def unresolved_fetch_references(self) -> int:
        """Fetched indices whose EB membership was never seen.

        This counts over *all* retained history, not one block or hour.
        """
        unresolved = 0
        for eb, indices in self.fetches:
            receipt = self.eb_receipts.get(eb)
            if receipt is None:
                unresolved += len(indices)
            elif any(i >= len(receipt[1]) for i in indices):
                raise ValueError("Indexed fetch outside EB membership")
        return unresolved

    def bodies(self, member: TxResources) -> dict[Channel, int]:
        """First body time per channel for one canonical member.

        A Leios-fetched body counts for the member through any identity bridge: a
        node-reported pair or the canonical CBOR's serialized hash. Contradictory bridges
        are errors, not ambiguities.
        """
        result = dict(self.first_body.get(member.txid, {}))
        bridges = {h: self.identity_pairs[h][1] for h in self.hashes_by_txid.get(member.txid, ())}
        if member.serialized_hash is not None and member.signed_bytes is not None:
            prior = self.identity_pairs.get(member.serialized_hash)
            if prior and prior != (member.txid, member.signed_bytes):
                raise ValueError("Canonical/observed identity bridge conflict")
            bridges[member.serialized_hash] = member.signed_bytes
        for h, size in bridges.items():
            wire = self.first_wire.get(h)
            if wire is None:
                continue
            if wire[0] != size:
                raise ValueError("Wire reference size disagrees with identity")
            seen = result.get(Channel.LEIOS_FETCH)
            result[Channel.LEIOS_FETCH] = wire[1] if seen is None else min(seen, wire[1])
        return result
