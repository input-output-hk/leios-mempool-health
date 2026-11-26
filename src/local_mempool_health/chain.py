"""Canonical blocks and the protocol parameters that bound them."""

from collections.abc import Mapping
from dataclasses import dataclass, fields
from typing import Any

from .resources import TxResources


@dataclass(frozen=True)
class ProtocolParams:
    """The epoch parameters the model reads (db-sync ``epoch_param`` column names).

    A field is ``None`` when db-sync did not report it as a nonnegative integer.
    """

    protocol_major: int | None = None
    max_block_size: int | None = None
    max_block_ex_steps: int | None = None
    max_block_ex_mem: int | None = None
    max_tx_size: int | None = None
    max_tx_ex_steps: int | None = None
    max_tx_ex_mem: int | None = None
    leios_max_eb_txs_size: int | None = None
    leios_max_eb_ex_steps: int | None = None
    leios_max_eb_ex_mem: int | None = None
    leios_max_eb_references_size: int | None = None
    leios_announcement_period_length: int | None = None
    leios_vote_period_length: int | None = None
    leios_diffusion_period_length: int | None = None

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> "ProtocolParams":
        def value(v: object) -> int | None:
            return v if type(v) is int and v >= 0 else None

        return cls(**{f.name: value(row.get(f.name)) for f in fields(cls)})

    @property
    def capacities_known(self) -> bool:
        """All block, transaction and EB limits that packing needs are known."""
        return all(
            getattr(self, f.name) is not None
            for f in fields(self)
            if f.name.startswith(("max_", "leios_max_"))
        )


@dataclass(frozen=True)
class Block:
    """One canonical ranking block, as projected from db-sync.

    ``certified_eb_hash`` is the parent's announced EB when this block carries a
    certificate. ``parent_eb`` is the parent's announcement (``None``: none announced);
    ``parent_announcement_known`` is false when even that is unknown.
    """

    rb_hash: str
    previous_hash: str | None
    slot_no: int
    block_no: int
    epoch_no: int
    parent_slot: int | None
    parent_epoch: int | None
    parent_eb: str | None
    has_leios_cert: bool | None
    certified_eb_hash: str | None
    params: ProtocolParams | None
    parent_params: ProtocolParams | None
    members: tuple[TxResources, ...] = ()
    nested_count: int = 0  # nested Dijkstra transactions are counted, never folded in
    parent_announcement_known: bool = True
