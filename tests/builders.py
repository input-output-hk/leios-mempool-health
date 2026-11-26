"""Small fixtures shared by the tests. Hashes are recognisable repeated digits."""

from dataclasses import replace
from typing import Any

from local_mempool_health.calculation import Settings
from local_mempool_health.chain import Block, ProtocolParams
from local_mempool_health.observations import Action, Channel, Identity, Observation

H, P, T, E = "a" * 64, "b" * 64, "c" * 64, "d" * 64
HOST = "observer-relay"
SETTINGS = Settings(slot_ms=1000, qualified_node=True, continuity_qualified=True)

PARAMS = ProtocolParams(
    protocol_major=12,
    leios_announcement_period_length=2000,
    leios_vote_period_length=3000,
    leios_diffusion_period_length=5000,
    max_block_size=10000,
    max_block_ex_steps=100,
    max_block_ex_mem=100,
    max_tx_size=1000,
    max_tx_ex_steps=100,
    max_tx_ex_mem=100,
    leios_max_eb_txs_size=100000,
    leios_max_eb_ex_steps=1000,
    leios_max_eb_ex_mem=1000,
    leios_max_eb_references_size=10000,
)


def block(gap: int = 14, **changes: Any) -> Block:
    """An RB at slot 100+gap whose parent (slot 100) announced EB ``E``."""
    b = Block(
        rb_hash=H,
        previous_hash=P,
        slot_no=100 + gap,
        block_no=2,
        epoch_no=1,
        parent_slot=100,
        parent_epoch=1,
        parent_eb=E,
        has_leios_cert=False,
        certified_eb_hash=None,
        params=PARAMS,
        parent_params=PARAMS,
    )
    return replace(b, **changes)


def obs(action: Action, t: int, txids: tuple[str, ...] = (), **fields: Any) -> Observation:
    if action is Action.BODY and "channel" not in fields:
        fields["channel"] = Channel.REMOTE_SUBMISSION
    if action is Action.RB:
        fields.setdefault("channel", Channel.RB_BODY)
    return Observation(
        time_ns=t, namespace=fields.pop("namespace", ""), action=action, txids=txids, **fields
    )


def admit(
    t: int, txid: str, occupancy: int | None = None, identity: tuple[str, int] | None = None
) -> Observation:
    ids = (Identity(txid, *identity),) if identity else (Identity(txid, None, None),)
    return obs(Action.ADMIT, t, (txid,), occupancy=occupancy, identities=ids)


def raw(ns: str = "Mempool.AddedTx", kind: str = "TraceMempoolAddedTx") -> dict[str, Any]:
    """A tracer ``ForMachine`` object in the deployed w42 shape."""
    return dict(
        at="2026-11-19T17:19:15.160073608Z",
        host=HOST,
        ns=ns,
        thread="1",
        data=dict(kind=kind, tx=dict(txIdFull=T), mempoolSize=dict(numTxs=1, bytes=248)),
    )
