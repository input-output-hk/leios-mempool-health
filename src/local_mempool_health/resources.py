"""Exact transaction resources from db-sync's stored CBOR.

On w49 (Dijkstra) db-sync stores a transaction's *original bytes* in the ledger's block
format, the four-element array ``[body, witnesses, auxiliary data, is_valid]`` (``0x84``),
with the producer's phase-2 flag last. Those are the bytes an EB names the transaction by:
its serialized hash is their Blake2b-256 and its size their length (``originalBytesSize``).
``tx.size`` is the ledger's ``sizeTxF``, the mempool format, which omits the flag and so is
one byte shorter.

The stored bytes are hashed as they are, never re-encoded: valid non-canonical CBOR
re-encodes to different bytes.
"""

import hashlib
import io
from dataclasses import dataclass, replace
from decimal import Decimal
from typing import Any

import cbor2

from .observations import natural


@dataclass(frozen=True)
class TxResources:
    """One transaction's resources. ``None`` means unknown, never zero."""

    txid: str
    signed_bytes: int | None = None
    declared_steps: int | None = None
    declared_memory: int | None = None
    serialized_hash: str | None = None
    inputs: tuple[str, ...] = ()  # "txid#index", sorted
    canonical_slot: int | None = None  # slot of the canonical block containing it, if any
    canonical_rb_hash: str | None = None
    invalid_before: int | None = None
    invalid_hereafter: int | None = None
    valid_contract: bool | None = None
    body_bytes: int | None = None
    mempool_serialized_bytes: int | None = None
    cbor_sha256: str | None = None
    reason: str = "missing_cbor"

    @property
    def complete(self) -> bool:
        return None not in (self.signed_bytes, self.declared_steps, self.declared_memory)

    def unknown_budgets(self) -> "TxResources":
        return replace(self, declared_steps=None, declared_memory=None, inputs=())


class LedgerIdentityError(ValueError):
    """The stored CBOR does not hash to the stored txid."""

    def __init__(self, txid: str | None, raw: bytes, actual: str) -> None:
        super().__init__("CBOR ledger identity mismatch")
        self.diagnostic = dict(
            code="cbor_ledger_identity",
            txid=txid,
            raw_sha256=hashlib.sha256(raw).hexdigest(),
            actual_ledger_hash=actual,
        )


def _integer(value: object, name: str) -> int | None:
    """PostgreSQL ``numeric`` arrives as ``Decimal``; accept only exact integers."""
    if isinstance(value, Decimal) and value.is_finite() and value == int(value):
        value = int(value)
    if value is not None and type(value) is not int:
        raise ValueError("Nonintegral database resource field: " + name)
    return value


def from_row(row: dict[str, Any]) -> TxResources:
    """Decode a ``tx`` LEFT JOIN ``tx_cbor`` row (see ``dbsync`` queries)."""
    base = TxResources(
        txid=row["txid"],
        canonical_slot=_integer(row.get("canonical_slot"), "canonical_slot"),
        canonical_rb_hash=row.get("canonical_rb_hash"),
        invalid_before=_integer(row.get("invalid_before"), "invalid_before"),
        invalid_hereafter=_integer(row.get("invalid_hereafter"), "invalid_hereafter"),
        valid_contract=row.get("valid_contract"),
    )
    for name in ("tx_row_id", "block_id", "cbor_row_id"):
        _integer(row.get(name), name)
    if _integer(row.get("parent_tx_id"), "parent_tx_id") is not None:
        return replace(base, reason="nested_transaction_not_modeled")
    raw = row.get("cbor")
    if raw is None:
        return base
    raw = bytes(raw)
    if raw[:1] != b"\x84" or type(row.get("valid_contract")) is not bool:
        raise ValueError("Unqualified Dijkstra CBOR representation")

    # read_size=1 stops cbor2 reading ahead, so tell() marks the true end of the body.
    stream = io.BytesIO(raw)
    stream.seek(1)
    # The C decoder accepts read_size (checked with cbor2 5.8.0); the bundled stub omits it.
    decoder = cbor2.CBORDecoder(stream, read_size=1)  # type: ignore[call-arg]
    body: Any = decoder.decode()
    body_end = stream.tell()
    witnesses: Any = decoder.decode()
    decoder.decode()  # auxiliary data
    flag: Any = decoder.decode()
    if stream.tell() != len(raw) or len(raw) - 1 != row["size"]:
        raise ValueError("CBOR size/trailing bytes mismatch")
    if flag is not row["valid_contract"]:
        raise ValueError("Phase-2 flag disagrees with valid_contract")

    ledger_txid = hashlib.blake2b(raw[1:body_end], digest_size=32).hexdigest()
    if ledger_txid != row["txid"]:
        raise LedgerIdentityError(row.get("txid"), raw, ledger_txid)

    # Redeemers (witness key 5) are a list or a map; each ends with its [mem, steps] budget.
    redeemers = witnesses.get(5, {})
    budgets = [v[-1] for v in (redeemers.values() if isinstance(redeemers, dict) else redeemers)]
    if any(len(b) != 2 for b in budgets):
        raise ValueError("Invalid declared execution budget shape")
    inputs = body.get(0, [])
    if isinstance(inputs, cbor2.CBORTag):  # tag 258: a set
        inputs = inputs.value
    return replace(
        base,
        body_bytes=body_end - 1,
        mempool_serialized_bytes=len(raw) - 1,
        signed_bytes=len(raw),
        serialized_hash=hashlib.blake2b(raw, digest_size=32).hexdigest(),
        declared_memory=sum(natural(b[0], "declared memory") for b in budgets),
        declared_steps=sum(natural(b[1], "declared steps") for b in budgets),
        inputs=tuple(sorted(bytes(i[0]).hex() + "#" + str(i[1]) for i in inputs)),
        cbor_sha256=hashlib.sha256(raw).hexdigest(),
        reason="exact_canonical_cbor_declared_budgets",
    )
