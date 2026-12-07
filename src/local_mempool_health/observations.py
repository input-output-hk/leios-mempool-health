"""Turn one cardano-tracer ``ForMachine`` JSON line into a typed ``Observation``.

The selected namespaces and field shapes are those of the relay built from
``node/patches`` on cardano-node ``rc-2026w49a`` (reference schema 3), whose trace
contract is ``FORMAT``. A different node build needs its trace output requalified against
this parser before use.

Two hash domains are kept apart. A *ledger txid* is the Blake2b-256 of the transaction
body. A *serialized hash* (the hash Leios EBs and fetches name a transaction by) is the
Blake2b-256 of the transaction's original bytes in the ledger's block format
``[body, witnesses, auxiliary data, is_valid]``. Only the node's identity pairs
(``txIdentity``) and the retrospective db-sync CBOR link the two.
"""

import calendar
import datetime
import itertools
import json
import re
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from .cbor import HASH, eb_body_hash

FORMAT = "lmh-w49a-v3"
REFERENCE_SCHEMA = 3
SERIALIZED_DOMAIN = "blake2b-256-serialized-transaction"
ENCODING = "ledger-original-transaction"
DERIVATION = "mempool-original-bytes"

_TIME = re.compile(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?Z\Z")
_BITMAP = re.compile(r"\d+:0x[0-9a-f]{1,16}\Z")


class Action(StrEnum):
    ATTEMPT = "attempt"
    ADMIT = "admit"
    REJECT = "reject"
    REMOVE = "remove"
    MANUAL = "manual"
    BODY = "body"  # A transaction body arrived by tx-submission (remote or local).
    RB = "rb"  # An RB body arrived by block-fetch; its transactions count as bodies.
    EB = "eb"  # An EB arrived, with its ordered membership.
    WIRE_BODY = "wire_body"  # Leios-fetched transaction bodies, keyed by serialized hash.
    FETCH = "fetch"  # A Leios request for EB members by zero-based position.
    ADOPT = "adopt"
    CHAIN_BOUNDARY = "chain_boundary"
    CAPTURE_BOUNDARY = "capture_boundary"  # Not parsed; inserted when capture continuity breaks.


class Channel(StrEnum):
    """How a transaction body reached the observer."""

    REMOTE_SUBMISSION = "remote_submission"
    LOCAL_SUBMISSION = "local_submission"
    RB_BODY = "rb_body"
    LEIOS_FETCH = "leios_fetch"


#: Actions that change the reconstructed mempool.
MUTATIONS = frozenset({Action.ADMIT, Action.REMOVE, Action.MANUAL, Action.CAPTURE_BOUNDARY})


@dataclass(frozen=True)
class Identity:
    """A node-reported pairing of ledger txid with its serialized hash and signed size."""

    txid: str
    serialized_hash: str | None
    signed_bytes: int | None


@dataclass(frozen=True)
class Observation:
    time_ns: int
    namespace: str
    action: Action
    thread: str = ""
    txids: tuple[str, ...] = ()
    identities: tuple[Identity, ...] = ()
    refs: tuple[tuple[str, int], ...] = ()  # (serialized hash, signed bytes), in order
    indices: tuple[int, ...] = ()
    headers: tuple[str, ...] = ()  # adopted header hashes, oldest first
    rb: str | None = None
    eb: str | None = None
    occupancy: int | None = None
    occupancy_bytes: int | None = None
    prior_local_tip: str | None = None
    channel: Channel | None = None

    @property
    def mutates_stock(self) -> bool:
        return self.action in MUTATIONS or self.occupancy is not None


# Validators ------------------------------------------------------------------------------


def natural(value: object, name: str, positive: bool = False) -> int:
    if type(value) is not int or value < int(positive) or value >= 2**63:
        raise ValueError("Invalid integer: " + name)
    return value


def full_hash(value: object) -> str:
    if not isinstance(value, str) or not HASH.fullmatch(value):
        raise ValueError("Missing or abbreviated full hash")
    return value


def timestamp(value: object) -> int:
    """Exact UTC nanoseconds since the Unix epoch; never a float."""
    m = _TIME.fullmatch(value) if isinstance(value, str) else None
    if not m:
        raise ValueError("Invalid exact UTC timestamp")
    parsed = datetime.datetime.strptime(m[1], "%Y-%m-%dT%H:%M:%S")
    return calendar.timegm(parsed.timetuple()) * 10**9 + int((m[2] or "").ljust(9, "0"))


def decode(raw: bytes | str) -> Any:
    """Strict JSON: duplicate keys and NaN/Infinity are errors."""

    def pairs(items: list[tuple[str, Any]]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for k, v in items:
            if k in out:
                raise ValueError("Duplicate JSON key")
            out[k] = v
        return out

    def constant(_: str) -> Any:
        raise ValueError("Nonfinite JSON constant")

    return json.loads(raw, object_pairs_hook=pairs, parse_constant=constant)


def bitmap_offsets(bitmaps: object) -> tuple[int, ...]:
    """Decode ``"chunk:0xWORD"`` bitmaps; the first member is the most significant bit.

    Only a cross-check: schema 3 requests carry ``txIndices``, decoded by the node itself.
    """
    if not isinstance(bitmaps, list):
        raise ValueError("Missing bitmap vector")
    result: list[int] = []
    previous = -1
    for entry in bitmaps:
        if not isinstance(entry, str) or not _BITMAP.fullmatch(entry):
            raise ValueError("Malformed bitmap")
        chunk_text, word_text = entry.split(":")
        chunk, word = int(chunk_text), int(word_text, 16)
        if not previous < chunk < 65536 or word == 0:
            raise ValueError("Unordered, repeated, zero or oversized bitmap")
        result += [64 * chunk + i for i in range(64) if word & (1 << (63 - i))]
        previous = chunk
    return tuple(result)


def reference_provenance(msg: dict[str, Any]) -> None:
    """Reject anything but schema-3 references (original block-format bytes)."""
    if (
        type(msg.get("txReferenceSchema")) is not int
        or msg["txReferenceSchema"] != REFERENCE_SCHEMA
        or msg.get("txReferenceDomain") != SERIALIZED_DOMAIN
        or msg.get("txEncoding") != ENCODING
    ):
        raise ValueError("Unsupported typed-reference provenance")


def typed_refs(msg: dict[str, Any], membership: bool = False) -> tuple[tuple[str, int], ...]:
    """Schema-3 typed transaction references; ``membership`` also checks index order."""
    reference_provenance(msg)
    if membership and "txReferencesError" in msg:
        raise ValueError("Node could not decode the EB")
    values = msg.get("txReferences")
    if not isinstance(values, list):
        raise ValueError("Missing typed references")
    result = []
    for i, ref in enumerate(values):
        if membership and (type(ref.get("index")) is not int or ref["index"] != i):
            raise ValueError("Membership index/order mismatch")
        result.append(
            (
                full_hash(ref.get("serializedTxHash")),
                natural(ref.get("bytes"), "reference bytes", True),
            )
        )
    return tuple(result)


def identity(tx: dict[str, Any]) -> Identity:
    txid = full_hash(tx.get("txIdFull"))
    value = tx.get("txIdentity")
    if value is None:
        return Identity(txid, None, None)
    if (
        type(value.get("schema")) is not int
        or value["schema"] != REFERENCE_SCHEMA
        or value.get("encoding") != ENCODING
        or value.get("serializedDomain") != SERIALIZED_DOMAIN
        or value.get("derivation") != DERIVATION
        or value.get("ledgerTxId") != txid
    ):
        raise ValueError("Identity provenance mismatch")
    if value.get("status") == "unsupported_era":
        if "serializedTxHash" in value or "bytes" in value:
            raise ValueError("Unsupported identity has fabricated mapping")
        return Identity(txid, None, None)
    if value.get("status") != "mapped":
        raise ValueError("Unknown identity status")
    return Identity(
        txid,
        full_hash(value.get("serializedTxHash")),
        natural(value.get("bytes"), "identity bytes", True),
    )


# Namespace handlers ----------------------------------------------------------------------

_MEMPOOL_KIND = {
    "Mempool.AttemptAdd": ("TraceMempoolAttemptingAdd", Action.ATTEMPT),
    "Mempool.AddedTx": ("TraceMempoolAddedTx", Action.ADMIT),
    "Mempool.RejectedTx": ("TraceMempoolRejectedTx", Action.REJECT),
    "Mempool.RemoveTxs": ("TraceMempoolRemoveTxs", Action.REMOVE),
    "Mempool.ManuallyRemovedTxs": ("TraceMempoolManuallyRemovedTxs", Action.MANUAL),
}

_PROTOCOL_KIND = {
    "TxSubmission.Remote.Receive.ReplyTxs": "MsgReplyTxs",
    "BlockFetch.Remote.Receive.Block": "MsgBlock",
    "LeiosFetch.Remote.Receive.Block": "MsgLeiosBlock",
    "LeiosFetch.Remote.Receive.BlockTxs": "MsgLeiosBlockTxs",
    "LeiosFetch.Remote.Send.BlockTxsRequest": "MsgLeiosBlockTxsRequest",
}

_LOCAL_SUBMISSION = ("TxSubmission.LocalServer.ReceivedTx", "TxSubmission.Local.Receive.SubmitTx")
_ADOPTION_KIND = {
    "ChainDB.AddBlockEvent.AddedToCurrentChain": "AddedToCurrentChain",
    "ChainDB.AddBlockEvent.SwitchedToAFork": "TraceAddBlockEvent.SwitchedToAFork",
}
_CHAIN_BOUNDARY = (
    "ChainSync.Client.RolledBack",
    "ChainSync.Client.FoundIntersection",
    "ChainSync.Client.Termination",
)


def _mempool(ns: str, d: dict[str, Any]) -> dict[str, Any]:
    kind, action = _MEMPOOL_KIND[ns]
    if d.get("kind") != kind:
        raise ValueError("Mempool namespace/kind mismatch")
    requested: list[str] = []
    if action is Action.REMOVE:
        txs = [v["tx"] for v in d["txs"]]
    elif action is Action.MANUAL:
        txs = d["txsInvalidated"]
        requested = [full_hash(v) for v in d["txsRemovedFull"]]
    else:
        txs = [d["tx"]]
    identities = tuple(identity(tx) for tx in txs)
    out: dict[str, Any] = dict(
        action=action,
        identities=identities,
        txids=(*requested, *(i.txid for i in identities)),
    )
    size = d.get("mempoolSize")
    if size is not None:
        out["occupancy"] = natural(size.get("numTxs"), "occupancy")
        out["occupancy_bytes"] = natural(size.get("bytes"), "occupancy bytes")
    return out


def _protocol(ns: str, d: dict[str, Any]) -> dict[str, Any]:
    msg = d.get("msg", {})
    expected = _PROTOCOL_KIND[ns]
    if d.get("kind") != ("Send" if ".Send." in ns else "Recv") or msg.get("kind") != expected:
        raise ValueError("Protocol direction/kind mismatch")
    if expected == "MsgReplyTxs":
        txids = tuple(full_hash(v) for v in msg["txIdsFull"])
        if natural(msg.get("numTxs"), "reply count") != len(txids):
            raise ValueError("Body reply count mismatch")
        return dict(action=Action.BODY, txids=txids, channel=Channel.REMOTE_SUBMISSION)
    if expected == "MsgBlock":
        # Patch 0005 adds the body's full ledger txids. An era without them, or a node
        # without the patch, is an error here, never an empty body.
        if "txIdsUnavailable" in msg:
            raise ValueError("RB transaction ids unavailable for this era")
        values = msg.get("txIdsFull")
        if not isinstance(values, list):
            raise ValueError("Missing RB transaction ids")
        return dict(
            action=Action.RB,
            rb=full_hash(msg.get("blockHash")),
            txids=tuple(full_hash(v) for v in values),
            channel=Channel.RB_BODY,
        )
    if expected == "MsgLeiosBlock":
        eb, refs = full_hash(msg.get("ebHash")), typed_refs(msg, membership=True)
        if eb_body_hash(refs) != eb:
            raise ValueError("Ordered EB body identity mismatch")
        return dict(action=Action.EB, eb=eb, refs=refs)
    if expected == "MsgLeiosBlockTxs":
        # Replies do not name their EB; never invent one.
        refs = typed_refs(msg)
        if natural(msg.get("numTxs"), "Leios reply count") != len(refs):
            raise ValueError("Leios reply count mismatch")
        return dict(action=Action.WIRE_BODY, refs=refs, channel=Channel.LEIOS_FETCH)
    reference_provenance(msg)
    values = msg.get("txIndices")
    if not isinstance(values, list) or not values:
        raise ValueError("Missing requested positions")
    indices = tuple(natural(v, "requested position") for v in values)
    if any(a >= b for a, b in itertools.pairwise(indices)):
        raise ValueError("Requested positions not strictly ascending")
    # The node decodes txIndices with consensus's own function; the bitmap decode is an
    # independent check that the two agree.
    if bitmap_offsets(msg.get("bitmaps")) != indices:
        raise ValueError("Requested positions disagree with the bitmaps")
    if natural(msg.get("numTxs"), "fetch count") != len(indices):
        raise ValueError("Fetch count mismatch")
    return dict(action=Action.FETCH, eb=full_hash(msg.get("ebHash")), indices=indices)


def _local_submission(ns: str, d: dict[str, Any]) -> dict[str, Any]:
    value = d.get("txIdFull") if ns.endswith("ReceivedTx") else d.get("msg", {}).get("txIdFull")
    return dict(action=Action.BODY, txids=(full_hash(value),), channel=Channel.LOCAL_SUBMISSION)


def _adoption(ns: str, d: dict[str, Any]) -> dict[str, Any]:
    if d.get("kind") != _ADOPTION_KIND[ns]:
        raise ValueError("Adoption namespace/kind mismatch")
    rb = full_hash(d.get("tipBlockHash"))
    headers = d.get("headers")
    if not isinstance(headers, list) or not headers:
        raise ValueError("Detailed adopted suffix headers missing")
    # Header hashes are sometimes JSON-quoted strings inside the string.
    hashes = tuple(
        full_hash(json.loads(h["hash"]) if h["hash"].startswith('"') else h["hash"])
        for h in headers
    )
    if len(hashes) != len(set(hashes)) or hashes[-1] != rb:
        raise ValueError("Adopted suffix tip/order/duplicates mismatch")
    # Despite its name, the node computes tipBlockParentHash from the *old* fragment's head.
    # After a fork or a multi-header adoption it is the prior local tip, not the new parent.
    return dict(
        action=Action.ADOPT,
        rb=rb,
        headers=hashes,
        prior_local_tip=full_hash(d.get("tipBlockParentHash")),
    )


def parse(raw: bytes | str, host: str) -> Observation | None:
    """Parse one JSON line from ``host``; return ``None`` for namespaces the model ignores."""
    e = decode(raw)
    if not isinstance(e, dict):
        raise ValueError("JSON event is not an object")
    if e.get("host") != host:
        raise ValueError("Observer host mismatch")
    t = timestamp(e.get("at"))
    ns, d = e.get("ns"), e.get("data", {})
    if ns in _MEMPOOL_KIND:
        fields = _mempool(ns, d)
    elif ns in _PROTOCOL_KIND:
        fields = _protocol(ns, d)
    elif ns in _LOCAL_SUBMISSION:
        fields = _local_submission(ns, d)
    elif ns in _ADOPTION_KIND:
        fields = _adoption(ns, d)
    elif ns in _CHAIN_BOUNDARY:
        fields = dict(action=Action.CHAIN_BOUNDARY)
    else:
        return None
    return Observation(time_ns=t, namespace=ns, thread=str(e.get("thread", "")), **fields)
