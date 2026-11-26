"""The few CBOR encodings the model needs, written out byte by byte."""

import hashlib
import re

HASH = re.compile(r"[0-9a-f]{64}\Z")


def uint_size(n: int) -> int:
    """Length in bytes of the shortest CBOR encoding of the unsigned integer ``n``."""
    if n < 0:
        raise ValueError("Negative CBOR uint")
    if n < 24:
        return 1
    if n < 2**8:
        return 2
    if n < 2**16:
        return 3
    if n < 2**32:
        return 5
    return 9


def _head(major: int, n: int) -> bytes:
    """Shortest CBOR head for ``n`` with a Word32 range check."""
    if type(n) is not int or not 0 <= n <= 0xFFFFFFFF:
        raise ValueError("EB CBOR value outside Word32")
    if n < 24:
        return bytes([(major << 5) | n])
    if n <= 0xFF:
        return bytes([(major << 5) | 24]) + n.to_bytes(1, "big")
    if n <= 0xFFFF:
        return bytes([(major << 5) | 25]) + n.to_bytes(2, "big")
    return bytes([(major << 5) | 26]) + n.to_bytes(4, "big")


def eb_body_hash(refs: list[tuple[str, int]] | tuple[tuple[str, int], ...]) -> str:
    """Hash of an EB body, which lists its transactions as ``(serialized hash, size)`` pairs.

    The pinned node encodes the list as a *definite CBOR map* in list order, so order and
    duplicate keys are preserved; it is not a sorted dictionary. Each key is a 32-byte byte
    string and each value is the shortest Word32 size. Matching this hash proves body
    identity only, not validity, availability or certification.
    """
    parts = [_head(5, len(refs))]
    for txhash, size in refs:
        if not isinstance(txhash, str) or not HASH.fullmatch(txhash):
            raise ValueError("Invalid EB member hash")
        parts += [b"\x58\x20", bytes.fromhex(txhash), _head(0, size)]
    return hashlib.blake2b(b"".join(parts), digest_size=32).hexdigest()
