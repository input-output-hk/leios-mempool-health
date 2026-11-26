"""The current RB's EB outcome, and which envelope hypothetical packing uses.

A certificate in RB *n* can only certify the EB announced by its parent, and only if
the slot gap is at least ``ceil((3*L_hdr + L_vote + L_diff) / slot)`` of the parent's
parameters. Otherwise the RB body alone (``rb_body``) bounds what could have been
included; a possible certificate bounds it by the certified closure (``certified_closure``).
"""

from dataclasses import dataclass
from enum import StrEnum

from .chain import Block
from .observations import full_hash


class Outcome(StrEnum):
    UNAVAILABLE = "unavailable"
    EPOCH_BOUNDARY = "epoch_boundary"
    NO_PRIOR_ANNOUNCEMENT = "no_prior_announcement"
    FORBIDDEN_BY_TIMING = "forbidden_by_timing"
    NOT_CERTIFIED_ELIGIBLE = "not_certified_eligible"
    CERTIFIED = "certified"


class Envelope(StrEnum):
    RB_BODY = "rb_body"
    CERTIFIED_CLOSURE = "certified_closure"


@dataclass(frozen=True)
class Timing:
    outcome: Outcome = Outcome.UNAVAILABLE
    envelope: Envelope | None = None
    minimum_gap_slots: int | None = None
    gap_slots: int | None = None
    reason: str | None = "unqualified_version_or_parameters"


#: The protocol major version whose Leios timing rule this module implements.
LEIOS_PROTOCOL_MAJOR = 12


def minimum_gap_slots(announcement: int, vote: int, diffusion: int, slot_ms: int) -> int:
    """Ceiling of ``(3*announcement + vote + diffusion) / slot_ms`` (all in milliseconds)."""
    return (3 * announcement + vote + diffusion + slot_ms - 1) // slot_ms


def timing(block: Block, slot_ms: int, qualified_node: bool) -> Timing:
    """Classify ``block``; ``qualified_node`` says the observer build is a qualified one."""
    p, current = block.parent_params, block.params
    if (
        not qualified_node
        or p is None
        or current is None
        or p.protocol_major != LEIOS_PROTOCOL_MAJOR
        or current.protocol_major != LEIOS_PROTOCOL_MAJOR
    ):
        return Timing()
    periods = (
        p.leios_announcement_period_length,
        p.leios_vote_period_length,
        p.leios_diffusion_period_length,
    )
    if type(slot_ms) is not int or slot_ms <= 0:
        return Timing()
    announcement, vote, diffusion = periods
    if announcement is None or vote is None or diffusion is None:
        return Timing()
    minimum = minimum_gap_slots(announcement, vote, diffusion, slot_ms)

    if block.previous_hash is None or block.parent_slot is None:
        return Timing(minimum_gap_slots=minimum, reason="missing_exact_parent")
    full_hash(block.previous_hash)
    gap = block.slot_no - block.parent_slot
    if gap <= 0:
        raise ValueError("Nonincreasing exact parent slots")
    if type(block.has_leios_cert) is not bool or not block.parent_announcement_known:
        return Timing(
            minimum_gap_slots=minimum, reason="unknown_certificate_or_parent_announcement"
        )

    if block.epoch_no != block.parent_epoch:
        outcome, envelope = Outcome.EPOCH_BOUNDARY, Envelope.RB_BODY
    elif block.parent_eb is None:
        outcome, envelope = Outcome.NO_PRIOR_ANNOUNCEMENT, Envelope.RB_BODY
    elif gap < minimum:
        outcome, envelope = Outcome.FORBIDDEN_BY_TIMING, Envelope.RB_BODY
    else:
        outcome, envelope = Outcome.NOT_CERTIFIED_ELIGIBLE, Envelope.CERTIFIED_CLOSURE
    if block.has_leios_cert:
        if envelope is not Envelope.CERTIFIED_CLOSURE or block.certified_eb_hash != block.parent_eb:
            raise ValueError("Certificate contradicts exact parent eligibility")
        outcome = Outcome.CERTIFIED
    return Timing(outcome, envelope, minimum, gap, None)
