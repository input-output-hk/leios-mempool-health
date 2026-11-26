"""Results -> the renderer's integer-only compact input; no imputation, no floats."""

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

from .calculation import BlockResult
from .figure import DISPLAY_CATEGORIES, METRICS, Cell, Column, CompactFigure


def utc_text(ns: int) -> str:
    """ISO-8601 UTC with exact nanoseconds when they are nonzero."""
    seconds, fraction = divmod(ns, 10**9)
    text = (datetime(1970, 1, 1, tzinfo=UTC) + timedelta(seconds=seconds)).strftime(
        "%Y-%m-%dT%H:%M:%S"
    )
    return text + (f".{fraction:09d}" if fraction else "") + "Z"


def cell(result: BlockResult, metric: str) -> Cell:
    groups = tuple(
        sum(result.groups[source][metric].known_sum for source in sources)
        for sources, *_ in DISPLAY_CATEGORIES.values()
    )
    actual, addition = result.actual[metric], result.additions[metric]
    return Cell(
        groups=groups,
        actual=actual,
        addition=addition,
        accounting=result.accounting_bytes if metric == "signed_bytes" else 0,
        remaining=result.remaining[metric],
        top=result.top[metric],
        estimate_known=actual is not None and addition is not None,
    )


def compact(
    results: Sequence[BlockResult], system_start_ns: int, slot_ms: int, note: str = ""
) -> CompactFigure:
    if not results:
        raise ValueError("No compact results to render")
    columns = []
    for r in sorted(results, key=lambda r: r.slot_no):
        r.validate()
        ns = system_start_ns + r.slot_no * slot_ms * 10**6
        cells = tuple(cell(r, m) for m in METRICS)
        columns.append(
            Column(r.rb_hash, r.block_no, ns, utc_text(ns), str(r.timing.outcome), cells)
        )
    figure = CompactFigure(tuple(columns), note)
    figure.validate()
    return figure
