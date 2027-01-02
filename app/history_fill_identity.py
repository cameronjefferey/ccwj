"""Keep distinct broker fills that share the same economic cells.

SnapTrade can return two separate orders with the same date, symbol,
quantity, price, and fees. Collapsing those rows on the economic key
drops a real fill. When the broker ships a unique activity or order id,
that id is the identity: a re-import of the same id still collapses, and
two ids stay two rows.

Rows with no id (CSV uploads, and seed rows written before ids were
stored) still collapse on the economic key. That is the safe choice
without an id: a re-upload of the same file must not double the book,
and two identical CSV lines cannot be told apart.

Cross-source copies of ONE fill still collapse. An ``order:`` row and an
``activity:`` row are paired one-to-one. Extra orders stay only when
there are more orders than activities. A blank-id row is treated as an
older copy of an identified fill at the same key and is dropped once an
identified row is present.

This module does not import Flask, so the warehouse repair job can use
the same rules as the sync merge.
"""
from __future__ import annotations


def normalize_source_id(value) -> str:
    if value is None:
        return ""
    text = str(value).strip()
    if not text or text.lower() in ("nan", "none", "<na>"):
        return ""
    return text


def source_id_kind(value) -> str:
    text = normalize_source_id(value)
    if text.startswith("activity:"):
        return "activity"
    if text.startswith("order:"):
        return "order"
    if text:
        return "other"
    return ""


def activity_source_id(activity_id) -> str:
    text = normalize_source_id(activity_id)
    return f"activity:{text}" if text else ""


def order_source_id(order_id) -> str:
    text = normalize_source_id(order_id)
    return f"order:{text}" if text else ""


def rows_to_drop_for_fill_identity(source_ids, prefer_rank):
    """Return indexes to drop inside one economic-key group.

    ``source_ids`` and ``prefer_rank`` are parallel lists. Lower
    ``prefer_rank`` wins when two rows are the same fill. The caller
    decides that rank (longer description, statement over estimate).
    """
    n = len(source_ids)
    if n <= 1:
        return set()

    order = sorted(range(n), key=lambda i: (prefer_rank[i], i))
    kept_ids = set()
    activities = []
    orders = []
    others = []
    blanks = []
    for i in order:
        sid = normalize_source_id(source_ids[i])
        kind = source_id_kind(sid)
        if sid and sid in kept_ids:
            continue
        if sid:
            kept_ids.add(sid)
        if kind == "activity":
            activities.append(i)
        elif kind == "order":
            orders.append(i)
        elif kind == "other":
            others.append(i)
        else:
            blanks.append(i)

    if activities or others:
        # Identified statements win. Pair each with one order and keep
        # any order that has no statement yet. Blank-id copies are the
        # pre-id seed row or a CSV twin of an identified fill.
        unpaired_orders = orders[len(activities):]
        keep = set(activities + others + unpaired_orders)
    elif orders:
        # Statement posted without an id. Keep one blank statement per
        # order, preferring the longer description, and keep orders that
        # still have no statement.
        keep = set(blanks[:len(orders)] + orders[len(blanks):])
    else:
        # No broker id. One economic fill, same as the old collapse.
        keep = set(others)
        if blanks:
            keep.add(blanks[0])

    return {i for i in range(n) if i not in keep}


def collapse_positions_by_identity(positions, source_id_at, prefer_rank_at):
    """Drop duplicate positions that share one economic key.

    ``positions`` are row indexes in the caller's frame. Returns the
    subset of those indexes that should be removed.
    """
    if len(positions) <= 1:
        return set()
    source_ids = [source_id_at(pos) for pos in positions]
    ranks = [prefer_rank_at(pos) for pos in positions]
    local_drop = rows_to_drop_for_fill_identity(source_ids, ranks)
    return {positions[i] for i in local_drop}
