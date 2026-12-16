"""Per-date links from a position chart point to one day or one trade.

The day-by-day review stays a list of recent days. These links are how a
chart point opens a single day, or one trade that runs longer than a day,
including dates the review has not rendered.

A day trade is anything opened and closed the same day: a same-day option
(including one whose expiry is later), a 0DTE, or shares bought and sold
the same day. Multi-day means the position was held overnight, or is still
open. A date with neither shows the value only.
"""

from __future__ import annotations

import hashlib
import re
from datetime import date

_DAY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_TRADE_RE = re.compile(r"^[0-9a-f]{16}$")
_EPS = 1e-6
_MONTHS = (
    "Jan", "Feb", "Mar", "Apr", "May", "Jun",
    "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
)
_FLAT_ACTIONS = frozenset({
    "option_expired", "option_assigned", "option_exercised",
})
_OPT_PLUS = frozenset({"option_buy_to_open", "option_buy_to_close"})
_OPT_MINUS = frozenset({"option_sell_to_open", "option_sell_to_close"})
_EQ_PLUS = frozenset({"equity_buy", "dividend_reinvest"})
_EQ_SELL = frozenset({"equity_sell"})
_EQ_SHORT = frozenset({"equity_sell_short"})
# Opens before closes when two fills share a date and a row id. Same-day
# sells are ordered by size separately so a large sell cannot drop a smaller one.
_ACTION_RANK = {
    "equity_buy": 0,
    "dividend_reinvest": 1,
    "option_buy_to_open": 0,
    "option_sell_to_open": 0,
    "equity_sell": 2,
    "equity_sell_short": 3,
    "option_buy_to_close": 2,
    "option_sell_to_close": 2,
    "option_expired": 3,
    "option_assigned": 3,
    "option_exercised": 3,
}


def parse_chart_focus(args):
    """``None`` when the position page should render as usual.

    ``kind='bad'`` is a friendly miss (the date or id is not usable).
    ``kind='day'`` / ``kind='trade'`` is the focused view.
    """
    if args is None:
        return None
    day = (args.get("day") or "").strip()
    trade = (args.get("trade") or "").strip()
    if not day and not trade:
        return None
    if day:
        if not _DAY_RE.match(day):
            return {"kind": "bad", "reason": "date"}
        try:
            parsed = date.fromisoformat(day)
        except ValueError:
            return {"kind": "bad", "reason": "date"}
        return {"kind": "day", "day": parsed}
    if not _TRADE_RE.match(trade):
        return {"kind": "bad", "reason": "trade"}
    return {"kind": "trade", "trade": trade}


def series_change(dates, totals, iso):
    """Running total on ``iso`` minus the previous point. None if ``iso`` is absent."""
    if not dates or totals is None or not iso:
        return None
    try:
        index = list(dates).index(iso)
    except ValueError:
        return None
    if index >= len(totals):
        return None
    current = _num(totals[index])
    if current is None:
        return None
    previous = 0.0
    if index > 0:
        earlier = _num(totals[index - 1])
        if earlier is not None:
            previous = earlier
    return current - previous


def classify_chart_book(fills, label_map=None, splits=None, held=None):
    """Group normalized fills into day-trades and multi-day trades.

    ``fills`` are the story engine's normalized rows (``occ``,
    ``same_day_expiry``, ``state_key``). ``label_map`` is the same
    ``{tenant_id: nickname}`` map the review uses. ``splits`` is
    ``[(date, ratio)]`` from the same split events the review applies
    to     running shares (a 3-for-1 is ``3.0``), applied before that day's
    fills. ``held`` maps ``state_key`` to shares still on the broker
    snapshot. ``None`` means the snapshot was not loaded. An empty map
    means nothing is held. Returns a :class:`ChartBook`.
    """
    book = ChartBook()
    rows = [f for f in (fills or []) if isinstance(f, dict) and f.get("date")]
    if not rows:
        return book
    rows.sort(key=_fill_sort_key)
    multi = len({f.get("state_key") or "" for f in rows if f.get("state_key")}) > 1
    label_map = label_map or {}

    episodes = []
    opt_state = {}
    eq_state = {}
    share_flow = {}
    day_only = set()
    splits_by_day = {}
    for item in splits or []:
        if not item or len(item) < 2 or not item[0] or not item[1]:
            continue
        splits_by_day.setdefault(item[0], []).append(item[1])
    by_day = {}
    for fill in rows:
        by_day.setdefault(fill["date"], []).append(fill)

    for day in sorted(set(by_day) | set(splits_by_day)):
        for ratio in splits_by_day.get(day, []):
            try:
                factor = float(ratio)
            except (TypeError, ValueError):
                continue
            if factor <= 0 or abs(factor - 1.0) <= 1e-9:
                continue
            for state in eq_state.values():
                if abs(state["shares"]) > _EPS:
                    state["shares"] *= factor
                    _note_peak(state)
        for fill in _small_sells_first(by_day.get(day, [])):
            action = fill.get("action") or ""
            tenant = fill.get("state_key") or ""
            if fill.get("is_option"):
                key = (tenant, fill.get("trade_symbol") or fill.get("description") or "")
                state = opt_state.setdefault(key, {"net": 0.0, "ep": None})
                delta = _option_delta(action, fill.get("quantity"))
                if delta is None:
                    continue
                _apply(state, delta, fill, "o", key[1], episodes, label_map)
                continue
            if action not in _EQ_PLUS and action not in _EQ_SELL and action not in _EQ_SHORT:
                continue
            state = eq_state.setdefault(tenant, {"shares": 0.0, "ep": None})
            _apply_shares(state, fill, episodes, day_only, label_map)
            if action == "dividend_reinvest":
                continue
            qty = abs(float(fill.get("quantity") or 0))
            flow = share_flow.setdefault((tenant, fill["date"]), {"buy": 0.0, "sell": 0.0})
            if action == "equity_buy":
                flow["buy"] += qty
            elif action in _EQ_SELL or action in _EQ_SHORT:
                flow["sell"] += qty

    _close_split_dust(eq_state, held)

    for ep in episodes:
        if _reinvest_only(ep):
            continue
        # Held overnight, or still open. A same-day round trip is a day
        # trade even when the option's expiry is later. A 0DTE whose
        # expiry line posts the next session was not held overnight.
        one_day = ep["close"] is not None and ep["open"] == ep["close"]
        day_trade = one_day or (ep["kind"] == "o" and ep["same_day_expiry"])
        public = _public_trade(ep, multi=multi)
        book.trades[public["id"]] = {
            **public,
            "fills": list(ep["fills"]),
            "open_date": ep["open"],
            "close_date": ep["close"],
        }
        if day_trade:
            for fill in ep["fills"]:
                slot = book._slot(fill["date"].isoformat())
                slot["day"] = True
            continue
        seen = set()
        for fill in ep["fills"]:
            iso = fill["date"].isoformat()
            if iso in seen:
                continue
            seen.add(iso)
            book._slot(iso)["trades"].append(public)

    for (_tenant, day), flow in share_flow.items():
        if flow["buy"] > _EPS and flow["sell"] > _EPS:
            book._slot(day.isoformat())["day"] = True
    for day in day_only:
        book._slot(day.isoformat())["day"] = True

    for slot in book.by_date.values():
        slot["trades"].sort(key=lambda t: (t.get("label") or "", t.get("id") or ""))
    return book


class ChartBook:
    def __init__(self):
        self.by_date = {}
        self.trades = {}

    def _slot(self, iso):
        return self.by_date.setdefault(iso, {"day": False, "trades": []})

    def marker(self, iso):
        row = self.by_date.get(iso) or {}
        trades = []
        for trade in row.get("trades") or []:
            item = {"id": trade["id"], "label": trade["label"]}
            if trade.get("acct"):
                item["acct"] = trade["acct"]
            trades.append(item)
        return {"day": bool(row.get("day")), "trades": trades}

    def get(self, trade_id):
        return self.trades.get(trade_id)


def attach_chart_links(markers, book):
    """Stamp ``day`` and ``trades`` onto story markers. Other keys stay put."""
    for marker in markers or []:
        info = book.marker(marker.get("d")) if book is not None else {"day": False, "trades": []}
        marker["day"] = info["day"]
        marker["trades"] = info["trades"]


def _fill_sort_key(fill):
    """Date, then original row order, then action and size.

    The trades query orders by date only, so two sells on one day arrive
    in whatever order the warehouse returned. Same-day sells are reordered
    again in :func:`_small_sells_first`; this key only makes the rest stable.
    """
    action = fill.get("action") or ""
    return (
        fill["date"],
        fill.get("uid") if fill.get("uid") is not None else 0,
        _ACTION_RANK.get(action, 9),
        abs(float(fill.get("quantity") or 0)),
        float(fill.get("amount") or 0),
        fill.get("trade_symbol") or "",
    )


def _small_sells_first(fills):
    """Within one day, apply a small sell before a larger one.

    A sell bigger than the shares still held closes the lot and drops
    every later sell. Those later sells belong to the same close when
    they sit next to it, with no buy between them. Buys stay where they
    are, so an unexplained sale does not move onto a later purchase.
    """
    out = []
    group = []

    def flush():
        group.sort(key=lambda fill: (
            abs(float(fill.get("quantity") or 0)),
            fill.get("uid") if fill.get("uid") is not None else 0,
            float(fill.get("amount") or 0),
        ))
        out.extend(group)
        group.clear()

    for fill in fills:
        action = fill.get("action") or ""
        if not fill.get("is_option") and action in _EQ_SELL | _EQ_SHORT:
            group.append(fill)
            continue
        flush()
        out.append(fill)
    flush()
    return out


def _note_peak(state):
    ep = state.get("ep")
    if ep is None:
        return
    ep["peak"] = max(float(ep.get("peak") or 0), abs(state["shares"]))


def _close_split_dust(eq_state, held):
    """A fractional share left by split rounding is not an open lot.

    ``100.8926 × 3`` is ``302.68``. The broker can post the sale as a
    whole-share count and leave a fraction under one share in the running
    count, so the trade stays ``–open`` after the warehouse session has
    closed. When that leftover is under one share, or under one percent
    of the lot, and the snapshot holds nothing, the last sale closed it.
    """
    if held is None:
        return
    for key, state in eq_state.items():
        ep = state.get("ep")
        if ep is None or ep.get("close") is not None:
            continue
        left = abs(state["shares"])
        if left <= _EPS:
            continue
        peak = max(float(ep.get("peak") or 0), left)
        if not (left < 1.0 or left < 0.01 * peak):
            continue
        try:
            still = abs(float(held.get(key, 0) or 0))
        except (TypeError, ValueError):
            continue
        if still >= 0.01:
            continue
        sells = [f for f in ep.get("fills") or [] if (f.get("action") in _EQ_SELL)]
        if not sells:
            continue
        ep["close"] = sells[-1]["date"]
        state["shares"] = 0.0
        state["ep"] = None


def _reinvest_only(ep):
    """A lot that was never bought or sold is not a trade button."""
    fills = (ep or {}).get("fills") or []
    return bool(fills) and all(
        (f.get("action") == "dividend_reinvest") for f in fills
    )


def _apply_shares(state, fill, episodes, day_only, label_map):
    """Share lots follow the review's running quantity.

    Dividend reinvestments and assignment deliveries are ordinary share
    fills (``equity_buy`` / ``equity_sell`` / ``dividend_reinvest``), so
    they move the same count. A sale while flat is not a short: only
    ``equity_sell_short`` opens one. The unexplained sale stays on the
    day view and does not swallow a later buy.
    """
    action = fill.get("action") or ""
    qty = abs(float(fill.get("quantity") or 0))
    before = state["shares"]
    if action == "equity_sell" and before <= _EPS:
        day_only.add(fill["date"])
        return
    if action == "equity_sell" and before > _EPS and before - qty < -_EPS:
        ep = state["ep"]
        gap = qty - before
        # A drip lot of a few shares closed by a sale of hundreds is not
        # that lot. The sale belongs to shares that are not in this tape
        # (an opening balance). Attaching it invents a trade the warehouse
        # session does not have. The drips stay off the buttons.
        if (
            ep is not None
            and _reinvest_only(ep)
            and gap >= 1.0
        ):
            state["shares"] = 0.0
            state["ep"] = None
            day_only.add(fill["date"])
            return
        if ep is not None:
            ep["fills"].append(fill)
            ep["close"] = fill["date"]
            state["ep"] = None
        state["shares"] = 0.0
        day_only.add(fill["date"])
        return
    if action in _EQ_PLUS:
        delta = qty
    elif action in _EQ_SELL or action in _EQ_SHORT:
        delta = -qty
    else:
        return
    after = before + delta
    if abs(before) <= _EPS and abs(after) > _EPS:
        if after < 0 and action != "equity_sell_short":
            day_only.add(fill["date"])
            return
        ep = _new_episode(fill, "e", "shares", label_map)
        ep["side"] = "short" if after < 0 else "long"
        state["ep"] = ep
        episodes.append(ep)
    ep = state["ep"]
    if ep is None:
        state["shares"] = before
        day_only.add(fill["date"])
        return
    ep["fills"].append(fill)
    state["shares"] = after
    _note_peak(state)
    if abs(state["shares"]) <= _EPS:
        state["shares"] = 0.0
        ep["close"] = fill["date"]
        state["ep"] = None


def _apply(state, delta, fill, kind, key, episodes, label_map=None):
    if delta == "flat":
        ep = state["ep"]
        if ep is not None:
            ep["fills"].append(fill)
            ep["close"] = fill["date"]
            if fill.get("same_day_expiry"):
                ep["same_day_expiry"] = True
            state["ep"] = None
        state["net"] = 0.0
        return
    before = state["net"]
    ep = state["ep"]
    if abs(before) <= _EPS and abs(before + delta) > _EPS:
        ep = _new_episode(fill, kind, key, label_map)
        state["ep"] = ep
        episodes.append(ep)
    if ep is None:
        state["net"] = before + delta
        return
    ep["fills"].append(fill)
    if fill.get("same_day_expiry"):
        ep["same_day_expiry"] = True
    if not ep.get("occ") and fill.get("occ"):
        ep["occ"] = fill["occ"]
    if not ep.get("account"):
        ep["account"] = (fill.get("account") or "").strip()
    state["net"] = before + delta
    if abs(state["net"]) <= _EPS:
        state["net"] = 0.0
        ep["close"] = fill["date"]
        state["ep"] = None


def _option_delta(action, quantity):
    qty = abs(float(quantity or 0))
    if action in _FLAT_ACTIONS:
        return "flat"
    if action in _OPT_PLUS:
        return qty
    if action in _OPT_MINUS:
        return -qty
    return None


def _new_episode(fill, kind, key, label_map):
    tenant = fill.get("state_key") or ""
    raw = (fill.get("account") or "").strip()
    named = (label_map or {}).get(tenant) if tenant else None
    return {
        "kind": kind,
        "key": key,
        "tenant": tenant,
        "account": (str(named).strip() if named else raw),
        "open": fill["date"],
        "close": None,
        "fills": [],
        "same_day_expiry": False,
        "occ": fill.get("occ") or {},
    }


def _public_trade(ep, multi=False):
    label = _trade_label(ep)
    trade = {
        "id": stable_trade_id(ep["kind"], ep["tenant"], ep["key"], ep["open"]),
        "label": label,
        "open": ep["open"].isoformat(),
        "close": ep["close"].isoformat() if ep["close"] else None,
        "kind": ep["kind"],
    }
    if multi and ep.get("account"):
        trade["acct"] = ep["account"]
    return trade


def stable_trade_id(kind, tenant, key, open_day):
    """16 hex chars. Same open, contract, and account always hash the same."""
    raw = f"{kind}|{tenant or ''}|{key or ''}|{open_day.isoformat()}"
    return hashlib.sha1(raw.encode()).hexdigest()[:16]


def _trade_label(ep):
    span = _span(ep["open"], ep["close"])
    if ep["kind"] == "e":
        return f"Shares · {span}"
    occ = ep.get("occ") or {}
    if occ:
        side = "call" if occ.get("option_type") == "call" else "put"
        strike = _strike(occ.get("strike"))
        name = f"{strike} {side}"
    else:
        name = (ep.get("key") or "Option").strip() or "Option"
    return f"{name} · {span}"


def _span(open_day, close_day):
    start = _short_day(open_day)
    if close_day is None:
        return f"{start}–open"
    if close_day == open_day:
        return start
    end = _short_day(close_day)
    if close_day.year != open_day.year:
        start = f"{start}, {open_day.year}"
        end = f"{end}, {close_day.year}"
    return f"{start}–{end}"


def _short_day(day):
    return f"{_MONTHS[day.month - 1]} {day.day}"


def _strike(strike):
    try:
        value = float(strike)
    except (TypeError, ValueError):
        return "Option"
    if abs(value - round(value)) < 1e-6:
        return f"${int(round(value)):,}"
    return f"${value:,.2f}"


def _num(value):
    try:
        if value is None:
            return None
        number = float(value)
    except (TypeError, ValueError):
        return None
    if number != number:
        return None
    return number
