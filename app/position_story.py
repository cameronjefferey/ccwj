"""Position story engine — plain-English narrative of a position.

Turns the raw fill stream into the story a trader would tell a friend:
"opened an iron condor", "rolled the calls up and out", "kept the full
premium", "three quiet weeks of theta doing the work". Two outputs feed the
Position Detail page:

  story_items   — chronological narrative rows for the Story card. Two
                  shapes: event days (headline + raw fills underneath)
                  and interludes (what happened BETWEEN trades, computed
                  from the daily-mark chart series — the data no broker
                  dashboard has).
  story_markers — one dot per event day for the chart overlay. ``t``
                  is still the wrapped review headline (the chart-read
                  brief). ``tips`` is the compact chart card: a short
                  action label and the cash that changed hands.

This is a deterministic fill state machine, not an LLM. It never reads
Strategy Breakdown; it names maneuvers from the fills and the running
share/option state. Defined-risk opens (iron condor, vertical, strangle)
whose legs land within 7 days are grouped from matching fills so a
condor's short put is not mislabeled a wheel — named on the last wing.
Detection is NEVER speculative about intent beyond
what the fills mechanically show (see AGENTS.md pattern-detection rules:
evidence, not psychology). "Cash-secured" for a short put and "covered"
for a short call describe the standard structure implied by the position
state we can see, not the trader's margin arrangement.

Dividends come from int_dividend_events (synthetic pipeline covers
JEPI-class positions where the broker never shipped explicit dividend
rows); interest / fees / transfers are account noise, not position
story, and are skipped.
"""

from __future__ import annotations

import re
from datetime import date, datetime, timedelta

import pandas as pd

from app.chart_tooltip import format_tip_date, present_tip
from app.option_formatting import parse_occ as _parse_occ_symbol

__all__ = [
    "build_position_story",
    "compose_mirror",
    "compose_story_summary",
    "parse_occ",
    "_behavior_candidates",
    "_new_stats",
    "_money",
    "_span_text",
]


# Interludes only narrate stretches a human would call "waiting":
# at least ~2.5 weeks of silence AND a move worth talking about.
_INTERLUDE_MIN_DAYS = 16
_INTERLUDE_MIN_MOVE = 250.0

# A "break" is a long silence while FLAT — you closed out and walked away.
# Chapter-break copy instead of P&L narration (there is no position to mark).
_BREAK_MIN_DAYS = 45

# Classification pairs verticals / condors within 7 days. The review uses
# the same window so a condor legged in Monday–Wednesday is one structure.
_STRUCTURE_MAX_SPAN_DAYS = 7


def parse_occ(trade_symbol):
    """Parse an option symbol into {expiry, option_type, strike}.

    The warehouse stores compact OCC with no space (``SPXW251022C06700000``).
    Demo seeds and Schwab exports use long form (``NVDA 09/18/2026 220 C``).
    Space-padded OSI (``RKLB 250117C00037000``) still parses. A regex that
    required whitespace before the date block rejected both compact and
    long form, so the chart tip fell back to "× options" and roll / spread
    detection never saw the legs.

    Returns None for equity rows and unparseable strings. The shape stays
    the story shape (expiry date, call/put, strike) — not the raw OCC dict.
    """
    parsed = _parse_occ_symbol(trade_symbol)
    if not parsed:
        return None
    cp = parsed.get("cp")
    if cp not in ("C", "P"):
        return None
    try:
        expiry = date(2000 + int(parsed["yy"]), int(parsed["mm"]), int(parsed["dd"]))
        strike = float(parsed["strike"])
    except (TypeError, ValueError, OverflowError):
        return None
    return {
        "expiry": expiry,
        "option_type": "call" if cp == "C" else "put",
        "strike": strike,
    }


def _num(v):
    try:
        f = float(v)
        return None if pd.isna(f) else f
    except (TypeError, ValueError):
        return None


def _money(v, decimals=0):
    """$1,234 (positive magnitude only — sign is carried by the sentence)."""
    return f"${abs(v):,.{decimals}f}"


def _fmt_strike(strike):
    if strike == int(strike):
        return f"${int(strike)}"
    return f"${strike:g}"


def _strike_body(strike):
    """'6,700' / '12.50' — the number half of a chart-tip contract."""
    value = float(strike)
    if abs(value - round(value)) < 1e-6:
        return f"{int(round(value)):,}"
    return f"{value:,.2f}"


def _tip_contract(occ):
    """'$6,700C' / '$12.50P'. Chart tips use the letter, not the word."""
    letter = "C" if occ.get("option_type") == "call" else "P"
    return f"${_strike_body(occ['strike'])}{letter}"


def _spread_pair(fills):
    """'$215/$220C' — strikes low to high, one call/put letter."""
    letter = "C" if fills[0]["occ"]["option_type"] == "call" else "P"
    strikes = sorted(float(f["occ"]["strike"]) for f in fills)
    return f"${_strike_body(strikes[0])}/${_strike_body(strikes[-1])}{letter}"


_BARE_LIFECYCLE = ("Expired", "Assigned", "Exercised")


def _finalize_day_tips(tips):
    """Account nicknames are a day-level fact, and bare lifecycle words collapse.

    Show the account only when this day's tips come from two or more
    physical accounts. A position that spans accounts still omits the
    name on a day that only one of them traded. Two unparsed "Expired"
    lines with no contract and no symbol become one — a parsed expiry
    names the strike and is kept.
    """
    keys = set()
    for tip in tips or []:
        key = tip.get("_acct_key")
        if key:
            keys.add(key)
    show_acct = len(keys) >= 2
    out = []
    seen_bare = set()
    for tip in tips or []:
        if not tip:
            continue
        acct = (tip.pop("_acct", None) or "").strip()
        tip.pop("_acct_key", None)
        if show_acct and acct:
            tip["acct"] = acct
        label = (tip.get("label") or "").strip()
        if label in _BARE_LIFECYCLE and not tip.get("amount"):
            if label in seen_bare:
                continue
            seen_bare.add(label)
        out.append(tip)
    return out


def _fmt_expiry(expiry, anchor):
    """"Jan 17" within the same year as the trade, "Jan 17 '26" across years."""
    try:
        if expiry.year == anchor.year:
            return expiry.strftime("%b %-d")
        return expiry.strftime("%b %-d '%y") 
    except (AttributeError, ValueError):
        return str(expiry)


def _plural(n, word):
    n = int(round(abs(n)))
    return f"{n} {word}{'s' if n != 1 else ''}"


def _qty_times(n):
    """'2' / '1,500' / '12.5' — the count in a compact chart label."""
    n = abs(n or 0)
    if abs(n - round(n)) < 1e-6:
        return f"{int(round(n)):,}"
    return f"{n:,.2f}".rstrip("0").rstrip(".")


def _shares(q):
    return _plural(q, "share")


def _contracts(q):
    return _plural(q, "contract")


# ── Per-fill normalization ───────────────────────────────────────────────

_RAW_VERBS = {
    "equity_buy": ("Bought", "buy"),
    "equity_sell": ("Sold", "sell"),
    "equity_sell_short": ("Sold short", "sell"),
    "option_sell_to_open": ("Sold to open", "sell"),
    "option_buy_to_open": ("Bought to open", "buy"),
    "option_buy_to_close": ("Bought to close", "buy"),
    "option_sell_to_close": ("Sold to close", "sell"),
    "option_expired": ("Expired", "lifecycle"),
    "option_assigned": ("Assigned", "lifecycle"),
    "option_exercised": ("Exercised", "lifecycle"),
    "dividend_reinvest": ("Dividend reinvested", "income"),
}


def _fill_is_settlement(fill) -> bool:
    """Expiry and cash settlement are not a trade that closed the contract.

    A roll is a buy-to-close (or sell-to-close) plus a new open. The Oct 1
    SPXW settlement posted on Oct 2 is not that close, even when the
    action says buy-to-close.
    """
    action = str((fill or {}).get("action") or "")
    if action in ("option_expired", "option_assigned", "option_exercised"):
        return True
    desc = str((fill or {}).get("description") or "").lower()
    if "as of" in desc or "cash settlement" in desc or "settled at expiry" in desc:
        return True
    occ = (fill or {}).get("occ") or {}
    expiry = _as_day(occ.get("expiry"))
    traded = _as_day((fill or {}).get("date"))
    if expiry is not None and traded is not None and expiry < traded:
        return True
    return False


def _as_day(value):
    """A calendar date, whether the fill stored a date, a timestamp, or text."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value)[:10]
    try:
        return date.fromisoformat(text)
    except ValueError:
        return None


def _normalize_fills(trades_df):
    """Yield one dict per story-relevant fill, oldest first."""
    if trades_df is None or trades_df.empty or "trade_date" not in trades_df.columns:
        return []
    fills = []
    for _, r in trades_df.iterrows():
        action = str(r.get("action") or "").strip()
        if action not in _RAW_VERBS:
            continue
        d = _as_day(r.get("trade_date"))
        if d is None:
            continue
        tsym = str(r.get("trade_symbol") or "").strip()
        raw_tenant_id = r.get("tenant_id")
        tenant_id = (
            ""
            if raw_tenant_id is None or pd.isna(raw_tenant_id)
            else str(raw_tenant_id).strip()
        )
        account = str(r.get("account") or "")
        fills.append({
            "date": d,
            "action": action,
            "account": account,
            # account is a display label and can collide across physical
            # accounts.  State must follow the broker-stable tenant grain or
            # shares/options in two "Schwab Account" tenants fuse into one
            # fictional position.  The account fallback keeps synthetic and
            # legacy callers that do not carry tenant_id working.
            "state_key": tenant_id or account,
            "is_option": str(r.get("instrument_type") or "") in ("Call", "Put"),
            "trade_symbol": tsym,
            "occ": parse_occ(tsym),
            "quantity": _num(r.get("quantity")) or 0.0,
            "price": _num(r.get("price")),
            "amount": _num(r.get("amount")) or 0.0,
            "description": str(r.get("description") or ""),
        })
    fills.sort(key=lambda f: f["date"])
    _stamp_same_day_expiry(fills)
    _opens_before_closes(fills)
    for i, f in enumerate(fills):
        f["uid"] = i
    return fills


_OPEN_BEFORE_CLOSE = {
    "option_sell_to_open": 0,
    "option_buy_to_open": 0,
    "equity_buy": 0,
    "option_buy_to_close": 1,
    "option_sell_to_close": 1,
    "equity_sell": 1,
    "equity_sell_short": 1,
    "option_expired": 2,
    "option_assigned": 2,
    "option_exercised": 2,
}


def _stamp_same_day_expiry(fills):
    """A contract opened on its expiry date is a same-day expiry.

    Both the open and the later close carry the flag so a next-day
    0DTE is not paired with it as a roll.
    """
    opened_on = {}
    for fill in fills:
        if fill["action"] not in ("option_sell_to_open", "option_buy_to_open"):
            continue
        occ = fill.get("occ") or {}
        if not occ:
            continue
        opened_on.setdefault(
            (fill.get("state_key"), fill.get("trade_symbol")),
            fill["date"],
        )
    for fill in fills:
        occ = fill.get("occ") or {}
        opened = opened_on.get((fill.get("state_key"), fill.get("trade_symbol")))
        fill["same_day_expiry"] = bool(
            occ and opened is not None and opened == occ.get("expiry")
        )


def _opens_before_closes(fills):
    """Within one contract and one day, process the open before the close.

    Fills share a date and the warehouse row order is not a time. Sorting
    every open on the account before every close would narrate a same-day
    covered call before the shares. Only the slots of one contract move.
    """
    groups = {}
    for index, fill in enumerate(fills):
        if not fill.get("is_option") or not fill.get("trade_symbol"):
            continue
        key = (fill["date"], fill.get("state_key"), fill["trade_symbol"])
        groups.setdefault(key, []).append(index)
    for slots in groups.values():
        if len(slots) < 2:
            continue
        ordered = sorted(
            (fills[i] for i in slots),
            key=lambda fill: (
                _OPEN_BEFORE_CLOSE.get(fill["action"], 4),
                fill.get("price") or 0.0,
                fill.get("amount") or 0.0,
                fill.get("quantity") or 0.0,
            ),
        )
        for slot, fill in zip(sorted(slots), ordered):
            fills[slot] = fill


_CLOSE_ACTIONS = frozenset({
    "option_buy_to_close", "option_sell_to_close",
    "option_expired", "option_assigned", "option_exercised",
})


def _apply_closed_contract_tiles(stats, fills, structure_plan=None):
    """Income net from fully closed short-option structures.

    Premium collected stays the gross credit. When the closed result
    is a different dollar, the tile shows that net and still names
    what was collected. Defined-risk structures include their bought
    wings: reporting only the short leg can reverse the sign of the
    strategy's result. An incomplete structure leaves the tile on gross
    premium because the fill tape cannot yet state its net outcome.
    """
    books = {}
    for fill in fills or []:
        if not fill.get("is_option") or not fill.get("trade_symbol"):
            continue
        key = (fill.get("state_key"), fill.get("trade_symbol"))
        books.setdefault(key, []).append(fill)

    uid_rows = {
        fill.get("uid"): fill for fill in (fills or [])
        if fill.get("uid") is not None
    }
    structure_groups = []
    structured_short_keys = set()
    for hits in (structure_plan or {}).values():
        for _sentence, uids, _kind, _tip, long_only in hits:
            if long_only:
                continue
            opens = [uid_rows.get(uid) for uid in uids]
            opens = [row for row in opens if row is not None]
            actions = {row.get("action") for row in opens}
            if not {
                "option_sell_to_open", "option_buy_to_open",
            }.issubset(actions):
                continue
            keys = {
                (row.get("state_key"), row.get("trade_symbol"))
                for row in opens
            }
            short_keys = {
                (row.get("state_key"), row.get("trade_symbol"))
                for row in opens
                if row.get("action") == "option_sell_to_open"
            }
            structure_groups.append((keys, short_keys))
            structured_short_keys.update(short_keys)

    income_net = 0.0
    closed_shorts = 0
    consumed_short_keys = set()
    for keys, short_keys in structure_groups:
        if short_keys & consumed_short_keys:
            continue
        if not all(
            any(row.get("action") in _CLOSE_ACTIONS for row in books.get(key, ()))
            for key in keys
        ):
            continue
        income_net += sum(
            float(row.get("amount") or 0)
            for key in keys
            for row in books.get(key, ())
        )
        closed_shorts += len(short_keys)
        consumed_short_keys.update(short_keys)

    all_short_keys = {
        key for key, rows in books.items()
        if any(row.get("action") == "option_sell_to_open" for row in rows)
    }
    for key, rows in books.items():
        if key in structured_short_keys:
            continue
        opened_short = any(row.get("action") == "option_sell_to_open" for row in rows)
        closed = any(row.get("action") in _CLOSE_ACTIONS for row in rows)
        if not (opened_short and closed):
            continue
        income_net += sum(float(row.get("amount") or 0) for row in rows)
        closed_shorts += 1
    stats["income_net"] = income_net
    stats["closed_shorts"] = closed_shorts
    stats["income_short_contracts"] = len(all_short_keys)


def _raw_event(fill):
    """The literal fill line shown under the headline (old story format)."""
    verb, kind = _RAW_VERBS[fill["action"]]
    bits = []
    q = fill["quantity"]
    if q:
        bits.append(f"{abs(q):,.0f}{'×' if fill['is_option'] else ' sh'}")
    if fill["is_option"] and fill["trade_symbol"]:
        bits.append(fill["trade_symbol"])
    if fill["price"]:
        bits.append(f"@ ${fill['price']:,.2f}")
    return {"verb": verb, "kind": kind, "detail": " ".join(bits),
            "amount": fill["amount"]}


def _new_stats():
    """The behavioral fingerprint accumulated while narrating.

    Every counter is recorded by the same branch that writes the story
    sentence, so the mirror (compose_mirror) can never disagree with the
    chapters. Dollars are magnitudes; wins/losses are realized contract
    outcomes the engine could pair up (flat after close / expiry).
    """
    return {
        "rolls": 0, "roll_credit": 0.0,
        "covered_calls": 0, "cc_rent": 0.0,
        "puts_sold": 0, "premium_collected": 0.0,
        "long_opens": 0, "long_risk": 0.0,
        "expired_kept": 0, "expired_premium": 0.0,
        "expired_lost": 0, "expired_lost_premium": 0.0,
        "contract_wins": 0, "contract_win_total": 0.0,
        "contract_losses": 0, "contract_loss_total": 0.0,
        # Directional tile: buy-to-open contracts only, including the
        # ones that expired or were exercised. Bought-back shorts stay
        # in contract_wins / contract_losses and out of these.
        "short_calls": 0,
        "long_wins": 0, "long_win_total": 0.0,
        "long_losses": 0, "long_loss_total": 0.0,
        "assignments": 0, "wheels_opened": 0, "wheels_completed": 0,
        "stock_opens": 0, "adds": 0, "trims": 0,
        "dividend_total": 0.0, "drip_shares": 0.0,
        "quiet_gain": 0.0, "quiet_loss": 0.0, "away_breaks": 0,
        "splits": 0, "chapters": 0, "span_days": 0,
        # Always present so a book of mixed symbols can be summed.
        # 0 means no closed short yet; the tile still shows premium
        # collected until a close makes this a different dollar.
        "income_net": 0.0,
        "closed_shorts": 0,
        "income_short_contracts": 0,
    }


# ── The state machine ────────────────────────────────────────────────────

class _AccountState:
    """Running per-account position state as of the day being narrated."""

    def __init__(self):
        self.shares = 0.0
        # occ trade_symbol -> {"net": signed contracts, "cash": running cash}
        self.options = {}
        # Wheel: short-put -> assignment -> covered calls -> called away.
        self.wheel_active = False
        self.wheel_premium = 0.0

    def opt(self, tsym):
        return self.options.setdefault(tsym, {"net": 0.0, "cash": 0.0})


def _match_roll_pairs(closes, opens, consumed=None):
    """Reciprocal one-to-one roll pairs from one account and one day."""
    consumed = consumed or set()

    def _compatible(close, opened):
        if id(close) in consumed or id(opened) in consumed:
            return False
        if not close["occ"] or not opened["occ"] or _fill_is_settlement(close):
            return False
        if opened["occ"]["option_type"] != close["occ"]["option_type"]:
            return False
        if abs(abs(opened["quantity"]) - abs(close["quantity"])) > 1e-6:
            return False
        # Same-day expiry contracts are scalps. Closing one and opening
        # the next session's 0DTE is not a roll.
        if close.get("same_day_expiry") or opened.get("same_day_expiry"):
            return False
        return not (
            opened["occ"]["strike"] == close["occ"]["strike"]
            and opened["occ"]["expiry"] == close["occ"]["expiry"]
        )

    candidates = {
        id(close): [opened for opened in opens if _compatible(close, opened)]
        for close in closes
    }
    open_hits = {}
    for matches in candidates.values():
        for opened in matches:
            open_hits[id(opened)] = open_hits.get(id(opened), 0) + 1
    pairs = []
    for close in closes:
        matches = candidates.get(id(close)) or []
        if len(matches) == 1 and open_hits.get(id(matches[0])) == 1:
            pairs.append((close, matches[0]))
    return pairs


def _roll_open_uids(fills):
    """Opening fills already owned by an unambiguous same-day roll."""
    grouped = {}
    for fill in fills or []:
        grouped.setdefault((fill.get("date"), fill.get("state_key")), []).append(fill)
    out = set()
    for day_fills in grouped.values():
        pairs = (
            _match_roll_pairs(
                [f for f in day_fills if f["action"] == "option_buy_to_close"],
                [f for f in day_fills if f["action"] == "option_sell_to_open"],
            )
            + _match_roll_pairs(
                [f for f in day_fills if f["action"] == "option_sell_to_close"],
                [f for f in day_fills if f["action"] == "option_buy_to_open"],
            )
        )
        out.update(opened.get("uid") for _close, opened in pairs)
    return out


def _day_headline(day_fills, state_by_account, multi_account, stats,
                  exit_notes=None, label_map=None, structure_plan=None):
    """Compose the plain-English sentences for one day's fills.

    Mutates per-account state as it consumes fills and accumulates the
    behavioral fingerprint into ``stats`` (the same detection that writes
    a sentence records the maneuver — the mirror never disagrees with the
    story). Returns (sentences, dominant_kind, chart_tips). Chart tips are
    the compact card on the cumulative P&L dot; sentences stay the review.

    ``exit_notes`` — optional {(tenant/account key, trade_symbol): verdict
    sentence} from the execution-review layer (app/execution_quality.py).
    When a contract's completing close (buyback, sale, or the closed leg of
    a roll) narrates, its after-the-fact verdict ("this contract went on to
    expire worthless…") renders on the next line, so the story and the grade
    read as one voice.
    """
    sentences = []
    kinds = []
    tips = []
    exit_notes = exit_notes or {}

    def _stamp(tip):
        # Account display is decided after the whole day is known
        # (_finalize_day_tips). Stamp the nickname now; drop it unless
        # this day's tips span two accounts.
        if not tip:
            return None
        out = dict(tip)
        if account:
            out["_acct"] = account
            out["_acct_key"] = state_key
        return out
    label_map = label_map or {}

    def _note_for(fill):
        trade_symbol = (fill.get("trade_symbol") or "").strip()
        # Physical accounts can hold the same OCC contract.  Match the
        # execution verdict on the same tenant-grained state key used by the
        # story engine so one account's result cannot decorate another's fill.
        tenant_note = exit_notes.get((fill.get("state_key") or "", trade_symbol))
        if tenant_note is not None:
            return tenant_note
        # Compatibility for synthetic/legacy callers that still supply the
        # pre-tenant {trade_symbol: note} shape.
        return exit_notes.get(trade_symbol)

    # Group per physical tenant so share counts / coverage are computed
    # against the right account. Display labels are not unique: one user can
    # legitimately have several tenants all named "Schwab Account".
    by_account = {}
    for f in day_fills:
        by_account.setdefault(f["state_key"], []).append(f)

    def _tag(sentence, account):
        """Append the account name inside the final period for multi-account
        positions, so readers know whose ledger the maneuver hit."""
        if not (multi_account and account):
            return sentence
        if sentence.endswith("."):
            return f"{sentence[:-1]} — {account}."
        return f"{sentence} — {account}"

    for state_key, fills in by_account.items():
        raw_account = fills[0]["account"]
        account = label_map.get(state_key) or raw_account
        st = state_by_account.setdefault(state_key, _AccountState())
        sentences_before = len(sentences)

        opt_fills = [f for f in fills if f["is_option"] or f["occ"]]
        eq_fills = [f for f in fills
                    if not (f["is_option"] or f["occ"])
                    and f["action"] != "dividend_reinvest"]

        # DRIPs: brokers ship several fractional fills (often 0-quantity
        # stubs) per reinvestment — aggregate to one sentence per day.
        drip_q = sum(abs(f["quantity"]) for f in fills
                     if f["action"] == "dividend_reinvest")
        if drip_q > 0:
            st.shares += drip_q
            stats["drip_shares"] += drip_q
            if drip_q >= 0.005:
                qtxt = f"{drip_q:,.2f}".rstrip("0").rstrip(".")
                sentences.append(_tag(
                    f"Dividend reinvested into {qtxt} more share"
                    f"{'s' if drip_q >= 1.995 else ''}.", account))
                kinds.append("income")
                tips.append(_stamp({
                    "label": f"Reinvested {_qty_times(drip_q)} sh",
                    "amount": None,
                    "kind": "income",
                }))

        # Assignments/short exercises arrive as an option row PLUS a
        # mechanical equity fill AT THE STRIKE. The lifecycle sentence
        # covers both — swallow the share fill (still updating share
        # state) so the story doesn't read "Bought 100 shares. Assigned
        # on the $10 put." twice. Matching is strike-price-based because
        # splits can change the contract deliverable, so quantity math
        # (100 × contracts) isn't reliable across a split boundary.
        lifecycle_strikes = [
            f["occ"]["strike"] for f in opt_fills
            if f["occ"] and f["action"] in ("option_assigned", "option_exercised")
        ]

        def _at_strike(price, strikes):
            if price is None:
                return False
            return any(abs(price - s) <= max(0.005 * s, 0.01) for s in strikes)

        # Same-day equity fill directions at a lifecycle strike, used to
        # infer short-vs-long voice for contracts whose open predates our
        # tracking (or whose OCC symbol was renamed by a split).
        day_ctx = {
            "buy_prices": [f["price"] for f in eq_fills
                           if f["action"] == "equity_buy" and f["price"]],
            "sell_prices": [f["price"] for f in eq_fills
                            if f["action"] in ("equity_sell", "equity_sell_short")
                            and f["price"]],
        }

        # ── Rolls: a close + an open of the same option type, same day,
        # same direction (short stays short / long stays long). The
        # single most common maneuver we can name.
        closes_short = [f for f in opt_fills if f["action"] == "option_buy_to_close"]
        opens_short = [f for f in opt_fills if f["action"] == "option_sell_to_open"]
        closes_long = [f for f in opt_fills if f["action"] == "option_sell_to_close"]
        opens_long = [f for f in opt_fills if f["action"] == "option_buy_to_open"]

        consumed = set()

        def _detect_rolls(closes, opens, short_side):
            # The fill tape has dates but no reliable intraday order or
            # brokerage order id. With two compatible closes and two opens,
            # first-match pairing invents which strike rolled where and can
            # fabricate each roll's debit/credit. Collapse only reciprocal,
            # one-to-one matches; ambiguous fills stay explicit.
            for c, o in _match_roll_pairs(closes, opens, consumed):
                consumed.add(id(c))
                consumed.add(id(o))
                sentence, roll_tip = _phrase_roll(c, o, short_side)
                sentences.append(_tag(sentence, account))
                if roll_tip:
                    tips.append(_stamp(roll_tip))
                note = _note_for(c)
                if note:
                    sentences.append(_tag(note, account))
                kinds.append("sell" if short_side else "buy")
                stats["rolls"] += 1
                stats["roll_credit"] += c["amount"] + o["amount"]
                # The roll's open leg is still premium collected — keep
                # the gross-credit stat consistent with fills-level
                # rollups (the /story eras sum STO credits directly).
                if short_side:
                    stats["premium_collected"] += max(o["amount"], 0.0)
                    occ_o = o.get("occ") or {}
                    n_open = abs(o["quantity"])
                    if occ_o.get("option_type") == "put":
                        stats["puts_sold"] += 1
                    elif occ_o.get("option_type") == "call":
                        if st.shares + 0.0001 >= 100 * n_open:
                            stats["covered_calls"] += 1
                            stats["cc_rent"] += max(o["amount"], 0.0)
                        else:
                            stats["short_calls"] += 1
                else:
                    closed = st.opt(c["trade_symbol"])
                    if closed.get("opened_long") and not closed.get("hedge"):
                        close_net = closed["net"] - abs(c["quantity"])
                        if abs(close_net) < 0.0001:
                            _record_long_outcome(
                                stats, closed["cash"] + c["amount"],
                            )
                # State: apply both fills.
                for f in (c, o):
                    rec = st.opt(f["trade_symbol"])
                    sign = 1 if f["action"] in ("option_buy_to_open", "option_buy_to_close") else -1
                    rec["net"] += sign * abs(f["quantity"])
                    rec["cash"] += f["amount"]
                    if f["action"] == "option_buy_to_open":
                        rec["opened_long"] = True
                if short_side and st.wheel_active:
                    net_credit = c["amount"] + o["amount"]
                    st.wheel_premium += max(net_credit, 0.0)

        _detect_rolls(closes_short, opens_short, short_side=True)
        _detect_rolls(closes_long, opens_long, short_side=False)

        # Defined-risk opens (same day or legged in within 7 days). Named
        # on the LAST open date; earlier days apply state without a
        # directional one-liner so a condor short put is never a wheel.
        planned_uids = _all_planned_uids(structure_plan)
        # A replacement option can also look like one leg of a new spread
        # (roll the short, then buy a wing). The roll above already applied
        # that fill to state and premium. Do not apply it again as a
        # structure or print a second cash total that overlaps the roll.
        # Leave the other wing unconsumed so it is narrated once below.
        consumed_uids = {
            f.get("uid") for f in opt_fills if id(f) in consumed
        }
        blocked_structure_uids = set()
        directional_long_uids = set()
        for hits in (structure_plan or {}).values():
            for _sentence, uids, _kind, _tip, long_only in hits:
                if long_only:
                    directional_long_uids.update(uids)
        if consumed_uids:
            for hits in (structure_plan or {}).values():
                for _sentence, uids, _kind, _tip, _long_only in hits:
                    if consumed_uids.intersection(uids):
                        blocked_structure_uids.update(uids)
        active_planned_uids = planned_uids - blocked_structure_uids
        day_date = fills[0]["date"] if fills else None
        completions = (structure_plan or {}).get((day_date, state_key), [])
        for f in opt_fills:
            if f.get("uid") in active_planned_uids:
                consumed.add(id(f))
                _apply_option_open_state(
                    f,
                    st,
                    stats,
                    directional_long=f.get("uid") in directional_long_uids,
                )
        for sentence, uids, kind, tip, _long_only in completions:
            if blocked_structure_uids.intersection(uids):
                continue
            sentences.append(_tag(sentence, account))
            if tip:
                tips.append(_stamp(tip))
            kinds.append(kind)

        remaining_opens = [
            f for f in opt_fills
            if id(f) not in consumed
            and f["action"] in ("option_sell_to_open", "option_buy_to_open")
        ]
        day_ctx["option_open_count"] = len(remaining_opens)
        day_ctx["has_long_open"] = any(
            f["action"] == "option_buy_to_open" for f in remaining_opens)
        day_ctx["has_short_call"] = any(
            f["action"] == "option_sell_to_open"
            and f.get("occ") and f["occ"]["option_type"] == "call"
            for f in remaining_opens)

        # ── Equity fills (before remaining option opens, so same-day
        # "buy shares then sell a call" reads as covered).
        for f in eq_fills:
            q = abs(f["quantity"])
            # Mechanical fill of an assignment/exercise (either direction):
            # the lifecycle sentence tells this part of the story.
            if _at_strike(f["price"], lifecycle_strikes) and f["action"] in (
                    "equity_buy", "equity_sell"):
                st.shares += q if f["action"] == "equity_buy" else -q
                kinds.append("lifecycle")
                continue
            s = _phrase_equity(f, st, stats)
            if s:
                sentences.append(_tag(s, account))
                tips.append(_stamp(_equity_tip(f)))
                kinds.append(_RAW_VERBS[f["action"]][1])

        def _narrate_option(f):
            """Review sentence + state. Returns (narrated, exercise side).

            ``exercise side`` is True/False for an exercise and None
            otherwise. State updates live inside ``_phrase_option``, so
            this must run once per fill.
            """
            short_exercise = _exercise_is_short(f, st, day_ctx)
            s = _phrase_option(f, st, day_ctx, stats)
            if not s:
                return False, short_exercise
            sentences.append(_tag(s, account))
            kinds.append(_RAW_VERBS[f["action"]][1])
            # Verdict from the execution-review layer, on the
            # COMPLETING close only (net position back to zero) so a
            # contract closed in pieces gets one verdict, not one per
            # partial fill.
            if f["action"] in ("option_buy_to_close",
                               "option_sell_to_close"):
                rec = st.opt(f["trade_symbol"])
                if abs(rec["net"]) < 0.0001:
                    note = _note_for(f)
                    if note:
                        sentences.append(_tag(note, account))
            return True, short_exercise

        # Same-day spread / condor closes become one net tip before the
        # per-leg lines. The review still narrates each leg. Rolls already
        # consumed their close, and a settlement is not a close.
        for kind_name, group in _net_close_groups(opt_fills, consumed):
            ordered = sorted(group, key=lambda f: f["uid"])
            for f in ordered:
                consumed.add(id(f))
                _narrate_option(f)
            close_tip = _net_close_tip(kind_name, ordered)
            if close_tip:
                tips.append(_stamp(close_tip))

        # ── Remaining option fills.
        for f in opt_fills:
            if id(f) in consumed:
                continue
            narrated, short_exercise = _narrate_option(f)
            if narrated:
                tips.append(_stamp(_option_tip(f, short_exercise=short_exercise)))

        if len(sentences) == sentences_before and fills:
            # Nothing narratable (shouldn't happen) — keep the day silent
            # rather than inventing copy; raw fills still render below.
            pass

    dominant = "buy"
    for k in ("sell", "buy", "lifecycle", "income"):
        if k in kinds:
            dominant = k
            break
    return sentences, dominant, _finalize_day_tips(tips)


def _one_of_type(fills, otype):
    hits = [f for f in fills if f["occ"]["option_type"] == otype]
    return hits[0] if len(hits) == 1 else None


def _same_open_size(fills):
    """True when every leg is the same contract count.

    A 2-lot short and a 1-lot long are two trades. Naming them one
    spread or condor adds their cash into a single net.
    """
    sizes = [abs(f["quantity"]) for f in fills]
    if len(sizes) < 2:
        return True
    return max(sizes) - min(sizes) <= 1e-6


def _matching_qty_phrase(fills):
    """'10 contracts' when every leg is the same size; else empty."""
    qs = [abs(f["quantity"]) for f in fills]
    if not qs:
        return ""
    rounded = []
    for q in qs:
        r = round(q)
        rounded.append(int(r) if abs(q - r) < 1e-6 else q)
    if len(set(rounded)) != 1:
        return ""
    return _contracts(rounded[0])


def _structure_cash(net):
    if net > 0.005:
        return f"collecting a net {_money(net)} credit"
    if net < -0.005:
        return f"putting {_money(net)} at risk"
    return "even on cash"


def _apply_option_open_state(f, st, stats, *, directional_long=False):
    """Apply an STO/BTO fill to running state without composing copy.

    Used by same-day structure detection so a named condor still updates
    net/cash/premium the way the per-leg phrases would — minus the wheel
    flag a lone short put would have set.
    """
    n = abs(f["quantity"])
    rec = st.opt(f["trade_symbol"])
    amt = f["amount"]
    occ = f.get("occ")
    if f["action"] == "option_sell_to_open":
        rec["net"] -= n
        rec["cash"] += amt
        stats["premium_collected"] += max(amt, 0.0)
        if occ and occ["option_type"] == "put":
            stats["puts_sold"] += 1
        elif occ and occ["option_type"] == "call":
            stats["short_calls"] += 1
    elif f["action"] == "option_buy_to_open":
        rec["net"] += n
        rec["cash"] += amt
        rec["opened_long"] = True
        if directional_long:
            # A pure long straddle/strangle has no short leg: both buys
            # are directional risk, not protective wings.
            stats["long_opens"] += 1
            stats["long_risk"] += abs(min(amt, 0.0))
        else:
            # Defined-risk spread / condor wing.
            rec["hedge"] = True


def _opened_lead(name, fills, exp):
    qty = _matching_qty_phrase(fills)
    qty_bit = f", {qty}" if qty else ""
    uniq = sorted({f["date"] for f in fills if f.get("date")})
    span_bit = ""
    if len(uniq) >= 2:
        span_bit = f" over {len(uniq)} sessions"
    return f"Opened {name}{span_bit}{qty_bit} expiring {exp}"


def _try_iron(group):
    """Four legs, same expiry: long/short put + long/short call, wings outside."""
    shorts = [f for f in group if f["action"] == "option_sell_to_open"]
    longs = [f for f in group if f["action"] == "option_buy_to_open"]
    if len(group) != 4 or len(shorts) != 2 or len(longs) != 2:
        return None
    sp, sc = _one_of_type(shorts, "put"), _one_of_type(shorts, "call")
    lp, lc = _one_of_type(longs, "put"), _one_of_type(longs, "call")
    if not all((sp, sc, lp, lc)):
        return None
    if not (lp["occ"]["strike"] < sp["occ"]["strike"]
            and lc["occ"]["strike"] > sc["occ"]["strike"]):
        return None
    if not _same_open_size((sp, sc, lp, lc)):
        return None
    fly = abs(sp["occ"]["strike"] - sc["occ"]["strike"]) < 0.01
    name = "an iron butterfly" if fly else "an iron condor"
    legs = [sp, sc, lp, lc]
    net = sum(f["amount"] for f in legs)
    anchor = max(f["date"] for f in legs)
    exp = _fmt_expiry(sp["occ"]["expiry"], anchor)
    if fly:
        detail = (
            f"short the {_fmt_strike(sp['occ']['strike'])} straddle, "
            f"long the {_fmt_strike(lp['occ']['strike'])} / "
            f"{_fmt_strike(lc['occ']['strike'])} wings"
        )
    else:
        detail = (
            f"short the {_fmt_strike(sp['occ']['strike'])} put / "
            f"{_fmt_strike(sc['occ']['strike'])} call, "
            f"long the {_fmt_strike(lp['occ']['strike'])} / "
            f"{_fmt_strike(lc['occ']['strike'])} wings"
        )
    sentence = (
        f"{_opened_lead(name, legs, exp)}: {detail}, {_structure_cash(net)}."
    )
    kind = "sell" if net >= 0 else "buy"
    return sentence, legs, kind, _opened_tip(name, exp, net)


def _try_vertical(group):
    shorts = [f for f in group if f["action"] == "option_sell_to_open"]
    longs = [f for f in group if f["action"] == "option_buy_to_open"]
    if len(group) != 2 or len(shorts) != 1 or len(longs) != 1:
        return None
    s, lo = shorts[0], longs[0]
    if s["occ"]["option_type"] != lo["occ"]["option_type"]:
        return None
    if not _same_open_size((s, lo)):
        return None
    otype = s["occ"]["option_type"]
    legs = [s, lo]
    net = s["amount"] + lo["amount"]
    exp = _fmt_expiry(s["occ"]["expiry"], s["date"])
    detail = (
        f"short {_fmt_strike(s['occ']['strike'])} / "
        f"long {_fmt_strike(lo['occ']['strike'])}"
    )
    sentence = (
        f"{_opened_lead(f'a {otype} spread', legs, exp)}: {detail}, "
        f"{_structure_cash(net)}."
    )
    kind = "sell" if net >= 0 else "buy"
    return sentence, legs, kind, _opened_spread_tip(legs, exp, net)


def _try_strangle(group):
    shorts = [f for f in group if f["action"] == "option_sell_to_open"]
    longs = [f for f in group if f["action"] == "option_buy_to_open"]
    if len(group) != 2:
        return None
    if len(shorts) == 2 and not longs:
        sp, sc = _one_of_type(shorts, "put"), _one_of_type(shorts, "call")
        if not (sp and sc):
            return None
        if not _same_open_size((sp, sc)):
            return None
        same = abs(sp["occ"]["strike"] - sc["occ"]["strike"]) < 0.01
        name = "a short straddle" if same else "a short strangle"
        legs = [sp, sc]
        net = sp["amount"] + sc["amount"]
        exp = _fmt_expiry(sp["occ"]["expiry"], sp["date"])
        if same:
            detail = (
                f"the {_fmt_strike(sp['occ']['strike'])} put and call"
            )
        else:
            detail = (
                f"{_fmt_strike(sp['occ']['strike'])} put / "
                f"{_fmt_strike(sc['occ']['strike'])} call"
            )
        sentence = (
            f"{_opened_lead(name, legs, exp)}: {detail}, {_structure_cash(net)}."
        )
        return sentence, legs, "sell", _opened_tip(name, exp, net)
    if len(longs) == 2 and not shorts:
        lp, lc = _one_of_type(longs, "put"), _one_of_type(longs, "call")
        if not (lp and lc):
            return None
        if not _same_open_size((lp, lc)):
            return None
        same = abs(lp["occ"]["strike"] - lc["occ"]["strike"]) < 0.01
        name = "a long straddle" if same else "a long strangle"
        legs = [lp, lc]
        net = lp["amount"] + lc["amount"]
        exp = _fmt_expiry(lp["occ"]["expiry"], lp["date"])
        if same:
            detail = (
                f"the {_fmt_strike(lp['occ']['strike'])} put and call"
            )
        else:
            detail = (
                f"{_fmt_strike(lp['occ']['strike'])} put / "
                f"{_fmt_strike(lc['occ']['strike'])} call"
            )
        sentence = (
            f"{_opened_lead(name, legs, exp)}: {detail}, {_structure_cash(net)}."
        )
        return sentence, legs, "buy", _opened_tip(name, exp, net)
    return None


def _all_planned_uids(structure_plan):
    out = set()
    for hits in (structure_plan or {}).values():
        for _sentence, uids, _kind, _tip, _long_only in hits:
            out.update(uids)
    return out


def _structure_legs_overlap(struct_fills, contract_fills, net_cache):
    """True when every earlier wing is still open as the last wing arrives.

    The seven-day structure window describes legging into one position, not
    merely trading opposite directions before the same expiry. A contract
    closed on an earlier day cannot be paired with a later open. Same-day
    opens remain eligible because the fill tape has date, not intraday,
    ordering and the legs may genuinely have overlapped before a later close.
    """
    completion = max(f["date"] for f in struct_fills)
    for leg in struct_fills:
        if leg["date"] >= completion:
            continue
        key = (leg["state_key"], leg["trade_symbol"], completion)
        if key not in net_cache:
            net = 0.0
            for event in contract_fills.get(key[:2], []):
                if event["date"] >= completion:
                    break
                action = event["action"]
                qty = abs(event["quantity"])
                if action in ("option_expired", "option_assigned",
                              "option_exercised"):
                    net = 0.0
                elif action in ("option_buy_to_open", "option_buy_to_close"):
                    net += qty
                elif action in ("option_sell_to_open", "option_sell_to_close"):
                    net -= qty
            net_cache[key] = net
        net = net_cache[key]
        qty = abs(leg["quantity"])
        if leg["action"] == "option_sell_to_open":
            if net > -qty + 1e-6:
                return False
        elif net < qty - 1e-6:
            return False
    return True


def _plan_open_structures(all_fills):
    """Name iron condor / vertical / strangle groups whose opens span ≤7 days.

    Returns ``{(last_open_date, state_key):
    [(sentence, uids, kind, tip, long_only), ...]}``
    so the review names the structure when the last wing lands. Earlier
    wings must still be open that day, and every leg must be the same size.
    """
    roll_opens = _roll_open_uids(all_fills)
    by = {}
    contract_fills = {}
    for f in all_fills or []:
        if f.get("trade_symbol"):
            contract_fills.setdefault(
                (f["state_key"], f["trade_symbol"]), []).append(f)
        if f["action"] not in ("option_sell_to_open", "option_buy_to_open"):
            continue
        # The replacement leg belongs to the roll. Pairing it again with
        # a wing doubles its premium/state and overlaps the roll's cash tip.
        if f.get("uid") in roll_opens:
            continue
        if not f.get("occ"):
            continue
        key = (f["state_key"], f["occ"]["expiry"])
        by.setdefault(key, []).append(f)
    for events in contract_fills.values():
        events.sort(key=lambda event: (event["date"], event.get("uid") or 0))
    plan = {}
    net_cache = {}
    for _key, group in by.items():
        span_days = [_as_day(f["date"]) for f in group]
        span_days = [day for day in span_days if day is not None]
        span = (max(span_days) - min(span_days)).days if span_days else 0
        if span > _STRUCTURE_MAX_SPAN_DAYS:
            continue
        hit = _try_iron(group) or _try_vertical(group) or _try_strangle(group)
        # A third leg used to hide a real vertical (the whole group failed
        # the len==2 test). Peel an unambiguous same-size pair per type
        # when the group is not itself one named structure. Two spreads of
        # the same type stay ungrouped — pairing them would invent a net.
        found = [hit] if hit else _peel_verticals(group)
        for sentence, struct_fills, kind, tip in found:
            if not _structure_legs_overlap(
                    struct_fills, contract_fills, net_cache):
                continue
            last = max(f["date"] for f in struct_fills)
            sk = struct_fills[0]["state_key"]
            uids = [f["uid"] for f in struct_fills]
            long_only = all(
                f["action"] == "option_buy_to_open" for f in struct_fills
            )
            plan.setdefault((last, sk), []).append(
                (sentence, uids, kind, tip, long_only)
            )
    return plan


def _peel_verticals(group):
    """Unambiguous short+long pairs inside a group that is not one structure.

    Exactly one short and one long of a type, same size, different strikes.
    Two shorts of the same type are left for per-leg tips so the cash is
    not assigned to the wrong wing.
    """
    hits = []
    used = set()
    for otype in ("put", "call"):
        shorts = [
            f for f in group
            if id(f) not in used
            and f["action"] == "option_sell_to_open"
            and f["occ"]["option_type"] == otype
        ]
        longs = [
            f for f in group
            if id(f) not in used
            and f["action"] == "option_buy_to_open"
            and f["occ"]["option_type"] == otype
        ]
        if len(shorts) != 1 or len(longs) != 1:
            continue
        short, long = shorts[0], longs[0]
        if abs(abs(short["quantity"]) - abs(long["quantity"])) > 1e-6:
            continue
        if abs(short["occ"]["strike"] - long["occ"]["strike"]) < 0.01:
            continue
        hit = _try_vertical([short, long])
        if not hit:
            continue
        hits.append(hit)
        used.add(id(short))
        used.add(id(long))
    return hits


def _net_close_groups(opt_fills, consumed):
    """Same-day closes that are one condor or one vertical.

    Returns ``[(name, fills)]``. ``name`` is ``iron condor``,
    ``iron butterfly``, or ``vertical``. A 20-lot does not pair with a
    10-lot. Settlements and fills already used by a roll are skipped.
    """
    closers = []
    for f in opt_fills or []:
        if id(f) in consumed:
            continue
        if f["action"] not in ("option_buy_to_close", "option_sell_to_close"):
            continue
        if not f.get("occ") or _fill_is_settlement(f):
            continue
        closers.append(f)
    by_exp = {}
    for f in closers:
        by_exp.setdefault(f["occ"]["expiry"], []).append(f)
    groups = []
    claimed = set()
    for legs in by_exp.values():
        name = _iron_close_name(legs)
        if name:
            groups.append((name, legs))
            claimed.update(id(f) for f in legs)
            continue
        for otype in ("put", "call"):
            shorts = [
                f for f in legs
                if id(f) not in claimed
                and f["action"] == "option_buy_to_close"
                and f["occ"]["option_type"] == otype
            ]
            longs = [
                f for f in legs
                if id(f) not in claimed
                and f["action"] == "option_sell_to_close"
                and f["occ"]["option_type"] == otype
            ]
            if len(shorts) != 1 or len(longs) != 1:
                continue
            short, long = shorts[0], longs[0]
            if abs(abs(short["quantity"]) - abs(long["quantity"])) > 1e-6:
                continue
            if abs(short["occ"]["strike"] - long["occ"]["strike"]) < 0.01:
                continue
            groups.append(("vertical", [short, long]))
            claimed.add(id(short))
            claimed.add(id(long))
    return groups


def _iron_close_name(legs):
    """'iron condor' / 'iron butterfly' when four closes are that structure."""
    shorts = [f for f in legs if f["action"] == "option_buy_to_close"]
    longs = [f for f in legs if f["action"] == "option_sell_to_close"]
    if len(legs) != 4 or len(shorts) != 2 or len(longs) != 2:
        return None
    sp = _one_of_type(shorts, "put")
    sc = _one_of_type(shorts, "call")
    lp = _one_of_type(longs, "put")
    lc = _one_of_type(longs, "call")
    if not all((sp, sc, lp, lc)):
        return None
    if not (lp["occ"]["strike"] < sp["occ"]["strike"]
            and lc["occ"]["strike"] > sc["occ"]["strike"]):
        return None
    sizes = [abs(f["quantity"]) for f in legs]
    if max(sizes) - min(sizes) > 1e-6:
        return None
    if abs(sp["occ"]["strike"] - sc["occ"]["strike"]) < 0.01:
        return "iron butterfly"
    return "iron condor"


def _net_close_tip(kind, fills):
    """One chart line for a same-day structure close. Net cash, named strikes."""
    net = sum(f.get("amount") or 0.0 for f in fills)
    anchor = fills[0]["date"]
    exp = _fmt_expiry(fills[0]["occ"]["expiry"], anchor)
    if kind == "vertical":
        n = abs(fills[0]["quantity"])
        label = f"Closed {_qty_times(n)} × {_spread_pair(fills)} · {exp}"
    else:
        label = f"Closed {kind} · {exp}"
    return {
        "label": label,
        "amount": net,
        "kind": "sell" if net >= 0 else "buy",
    }


def _exercise_is_short(f, st, day_ctx):
    """Whether an exercise is the short side, read BEFORE state is mutated.

    None when the fill is not an exercise. Mirrors the inference inside
    ``_phrase_option`` so the chart label can say Assigned vs Exercised
    without changing that sentence.
    """
    if f.get("action") != "option_exercised":
        return None
    occ = f.get("occ")
    rec = st.opt(f["trade_symbol"])
    was_short = rec["net"] < -0.0001
    was_long = rec["net"] > 0.0001
    if was_short or was_long or not occ:
        return was_short
    prices = (day_ctx or {}).get("sell_prices" if occ["option_type"] == "call" else "buy_prices") or []
    strike = occ["strike"]
    return any(abs(p - strike) <= max(0.005 * strike, 0.01) for p in prices)


def _option_tip(f, short_exercise=None):
    """Short chart label for one option fill. Cash is the fill, not P&L.

    Opens keep the expiry ('Sold 2 × $320C · Jun 26'). Closes do not
    ('Bought back 20 × $6,700C'). Expiry and assignment did not move cash
    that day, so they carry no amount — the kept premium stays in the
    review sentence, not on the card. The contract is strike plus C or P.
    A symbol that does not parse keeps its own text instead of the word
    "options", which made every leg look the same.
    """
    action = f.get("action")
    n = abs(f.get("quantity") or 0)
    amt = f.get("amount")
    kind = _RAW_VERBS.get(action, ("Fill", "buy"))[1]
    times = _qty_times(n)
    occ = f.get("occ")
    if not occ:
        verb = {
            "option_sell_to_open": "Sold",
            "option_buy_to_open": "Bought",
            "option_buy_to_close": "Bought back",
            "option_sell_to_close": "Sold",
            "option_expired": "Expired",
            "option_assigned": "Assigned",
            "option_exercised": "Exercised",
        }.get(action, _RAW_VERBS.get(action, ("Fill",))[0])
        cash = None if action in (
            "option_expired", "option_assigned", "option_exercised") else amt
        symbol = (f.get("trade_symbol") or "").strip()
        if action in ("option_expired", "option_assigned", "option_exercised"):
            label = f"{verb} · {symbol}" if symbol else verb
        elif symbol:
            label = f"{verb} {times} × {symbol}"
        else:
            label = f"{verb} {times}".strip()
        return {"label": label, "amount": cash, "kind": kind}

    contract = _tip_contract(occ)
    exp = _fmt_expiry(occ["expiry"], f["date"])
    if action == "option_sell_to_open":
        return {"label": f"Sold {times} × {contract} · {exp}", "amount": amt, "kind": "sell"}
    if action == "option_buy_to_open":
        return {"label": f"Bought {times} × {contract} · {exp}", "amount": amt, "kind": "buy"}
    if action == "option_buy_to_close":
        return {"label": f"Bought back {times} × {contract}", "amount": amt, "kind": "buy"}
    if action == "option_sell_to_close":
        return {"label": f"Sold {times} × {contract}", "amount": amt, "kind": "sell"}
    if action == "option_expired":
        return {"label": f"Expired {times} × {contract}", "amount": None, "kind": "lifecycle"}
    if action == "option_assigned":
        return {"label": f"Assigned {times} × {contract}", "amount": None, "kind": "lifecycle"}
    if action == "option_exercised":
        verb = "Assigned" if short_exercise else "Exercised"
        return {"label": f"{verb} {times} × {contract}", "amount": None, "kind": "lifecycle"}
    return {"label": f"{_RAW_VERBS.get(action, ('Fill',))[0]} {times} × {contract}",
            "amount": amt, "kind": kind}


def _equity_tip(f):
    """'Bought 100 sh' / 'Sold 50 sh' / 'Sold short 100 sh'. Amount is cash."""
    action = f.get("action")
    q = _qty_times(f.get("quantity"))
    if action == "equity_sell_short":
        label = f"Sold short {q} sh"
    elif action == "equity_sell":
        label = f"Sold {q} sh"
    else:
        label = f"Bought {q} sh"
    return {"label": label, "amount": f.get("amount"), "kind": _RAW_VERBS.get(action, ("", "buy"))[1]}


def _roll_tip(close_fill, open_fill, short_side):
    """One line for a roll. The amount is the net cash, not 'premium'."""
    c_occ, o_occ = close_fill["occ"], open_fill["occ"]
    n = abs(open_fill["quantity"]) or abs(close_fill["quantity"])
    anchor = close_fill["date"]
    times = _qty_times(n)
    cs, os_ = _tip_contract(c_occ), _tip_contract(o_occ)
    ce = _fmt_expiry(c_occ["expiry"], anchor)
    oe = _fmt_expiry(o_occ["expiry"], anchor)
    same_strike = abs(c_occ["strike"] - o_occ["strike"]) < 0.01
    same_exp = c_occ["expiry"] == o_occ["expiry"]
    if same_strike and not same_exp:
        label = f"Rolled {times} × {cs} · {ce} → {oe}"
    elif same_exp:
        label = f"Rolled {times} × {cs} → {os_}"
    else:
        label = f"Rolled {times} × {cs} {ce} → {os_} {oe}"
    return {
        "label": label,
        "amount": close_fill["amount"] + open_fill["amount"],
        "kind": "sell" if short_side else "buy",
    }


def _opened_spread_tip(fills, exp, net):
    """'Opened 1 × $215/$220C · Sep 18'. Strikes, not the word options."""
    n = abs(fills[0]["quantity"])
    same = all(abs(abs(f["quantity"]) - n) < 1e-6 for f in fills)
    pair = _spread_pair(fills)
    head = f"Opened {_qty_times(n)} × {pair}" if same and n else f"Opened {pair}"
    label = f"{head} · {exp}" if exp else head
    return {
        "label": label,
        "amount": net,
        "kind": "sell" if net >= 0 else "buy",
    }


def _opened_tip(name, exp, net):
    """'Opened iron condor · Jul 17'. Net cash only — no 'collecting'."""
    if name.startswith("an "):
        short = name[3:]
    elif name.startswith("a "):
        short = name[2:]
    else:
        short = name
    return {
        "label": f"Opened {short} · {exp}",
        "amount": net,
        "kind": "sell" if net >= 0 else "buy",
    }


def _split_tip(ratio):
    if ratio >= 1:
        label = f"{ratio:g}-for-1 split"
    else:
        label = f"1-for-{1 / ratio:g} reverse split"
    return {"label": label, "amount": None, "kind": "lifecycle"}


def _phrase_roll(close_fill, open_fill, short_side):
    c_occ, o_occ = close_fill["occ"], open_fill["occ"]
    n = abs(open_fill["quantity"]) or abs(close_fill["quantity"])
    otype = c_occ["option_type"]

    dir_bits = []
    if o_occ["strike"] > c_occ["strike"]:
        dir_bits.append("up")
    elif o_occ["strike"] < c_occ["strike"]:
        dir_bits.append("down")
    if o_occ["expiry"] > c_occ["expiry"]:
        dir_bits.append("out")
    elif o_occ["expiry"] < c_occ["expiry"]:
        dir_bits.append("in")
    direction = " and ".join(dir_bits) if dir_bits else "over"

    net = close_fill["amount"] + open_fill["amount"]
    if net > 0.005:
        cash = f"collecting a net {_money(net)} credit"
    elif net < -0.005:
        cash = f"paying {_money(net)} to reposition"
    else:
        cash = "for even money"

    anchor = close_fill["date"]
    side = "short " if short_side else ""
    sentence = (
        f"Rolled the {side}{_fmt_strike(c_occ['strike'])} {otype}"
        f"{'s' if n > 1 else ''} {direction}: "
        f"{_fmt_strike(c_occ['strike'])} {_fmt_expiry(c_occ['expiry'], anchor)} "
        f"→ {_fmt_strike(o_occ['strike'])} {_fmt_expiry(o_occ['expiry'], anchor)}, {cash}."
    )
    return sentence, _roll_tip(close_fill, open_fill, short_side)


def _phrase_equity(f, st, stats=None):
    stats = stats if stats is not None else _new_stats()
    q = abs(f["quantity"])
    p = f["price"]
    at = f" at ${p:,.2f}" if p else ""
    action = f["action"]

    if action == "equity_sell_short":
        st.shares -= q
        return f"Sold short {_shares(q)}{at}."

    if action == "equity_buy":
        before = st.shares
        st.shares += q
        if before <= 0.0001:
            stats["stock_opens"] += 1
            return f"Started the stock position: {_shares(q)}{at} ({_money(f['amount'])})."
        stats["adds"] += 1
        return f"Added {_shares(q)}{at} — now holding {st.shares:,.0f}."

    if action == "equity_sell":
        before = st.shares
        st.shares -= q
        if st.shares < -0.0001 and before > 0:
            # Oversell (usually a call assignment selling more than held).
            return (f"Sold {_shares(q)}{at} — more than you held; "
                    f"now short {abs(st.shares):,.0f}.")
        if st.shares <= 0.0001 and before > 0:
            if st.wheel_active:
                st.wheel_active = False
            return f"Sold the last {_shares(q)}{at} — stock position closed."
        if before > 0:
            stats["trims"] += 1
            return f"Trimmed {_shares(q)}{at} — {st.shares:,.0f} remaining."
        return f"Sold {_shares(q)}{at}."

    return None


def _phrase_option(f, st, day_ctx=None, stats=None):
    day_ctx = day_ctx or {"buy_prices": [], "sell_prices": []}
    stats = stats if stats is not None else _new_stats()

    def _near(price_list, strike):
        return any(abs(p - strike) <= max(0.005 * strike, 0.01)
                   for p in price_list)

    occ = f["occ"]
    n = abs(f["quantity"])
    action = f["action"]
    tsym = f["trade_symbol"]
    rec = st.opt(tsym)

    # No parseable OCC: fall back to generic copy.
    if not occ:
        verb = _RAW_VERBS[action][0].lower()
        return f"{verb.capitalize()} {_contracts(n)} of {tsym or 'options'}."

    strike = _fmt_strike(occ["strike"])
    otype = occ["option_type"]
    exp = _fmt_expiry(occ["expiry"], f["date"])
    amt = f["amount"]

    if action == "option_sell_to_open":
        rec["net"] -= n
        rec["cash"] += amt
        stats["premium_collected"] += max(amt, 0.0)
        if otype == "put":
            stats["puts_sold"] += 1
            # Track a possible wheel so assignment can name it — but do
            # not say "Opened a wheel" here. A CSP that expires or is
            # bought back never became one; classification only labels
            # Wheel after the put is assigned. Same-day longs / short
            # calls are a defined-risk structure, not a wheel seed.
            can_seed_wheel = (
                not st.wheel_active
                and st.shares < 100
                and not day_ctx.get("has_long_open")
                and not day_ctx.get("has_short_call")
                and day_ctx.get("option_open_count", 1) <= 1
            )
            if can_seed_wheel:
                st.wheel_active = True
                st.wheel_premium = 0.0
            if st.wheel_active:
                st.wheel_premium += max(amt, 0.0)
            return (
                f"Sold {_contracts(n)} of the {strike} put ({exp}), "
                f"collecting {_money(amt)}."
            )
        # Short call: covered if the account holds enough shares.
        covered = st.shares + 0.0001 >= 100 * n
        if st.wheel_active:
            st.wheel_premium += max(amt, 0.0)
        if covered:
            stats["covered_calls"] += 1
            stats["cc_rent"] += max(amt, 0.0)
            return (
                f"Sold {_contracts(n)} of the {strike} covered call ({exp}) "
                f"against your shares, collecting {_money(amt)}."
            )
        stats["short_calls"] += 1
        return (
            f"Sold {_contracts(n)} of the {strike} call ({exp}), "
            f"collecting {_money(amt)}."
        )

    if action == "option_buy_to_open":
        rec["net"] += n
        rec["cash"] += amt
        stats["long_opens"] += 1
        stats["long_risk"] += abs(min(amt, 0.0))
        rec["opened_long"] = True
        stance = "bullish" if otype == "call" else "downside protection" if st.shares > 0 else "bearish"
        return (
            f"Bought {_contracts(n)} of the {strike} {otype} ({exp}) — "
            f"{_money(amt)} at risk ({stance})."
        )

    if action == "option_buy_to_close":
        prior_cash = rec["cash"]
        rec["net"] += n
        rec["cash"] += amt
        if abs(rec["net"]) < 0.0001 and prior_cash > 0:
            pnl = rec["cash"]
            rec["cash"] = 0.0
            if pnl > 0:
                stats["contract_wins"] += 1
                stats["contract_win_total"] += pnl
                outcome = f"locking in {_money(pnl)} of the premium"
            else:
                stats["contract_losses"] += 1
                stats["contract_loss_total"] += abs(pnl)
                outcome = f"a net {_money(pnl)} loss on the contract"
            return f"Bought back the {strike} {otype} ({exp}) for {_money(amt)} — {outcome}."
        return f"Bought back {_contracts(n)} of the {strike} {otype} ({exp}) for {_money(amt)}."

    if action == "option_sell_to_close":
        prior_cash = rec["cash"]
        rec["net"] -= n
        rec["cash"] += amt
        if abs(rec["net"]) < 0.0001:
            pnl = rec["cash"]
            rec["cash"] = 0.0
            if pnl > 0:
                stats["contract_wins"] += 1
                stats["contract_win_total"] += pnl
                outcome = f"a {_money(pnl)} win on the contract"
            else:
                stats["contract_losses"] += 1
                stats["contract_loss_total"] += abs(pnl)
                outcome = f"taking the {_money(pnl)} loss"
            if rec.get("opened_long") and not rec.get("hedge"):
                _record_long_outcome(stats, pnl)
            return f"Sold the {strike} {otype}s ({exp}) for {_money(amt)} — {outcome}."
        return f"Sold {_contracts(n)} of the {strike} {otype} ({exp}) for {_money(amt)}."

    if action == "option_expired":
        was_short = rec["net"] < -0.0001 or (abs(rec["net"]) < 0.0001 and rec["cash"] > 0)
        premium = rec["cash"]
        rec["net"] = 0.0
        rec["cash"] = 0.0
        if was_short:
            if premium > 0.005:
                stats["expired_kept"] += 1
                stats["expired_premium"] += premium
                stats["contract_wins"] += 1
                stats["contract_win_total"] += premium
                return (
                    f"The {strike} {otype} expired worthless — "
                    f"you kept the full {_money(premium)} premium."
                )
            return f"The {strike} {otype} expired worthless — premium fully earned."
        if premium < -0.005:
            stats["expired_lost"] += 1
            stats["expired_lost_premium"] += abs(premium)
            stats["contract_losses"] += 1
            stats["contract_loss_total"] += abs(premium)
            if rec.get("opened_long") and not rec.get("hedge"):
                _record_long_outcome(stats, premium)
            return (
                f"The {strike} {otype} expired worthless — "
                f"the {_money(premium)} paid for it was lost."
            )
        return f"The {strike} {otype} expired."

    if action == "option_assigned":
        premium = st.wheel_premium
        rec["net"] = 0.0
        rec["cash"] = 0.0
        stats["assignments"] += 1
        if otype == "put":
            wheel_bit = ""
            note = ""
            if st.wheel_active:
                stats["wheels_opened"] += 1
                wheel_bit = ", starting a wheel"
                if premium > 0.005:
                    note = (f" {_money(premium)} of premium already collected "
                            f"lowers your effective cost basis.")
            return (
                f"Assigned on the {strike} put: took delivery of the "
                f"shares at {strike}{wheel_bit}.{note}"
            )
        # Short call assignment = shares called away.
        note = ""
        if st.wheel_active:
            st.wheel_active = False
            stats["wheels_completed"] += 1
            if premium > 0.005:
                note = f" Wheel complete: {_money(premium)} of premium collected over the cycle."
        return f"Shares called away at {strike} on the {otype}.{note}"

    if action == "option_exercised":
        was_short = rec["net"] < -0.0001
        was_long = rec["net"] > 0.0001
        prior_cash = rec["cash"]
        opened_long = rec.get("opened_long")
        rec["net"] = 0.0
        rec["cash"] = 0.0
        if opened_long and not was_short and not rec.get("hedge"):
            _record_long_outcome(stats, prior_cash)
        if not (was_short or was_long):
            # Untracked contract (opened before our window, or the OCC
            # symbol was renamed by a split): infer the side from the
            # direction of the same-day mechanical share fill.
            if otype == "call":
                was_short = _near(day_ctx["sell_prices"], occ["strike"])
            else:
                was_short = _near(day_ctx["buy_prices"], occ["strike"])
        if was_short:
            stats["assignments"] += 1
            if otype == "call":
                note = ""
                if st.wheel_active:
                    st.wheel_active = False
                    stats["wheels_completed"] += 1
                    if st.wheel_premium > 0.005:
                        note = (f" Wheel complete: {_money(st.wheel_premium)} "
                                f"of premium collected over the cycle.")
                return (f"Your short {strike} call was exercised — "
                        f"shares called away at {strike}.{note}")
            if st.wheel_active:
                stats["wheels_opened"] += 1
                return (f"Your short {strike} put was exercised — "
                        f"took delivery at {strike}, starting a wheel.")
            return (f"Your short {strike} put was exercised — "
                    f"took delivery at {strike}.")
        return f"Exercised the {strike} {otype} ({exp}) — converted into stock."

    return None


# ── Interludes: what the daily marks did BETWEEN trades ──────────────────

def _series_at(series, idx):
    """Last non-null value at or before idx."""
    j = idx
    while j >= 0:
        v = series[j] if j < len(series) else None
        if v is not None:
            return float(v)
        j -= 1
    return None


def _build_interlude(d1, d2, chart_data):
    """Narrate the quiet stretch strictly between event days d1 and d2."""
    dates = chart_data.get("dates") or []
    total = chart_data.get("total") or []
    options = chart_data.get("options") or []
    prices = chart_data.get("underlying_price") or []
    if not dates or not total:
        return None

    iso1, iso2 = d1.isoformat(), d2.isoformat()
    # Window: first chart day >= d1 ... last chart day strictly before d2
    # (so the destination day's own trades aren't counted as "waiting").
    i1 = next((i for i, d in enumerate(dates) if d >= iso1), None)
    i2 = None
    for i in range(len(dates) - 1, -1, -1):
        if dates[i] < iso2:
            i2 = i
            break
    if i1 is None or i2 is None or i2 <= i1:
        return None

    t1, t2 = _series_at(total, i1), _series_at(total, i2)
    if t1 is None or t2 is None:
        return None
    delta = t2 - t1
    if abs(delta) < _INTERLUDE_MIN_MOVE:
        return None

    o1, o2 = _series_at(options, i1), _series_at(options, i2)
    opt_delta = (o2 - o1) if (o1 is not None and o2 is not None) else 0.0

    gap_days = (d2 - d1).days
    weeks = max(1, round(gap_days / 7))
    span = f"{weeks} week{'s' if weeks != 1 else ''}"

    price_clause = ""
    p1, p2 = _series_at(prices, i1), _series_at(prices, i2)
    if p1 and p2 and abs(p2 - p1) / max(p1, 0.01) > 0.02:
        price_clause = f" while the stock went ${p1:,.2f} → ${p2:,.2f}"

    options_led = abs(opt_delta) >= 0.6 * abs(delta) and abs(opt_delta) > 1
    if delta > 0:
        if options_led and opt_delta > 0:
            text = (f"Over the next {span}, time decay added {_money(delta)} "
                    f"with no trades placed{price_clause}.")
        else:
            text = (f"A quiet {span}: +{_money(delta)} with no trades placed"
                    f"{price_clause}.")
    else:
        if options_led and opt_delta < 0:
            text = (f"The next {span} went against you — option marks moved "
                    f"{_money(delta)}{price_clause}.")
        else:
            text = (f"Over the next {span} the position gave back "
                    f"{_money(delta)}{price_clause}.")

    return {
        "type": "interlude",
        "date_iso": iso1,
        "end_iso": iso2,
        "text": text,
        "delta": round(delta, 2),
    }


# ── Public builder ───────────────────────────────────────────────────────

def _wrap(text, width=58):
    """Chart.js tooltips take a list of lines — wrap long headlines."""
    words, lines, cur = text.split(), [], ""
    for w in words:
        if cur and len(cur) + 1 + len(w) > width:
            lines.append(cur)
            cur = w
        else:
            cur = f"{cur} {w}" if cur else w
    if cur:
        lines.append(cur)
    return lines


def _normalize_splits(splits_df):
    """[(date, ratio)] from stg_split_events, oldest first."""
    if splits_df is None or getattr(splits_df, "empty", True):
        return []
    out = []
    for _, r in splits_df.iterrows():
        try:
            d = pd.to_datetime(r.get("split_date")).date()
        except (TypeError, ValueError):
            continue
        ratio = _num(r.get("split_ratio"))
        if ratio and ratio > 0 and abs(ratio - 1.0) > 1e-9:
            out.append((d, ratio))
    out.sort()
    return out


def _phrase_split(symbolless_ratio, before, after):
    r = symbolless_ratio
    if r >= 1:
        rt = f"{r:g}-for-1 split"
    else:
        rt = f"1-for-{1 / r:g} reverse split"
    return (f"A {rt}: your {before:,.0f} shares became {after:,.0f} "
            f"(position value unchanged).")


# ── Column layout for the day-by-day review ─────────────────────────────
# Headlines stay the source of truth (chart tooltips, mirror, tests). The
# review renders each one as a card in the Options or Shares column. Cash
# is the day's fills, separate from the card. Parsing is presentation-only:
# it must not invent a maneuver the sentence didn't already name.

_MONEY_RE = r"\$[\d,]+(?:\.\d+)?"


def _comma_counts(text):
    """'1500 shares' → '1,500 shares'. Leaves prices ($15.36, $23,040) alone."""
    if not text:
        return text
    return re.sub(
        r"(?<![\d$,.\-])\d{4,}(?!\d)",
        lambda m: f"{int(m.group(0)):,}",
        text,
    )


def _card(lane, title, metric=None, tone=None, pill=None, pill_style=None,
          detail=None, note=None, account=None):
    title = _comma_counts(re.sub(r"\s+", " ", (title or "").strip()).rstrip("."))
    detail = _comma_counts((detail or "").strip().rstrip(".")) or None
    if metric and "$" not in metric and "+" not in metric:
        metric = _comma_counts(metric)
    return {
        "lane": lane,
        "title": title,
        "metric": metric,
        "tone": tone or "",
        "pill": pill,
        "pill_style": pill_style,
        "detail": detail,
        "note": note,
        "account": account,
    }


def _plus(raw):
    """'$1,137' → '+$1,137'. Already-signed values pass through."""
    raw = (raw or "").strip()
    if not raw:
        return raw
    if raw[0] in "+-−":
        return raw
    return f"+{raw}"


def _minus(raw):
    raw = (raw or "").strip().lstrip("+")
    if raw.startswith("-") or raw.startswith("−"):
        return "-$" + raw.lstrip("-−$")
    if raw.startswith("$"):
        return f"-{raw}"
    return f"-${raw}"


def _stance_pill(stance):
    words = (stance or "").strip()
    if not words:
        return None
    return " ".join(w[:1].upper() + w[1:] for w in words.split())


def _strip_account(sentence, labels):
    """Pull a multi-account suffix (' — Cameron Investment.') off a headline.

    The suffix is only stripped when it matches a known display label, so a
    sentence's own em dash ('— $2,137 at risk') stays part of the card.
    """
    for lab in sorted((labels or []), key=len, reverse=True):
        suffix = f" — {lab}."
        if sentence.endswith(suffix):
            body = sentence[: -len(suffix)].rstrip()
            if body and not body.endswith("."):
                body += "."
            return body, lab
    return sentence, None


def _split_extra(sentence):
    """Separate a follow-on bookkeeping sentence ('Wheel complete: …')."""
    parts = sentence.split(". ")
    if len(parts) == 1:
        return sentence, ""
    head = parts[0]
    if not head.endswith("."):
        head += "."
    return head, ". ".join(parts[1:])


def _cash_clause(clause):
    """Turn a maneuver's cash tail into (metric, tone)."""
    clause = (clause or "").strip().rstrip(".")
    m = re.search(rf"collecting a net ({_MONEY_RE}) credit", clause)
    if m:
        return f"{_plus(m.group(1))} net credit", "pos"
    m = re.search(rf"paying ({_MONEY_RE}) to reposition", clause)
    if m:
        return f"{_minus(m.group(1))} to reposition", "neg"
    m = re.search(rf"putting ({_MONEY_RE}) at risk", clause)
    if m:
        return f"{m.group(1)} at risk", ""
    if "even" in clause:
        return "Even money", ""
    return None, ""


def _cards_for_sentence(sentence):
    """Return one or two cards for a single headline, or None to keep walking."""
    head, extra = _split_extra(sentence)

    m = re.match(
        rf"^(Rolled the .+?):\s*(.+?)\s*→\s*(.+?),\s*(.+)\.?$",
        head,
    )
    if m:
        metric, tone = _cash_clause(m.group(4))
        card = _card(
            "options", m.group(1), metric=metric, tone=tone,
            pill=f"{m.group(2).strip()} → {m.group(3).strip()}",
            pill_style="move",
        )
        if extra:
            card["detail"] = extra.rstrip(".")
        return [card]

    m = re.match(r"^(Opened .+?):\s*(.+)$", head)
    if m:
        body = m.group(2).rstrip(".")
        detail = body
        metric, tone = None, ""
        tail = re.search(
            rf",\s*(collecting a net {_MONEY_RE} credit|putting {_MONEY_RE} at risk|even on cash)\.?$",
            body,
        )
        if tail:
            detail = body[: tail.start()].rstrip(" ,")
            metric, tone = _cash_clause(tail.group(1))
        card = _card("options", m.group(1), metric=metric, tone=tone, detail=detail)
        if extra:
            card["detail"] = ((card["detail"] + ". ") if card["detail"] else "") + extra.rstrip(".")
        return [card]

    m = re.match(rf"^(Bought .+?) — ({_MONEY_RE}) at risk \(([^)]+)\)\.?$", head)
    if m:
        return [_card(
            "options", m.group(1), metric=f"{m.group(2)} at risk",
            pill=_stance_pill(m.group(3)), pill_style="stance",
        )]

    m = re.match(rf"^(.+?) — a ({_MONEY_RE}) win on the contract\.?$", head)
    if m:
        return [_card("options", m.group(1), metric=f"{_plus(m.group(2))} on the contract", tone="pos")]

    m = re.match(rf"^(.+?) — taking the ({_MONEY_RE}) loss\.?$", head)
    if m:
        return [_card("options", m.group(1), metric=f"{_minus(m.group(2))} on the contract", tone="neg")]

    m = re.match(rf"^(.+?) — locking in ({_MONEY_RE}) of the premium\.?$", head)
    if m:
        return [_card("options", m.group(1), metric=f"{_plus(m.group(2))} of the premium", tone="pos")]

    m = re.match(rf"^(.+?) — a net ({_MONEY_RE}) loss on the contract\.?$", head)
    if m:
        return [_card("options", m.group(1), metric=f"{_minus(m.group(2))} on the contract", tone="neg")]

    m = re.match(rf"^(Sold .+?),\s*collecting ({_MONEY_RE})\.?$", head)
    if m:
        return [_card("options", m.group(1), metric=f"{_plus(m.group(2))} collected", tone="pos")]

    m = re.match(rf"^(The .+? expired worthless) — you kept the full ({_MONEY_RE}) premium\.?$", head)
    if m:
        return [_card("options", m.group(1), metric=f"{_plus(m.group(2))} premium kept", tone="pos")]

    m = re.match(rf"^(The .+? expired worthless) — the ({_MONEY_RE}) paid for it was lost\.?$", head)
    if m:
        return [_card("options", m.group(1), metric=f"{_minus(m.group(2))} lost", tone="neg")]

    m = re.match(r"^(The .+? expired worthless) — premium fully earned\.?$", head)
    if m:
        return [_card("options", m.group(1), metric="Premium kept", tone="pos")]

    m = re.match(r"^(The .+?) expired\.?$", head)
    if m and "expired" not in m.group(1):
        return [_card("options", f"{m.group(1)} expired")]

    m = re.match(r"^Assigned on the (.+?):\s*(.+)\.?$", head)
    if m:
        rest = m.group(2).rstrip(".")
        opt = _card("options", f"Assigned on the {m.group(1)}")
        if ", starting a wheel" in rest:
            rest = rest.split(", starting a wheel")[0].rstrip(" ,")
            opt["detail"] = "Starting a wheel"
        if extra:
            opt["detail"] = ((opt["detail"] + ". ") if opt["detail"] else "") + extra.rstrip(".")
        share_title = rest[:1].upper() + rest[1:] if rest else "Took delivery of the shares"
        return [opt, _card("shares", share_title)]

    m = re.match(rf"^Shares called away at ({_MONEY_RE}) on the (\w+)\.?$", head)
    if m:
        share = _card("shares", f"Shares called away at {m.group(1)}")
        if extra:
            share["detail"] = extra.rstrip(".")
        return [
            _card("options", f"The short {m.group(1)} {m.group(2)} was assigned"),
            share,
        ]

    m = re.match(
        rf"^Your short ({_MONEY_RE}) (call|put) was exercised — (.+?)\.?$",
        head,
    )
    if m:
        rest = m.group(3).rstrip(".")
        opt = _card("options", f"The short {m.group(1)} {m.group(2)} was exercised")
        if ", starting a wheel" in rest:
            rest = rest.split(", starting a wheel")[0].rstrip(" ,")
            opt["detail"] = "Starting a wheel"
        if extra:
            # Wheel-complete bookkeeping belongs with the shares leaving.
            pass
        share_title = rest[:1].upper() + rest[1:] if rest else "Shares settled"
        share = _card("shares", share_title)
        if extra:
            share["detail"] = extra.rstrip(".")
        return [opt, share]

    m = re.match(r"^(Exercised the .+?) — converted into stock\.?$", head)
    if m:
        return [
            _card("options", m.group(1)),
            _card("shares", "Converted into stock"),
        ]

    m = re.match(rf"^Started the stock position:\s*(.+?)\s+\(({_MONEY_RE})\)\.?$", head)
    if m:
        return [_card("shares", f"Started the position: {m.group(1)}", metric=m.group(2))]

    m = re.match(r"^Added (.+?) — now holding (.+)\.?$", head)
    if m:
        return [_card("shares", f"Added {m.group(1)}", metric=f"Now holding {m.group(2).rstrip('.')}")]

    m = re.match(r"^Trimmed (.+?) — (.+?) remaining\.?$", head)
    if m:
        return [_card("shares", f"Trimmed {m.group(1)}", metric=f"{m.group(2)} remaining")]

    m = re.match(r"^Sold the last (.+?) — stock position closed\.?$", head)
    if m:
        return [_card("shares", f"Sold the last {m.group(1)}", metric="Position closed")]

    m = re.match(r"^Sold (.+?) — more than you held; now short (.+)\.?$", head)
    if m:
        return [_card(
            "shares", f"Sold {m.group(1)}",
            metric=f"Now short {m.group(2).rstrip('.')}",
            detail="More than you held",
        )]

    m = re.match(rf"^Collected ({_MONEY_RE}) in dividends\.?$", head)
    if m:
        return [_card("shares", "Dividend", metric=_plus(m.group(1)), tone="pos")]

    if head.startswith("Dividend reinvested"):
        return [_card("shares", head.rstrip("."))]

    if re.match(r"^A .+split:", head):
        return [_card("shares", head.rstrip("."))]

    if re.match(r"^Sold short [\d,]+ shares?\b", head) or re.match(r"^Sold [\d,.]+ shares?\b", head):
        return [_card("shares", head.rstrip("."))]

    return None


def _fallback_card(sentence, account):
    low = sentence.lower()
    shareish = any(tok in low for tok in (
        " share", "stock position", "dividend", "split", "called away",
        "took delivery", "converted into stock", "sold short",
    ))
    return _card("shares" if shareish else "options", sentence.rstrip("."), account=account)


def _fill_fallback_cards(events):
    """A day the engine kept silent (a structure wing, before it is named).

    Show the fill itself. Do not invent a strategy name — the completing
    day already does that.
    """
    cards = []
    for e in events or []:
        kind = e.get("kind")
        detail = (e.get("detail") or "").strip()
        verb = e.get("verb") or "Fill"
        if kind == "income":
            amt = e.get("amount") or 0
            metric = _plus(f"${abs(amt):,.2f}") if abs(amt) >= 0.01 else None
            cards.append(_card("shares", "Dividend", metric=metric, tone="pos" if metric else ""))
            continue
        lane = "shares" if " sh" in f" {detail}" else "options"
        cards.append(_card(lane, verb, detail=detail or None))
    return cards


def _layout_cash(item):
    events = item.get("events") or []
    fills = [e for e in events if e.get("kind") in ("buy", "sell")]
    income = [
        e for e in events
        if e.get("kind") == "income" and abs(e.get("amount") or 0) >= 0.01
    ]
    amount = item.get("amount") or 0
    if fills:
        return "fills", len(fills)
    if income:
        return "income", len(income)
    if abs(amount) >= 0.01:
        return "cash", 0
    return "none", 0


def _hindsight(sentence):
    body = re.sub(r"^After the fact:\s*", "", sentence, flags=re.I).strip()
    body = body.replace(
        "expired worthless — the roll was never tested",
        "expired worthless, so the roll was never tested",
    )
    if body and not body.endswith("."):
        body += "."
    return f"In hindsight: {body}" if body else None


def _remember(cards, produced, account):
    for c in produced:
        if account and not c.get("account"):
            c["account"] = account
        cards.append(c)


def layout_story_items(items, account_labels=None):
    """Attach option_cards, share_cards, and cash_mode to each event day.

    Mutates ``items`` in place. Headlines are unchanged.
    """
    labels = [a for a in (account_labels or []) if a]
    for item in items or []:
        if item.get("type") != "day":
            continue
        cards = []
        for raw in item.get("headlines") or []:
            sentence, account = _strip_account(raw, labels)
            if sentence.startswith("After the fact:"):
                note = _hindsight(sentence)
                host = cards[-1] if cards else None
                if host is None:
                    host = _card("options", "", account=account)
                    cards.append(host)
                host["note"] = note
                if account and not host.get("account"):
                    host["account"] = account
                continue
            if (
                sentence.startswith("Wheel complete")
                or "premium already collected" in sentence
            ) and cards:
                prev = cards[-1]
                extra = sentence.rstrip(".")
                prev["detail"] = ((prev["detail"] + ". ") if prev["detail"] else "") + extra
                continue
            produced = _cards_for_sentence(sentence)
            if produced:
                _remember(cards, produced, account)
                continue
            cards.append(_fallback_card(sentence, account))
        if not cards:
            cards = _fill_fallback_cards(item.get("events"))
            # A suppressed structure wing is one account; leave account blank
            # unless every fill shared a label we were given. Single-account
            # reviews show the name in the header, not on the card.
        mode, count = _layout_cash(item)
        item["option_cards"] = [c for c in cards if c["lane"] == "options" and (c["title"] or c["note"])]
        item["share_cards"] = [c for c in cards if c["lane"] == "shares" and (c["title"] or c["note"])]
        item["cash_mode"] = mode
        item["fill_count"] = count
        label = item.get("label") or ""
        if "," in label:
            day, year = label.rsplit(",", 1)
            item["label_day"] = day.strip()
            item["label_year"] = year.strip()
        else:
            item["label_day"] = label
            item["label_year"] = ""
        # Delivery of assigned shares has a real cost on the swallowed fill.
        _stamp_delivery_cost(item)
    return items


def _stamp_delivery_cost(item):
    cost = 0.0
    found = False
    for e in item.get("events") or []:
        detail = e.get("detail") or ""
        if e.get("kind") == "buy" and " sh" in f" {detail}":
            amt = e.get("amount") or 0.0
            if abs(amt) >= 0.01:
                cost += amt
                found = True
    if not found:
        return
    shown = f"${abs(cost):,.2f}" if abs(cost - round(cost)) >= 0.001 else f"${abs(cost):,.0f}"
    for card in item.get("share_cards") or []:
        title = (card.get("title") or "").lower()
        if title.startswith("took delivery") and not card.get("metric"):
            card["metric"] = shown


def story_header(stats):
    """Symbol-card kicker: trade-day count, span, and the accounts involved."""
    if not stats or not stats.get("chapters"):
        return None
    span = ""
    if stats.get("span_days", 0) >= 14:
        span = _span_text(stats["span_days"])
    accounts = []
    seen = set()
    for lab in stats.get("accounts") or []:
        lab = (lab or "").strip()
        if lab and lab not in seen:
            seen.add(lab)
            accounts.append(lab)
    return {
        "days": int(stats["chapters"]),
        "span": span,
        "accounts": accounts,
    }


def _iso_day(value):
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    if isinstance(value, date):
        return value.isoformat()
    if hasattr(value, "date"):
        try:
            return value.date().isoformat()
        except (TypeError, ValueError):
            pass
    try:
        return pd.to_datetime(value).date().isoformat()
    except (TypeError, ValueError):
        return None


def close_pnl_by_day(frame, date_col, pnl_col, grain_cols=()):
    """Return date-level P&L only when one closed group owns that date.

    Story cards do not carry contract/session ids. If two distinct groups
    close on the same date, their combined P&L cannot safely be stamped onto
    one assignment/expiry card, so retain the date as ambiguous (``None``).
    Duplicate rows at the same supplied grain still collapse normally.
    """
    by_group = {}
    if frame is None or getattr(frame, "empty", True):
        return {}
    if date_col not in frame.columns or pnl_col not in frame.columns:
        return {}
    available_grain = [col for col in grain_cols if col in frame.columns]
    for idx, row in frame.iterrows():
        iso = _iso_day(row.get(date_col))
        if not iso:
            continue
        try:
            pnl = float(row.get(pnl_col) or 0)
        except (TypeError, ValueError):
            continue
        if pnl != pnl:  # NaN
            continue
        grain_parts = []
        for col in available_grain:
            value = row.get(col)
            try:
                missing = value is None or bool(pd.isna(value))
            except (TypeError, ValueError):
                missing = value is None
            grain_parts.append("" if missing else str(value))
        grain = tuple(grain_parts)
        # The final supplied column is the contract/session identity. Owner
        # columns alone are not enough to prove two rows belong together.
        if not grain or not grain[-1]:
            grain = ("row", str(idx))
        key = (iso, grain)
        by_group[key] = by_group.get(key, 0.0) + pnl

    grouped = {}
    for (iso, grain), pnl in by_group.items():
        grouped.setdefault(iso, {})[grain] = pnl
    return {
        iso: round(next(iter(groups.values())), 2) if len(groups) == 1 else None
        for iso, groups in grouped.items()
    }


def _fmt_realized(pnl):
    tone = "pos" if pnl > 0.005 else "neg" if pnl < -0.005 else ""
    sign = "+" if pnl > 0.005 else "-" if pnl < -0.005 else ""
    return f"{sign}${abs(pnl):,.2f} realized", tone


def _option_terminal(card):
    title = (card.get("title") or "").lower()
    return (
        title.startswith("assigned on")
        or title.startswith("the short")
        or title.startswith("exercised")
        or "expired" in title
    )


def _share_terminal(card):
    title = (card.get("title") or "").lower()
    metric = (card.get("metric") or "").lower()
    return (
        title.startswith("shares called away")
        or title.startswith("sold the last")
        or metric == "position closed"
    )


def _stamp_realized(card, pnl):
    if abs(pnl) < 0.01:
        return False
    if card.get("metric") and card.get("tone") in ("pos", "neg"):
        return False
    text, tone = _fmt_realized(pnl)
    if card.get("metric") and not card.get("detail"):
        card["detail"] = card["metric"]
    card["metric"] = text
    card["tone"] = tone
    return True


def _pnl_for_story_day(by_day, iso, used, window_days=5):
    """P&L whose close date is this story day, or the broker line a few days later.

    Option expiry is dated the contract's Friday in the warehouse; Schwab
    often posts the exercise/assignment fill the next session. A card on
    that later day is the same close. Two unlabeled closes in the window
    are left unmatched so a dollar is never pinned on the wrong contract.
    """
    if not iso:
        return None, None
    if iso in by_day and iso not in used:
        pnl = by_day[iso]
        return (iso, pnl) if pnl is not None else (None, None)
    try:
        target = date.fromisoformat(iso)
    except ValueError:
        return None, None
    near = []
    for key, pnl in by_day.items():
        if key in used:
            continue
        try:
            delta = (target - date.fromisoformat(key)).days
        except ValueError:
            continue
        if 0 < delta <= window_days:
            near.append((delta, key, pnl))
    if len(near) != 1:
        return None, None
    _delta, key, pnl = near[0]
    return (key, pnl) if pnl is not None else (None, None)


def attach_realized_pnl(items, option_pnl_by_day=None, equity_pnl_by_day=None):
    """Fill a terminal card's dollar from closed-leg P&L when the sentence has none.

    Assignment and exercise sentences name the maneuver without the ledger
    result. Rolls and outright closes already carry their own figure, and
    those are left alone. A day with two unlabeled terminal cards is left
    alone too — splitting one total across them would mis-attribute it.
    """
    option_pnl_by_day = option_pnl_by_day or {}
    equity_pnl_by_day = equity_pnl_by_day or {}
    used_opt, used_eq = set(), set()
    for item in items or []:
        if item.get("type") != "day":
            continue
        iso = item.get("date_iso")
        opt_cards = [
            c for c in (item.get("option_cards") or [])
            if _option_terminal(c)
            and not (c.get("metric") and c.get("tone") in ("pos", "neg"))
        ]
        if len(opt_cards) == 1:
            key, pnl = _pnl_for_story_day(option_pnl_by_day, iso, used_opt)
            if key is not None and _stamp_realized(opt_cards[0], pnl):
                used_opt.add(key)
        sh_cards = [
            c for c in (item.get("share_cards") or [])
            if _share_terminal(c)
            and not (c.get("metric") and c.get("tone") in ("pos", "neg"))
        ]
        if len(sh_cards) == 1:
            key, pnl = _pnl_for_story_day(equity_pnl_by_day, iso, used_eq)
            if key is not None and _stamp_realized(sh_cards[0], pnl):
                used_eq.add(key)
    return items


def build_position_story(
    trades_df,
    div_df,
    chart_data=None,
    splits_df=None,
    seed_trades_df=None,
    exit_notes=None,
    label_map=None,
):
    """Return ``(story_items, story_markers)``.

    story_items — chronological, oldest first. Event days:
    ``{type:'day', date_iso, label, kind, headlines:[...], events:[...],
    amount}``; interludes: ``{type:'interlude', date_iso, end_iso, text,
    delta}``.

    story_markers — ``[{d, k, t, when, tips}]`` per event day for the
    chart scatter overlay. ``t`` is the wrapped review headline. ``tips``
    is the compact chart card (short action, signed cash).

    ``splits_df`` (stg_split_events; symbol-grain public data) serves two
    jobs: a narrated story beat when shares were held through the split,
    and the share-unit correction that keeps running state honest —
    stg_history quantities are in the units of their fill date (pre-split
    for old fills), so without applying the ratio a later post-split sell
    reads as an oversell (see the stock-splits rule; SCHD 3-for-1 was the
    canonical miss).

    ``seed_trades_df`` is optional full-history context for a filtered
    story. Fills before the first visible day and intervening splits are
    replayed silently into the per-tenant state machine. Without that seed,
    a leg/date-filtered post-split sell starts from zero shares and invents
    a phantom short even though the pre-split buy exists outside the view.
    Seed activity never contributes chapters or behavioral stats.

    ``exit_notes`` — optional {(tenant/account key, trade_symbol): verdict
    sentence} from the execution-review layer; appended to the completing
    close's headline (see _day_headline). Seed replay never narrates, so it
    never receives the notes.

    ``label_map`` — optional ``{tenant_id: display label}`` (the same map
    Position Detail uses for pills / Strategy Breakdown). Multi-account
    sentences append the nickname, not the colliding SnapTrade base
    label ("Schwab Account").
    """
    fills = _normalize_fills(trades_df)
    seed_fills = _normalize_fills(seed_trades_df)
    structure_plan = _plan_open_structures(fills)

    # Cash dividends (synthetic pipeline; see module docstring).
    div_by_day = {}
    if div_df is not None and not div_df.empty and "trade_date" in div_df.columns:
        for _, r in div_df.iterrows():
            try:
                d = pd.to_datetime(r.get("trade_date")).date()
            except (TypeError, ValueError):
                continue
            amt = _num(r.get("amount")) or 0.0
            if abs(amt) >= 0.01:
                div_by_day[d] = div_by_day.get(d, 0.0) + amt

    fills_by_day = {}
    for f in fills:
        fills_by_day.setdefault(f["date"], []).append(f)

    stats = _new_stats()
    if not fills_by_day and not div_by_day:
        return [], [], stats

    first_day = min(set(fills_by_day) | set(div_by_day))
    split_events = _normalize_splits(splits_df)
    splits_by_day = {}
    for d, ratio in split_events:
        if d >= first_day:
            splits_by_day.setdefault(d, []).append(ratio)

    all_days = sorted(set(fills_by_day) | set(div_by_day) | set(splits_by_day))

    # Multi-account detection follows the same tenant grain as state. Two
    # physical accounts with the same display label are still two accounts.
    accounts = {f["state_key"] for f in fills if f["state_key"]}
    multi_account = len(accounts) > 1

    state_by_account = {}

    # Reconstruct state at the filtered window boundary in the historical
    # share units that actually existed each day. Splits apply before that
    # day's fills, matching the visible replay below. This is narrative-only
    # state; dollars and warehouse P&L remain untouched.
    seed_by_day = {}
    for f in seed_fills:
        if f["date"] < first_day:
            seed_by_day.setdefault(f["date"], []).append(f)
    seed_splits_by_day = {}
    for d, ratio in split_events:
        if d < first_day:
            seed_splits_by_day.setdefault(d, []).append(ratio)
    seed_stats = _new_stats()
    for d in sorted(set(seed_by_day) | set(seed_splits_by_day)):
        for ratio in seed_splits_by_day.get(d, []):
            for st in state_by_account.values():
                st.shares *= ratio
        day_seed_fills = seed_by_day.get(d, [])
        if day_seed_fills:
            _day_headline(day_seed_fills, state_by_account, False, seed_stats)

    def _flat_everywhere():
        for st in state_by_account.values():
            if abs(st.shares) > 0.5:
                return False
            for rec in st.options.values():
                if abs(rec["net"]) > 0.01:
                    return False
        return True

    story_items, story_markers = [], []
    prev_event_day = None

    for d in all_days:
        # Interlude for the silent stretch before this event day.
        gap = (d - prev_event_day).days if prev_event_day is not None else 0
        if gap >= _INTERLUDE_MIN_DAYS:
            interlude = (_build_interlude(prev_event_day, d, chart_data)
                         if chart_data else None)
            if interlude:
                story_items.append(interlude)
                if interlude["delta"] > 0:
                    stats["quiet_gain"] += interlude["delta"]
                else:
                    stats["quiet_loss"] += abs(interlude["delta"])
            elif gap >= _BREAK_MIN_DAYS and _flat_everywhere():
                stats["away_breaks"] += 1
                months = max(1, round(gap / 30))
                span = (f"{months} month{'s' if months != 1 else ''}"
                        if months >= 2 else f"{gap} days")
                story_items.append({
                    "type": "interlude",
                    "date_iso": prev_event_day.isoformat(),
                    "end_iso": d.isoformat(),
                    "text": (f"No activity for {span} — fully out of the "
                             f"position. Trading resumed "
                             f"{d.strftime('%B %Y')}."),
                    "delta": 0.0,
                })

        # Splits apply BEFORE the day's fills (fills on a split day arrive
        # in post-split units) and narrate only when shares were held.
        split_headlines = []
        split_tips = []
        for ratio in splits_by_day.get(d, []):
            before = sum(st.shares for st in state_by_account.values())
            for st in state_by_account.values():
                st.shares *= ratio
            after = sum(st.shares for st in state_by_account.values())
            if before > 0.5:
                stats["splits"] += 1
                split_headlines.append(_phrase_split(ratio, before, after))
                split_tips.append(_split_tip(ratio))

        day_fills = fills_by_day.get(d, [])
        if not day_fills:
            headlines, dominant, action_tips = [], "income", []
        else:
            headlines, dominant, action_tips = _day_headline(
                day_fills, state_by_account, multi_account, stats,
                exit_notes=exit_notes, label_map=label_map,
                structure_plan=structure_plan)
        day_tips = split_tips + list(action_tips or [])
        if split_headlines:
            headlines = split_headlines + headlines
            if not day_fills:
                dominant = "lifecycle"

        div_amt = div_by_day.get(d, 0.0)
        if div_amt:
            stats["dividend_total"] += div_amt
            headlines = headlines + [
                f"Collected {_money(div_amt, 2)} in dividends."
            ]
            day_tips.append({
                "label": "Dividend",
                "amount": div_amt,
                "kind": "income",
            })

        events = [_raw_event(f) for f in day_fills]
        if div_amt:
            events.append({"verb": "Dividend", "kind": "income",
                           "detail": "", "amount": div_amt})

        if not headlines and not events:
            # A split while flat: state already adjusted, nothing to tell.
            continue

        amount = sum(e["amount"] for e in events)
        iso = d.isoformat()

        story_items.append({
            "type": "day",
            "date_iso": iso,
            "label": d.strftime("%b %-d, %Y"),
            "kind": dominant,
            "headlines": headlines,
            "events": events,
            "amount": round(amount, 2),
        })

        tooltip_lines = []
        for h in headlines:
            tooltip_lines.extend(_wrap(h))
        # ``t`` stays the wrapped review (chart-read). ``tips`` is the
        # compact card. ``when`` is the short date for that card.
        story_markers.append({
            "d": iso,
            "k": dominant,
            "t": tooltip_lines,
            "when": format_tip_date(d),
            "tips": [p for p in (present_tip(t) for t in day_tips) if p],
        })
        prev_event_day = d

    day_items = [i for i in story_items if i["type"] == "day"]
    stats["chapters"] = len(day_items)
    if len(day_items) >= 2:
        stats["span_days"] = (
            date.fromisoformat(day_items[-1]["date_iso"])
            - date.fromisoformat(day_items[0]["date_iso"])
        ).days

    account_labels = []
    seen_labels = set()
    label_tenants = {}
    for f in fills:
        lab = ((label_map or {}).get(f["state_key"]) or f.get("account") or "").strip()
        if lab and lab not in seen_labels:
            seen_labels.add(lab)
            account_labels.append(lab)
            label_tenants.setdefault(lab, f.get("state_key"))
    stats["accounts"] = account_labels
    # Strip real nicknames off headlines first. Privacy mode then rewrites
    # the strings that actually render (header chip, card account line,
    # chart tooltip) so a re-sort cannot put the nickname back.
    layout_story_items(story_items, account_labels)
    _mask_story_account_labels(story_items, story_markers, stats, label_tenants)
    _apply_closed_contract_tiles(stats, fills, structure_plan)

    return story_items, story_markers, stats


def _mask_story_account_labels(story_items, story_markers, stats, label_tenants):
    """Replace nicknames with Account N when privacy mode is on.

    Headlines are written with the real label so ``_strip_account`` can
    peel the multi-account suffix. The page then sees only the masked
    form: the review kicker, each card's account line, and the chart
    tooltip label and its account tag (the card is built from ``tips``,
    not from the wrapped headline).
    """
    from app.privacy import privacy_mode_on, shown_account

    if not privacy_mode_on():
        return
    masked = {}

    def _mask(lab):
        lab = (lab or "").strip()
        if not lab:
            return lab
        if lab not in masked:
            masked[lab] = shown_account(lab, (label_tenants or {}).get(lab))
        return masked[lab]

    stats["accounts"] = [_mask(a) for a in (stats.get("accounts") or [])]
    pairs = sorted(
        (
            (real, fake)
            for real, fake in ((lab, _mask(lab)) for lab in (label_tenants or {}))
            if real and fake and real != fake
        ),
        key=lambda pair: len(pair[0]),
        reverse=True,
    )

    def _rewrite(text):
        if not text or not pairs:
            return text
        for real, fake in pairs:
            text = text.replace(f" — {real}", f" — {fake}")
        return text

    for item in story_items or []:
        if item.get("headlines"):
            item["headlines"] = [_rewrite(h) for h in item["headlines"]]
        for key in ("option_cards", "share_cards"):
            for card in item.get(key) or []:
                if card.get("account"):
                    card["account"] = _mask(card["account"])
    for marker in story_markers or []:
        marker["t"] = [_rewrite(line) for line in (marker.get("t") or [])]
        for tip in marker.get("tips") or []:
            if tip.get("label"):
                tip["label"] = _rewrite(tip["label"])
            if tip.get("acct"):
                tip["acct"] = _mask(tip["acct"])


# ── The mirror: "here's you, in this position" ───────────────────────────

def _span_text(days):
    if days < 60:
        return f"{days} days"
    months = round(days / 30)
    if months < 24:
        return f"{months} months"
    return f"{days / 365:.1f} years"


def _record_long_outcome(stats, pnl):
    """Buy-to-open result. $0 is neither a win nor a loss."""
    if pnl > 0.005:
        stats["long_wins"] += 1
        stats["long_win_total"] += pnl
    elif pnl < -0.005:
        stats["long_losses"] += 1
        stats["long_loss_total"] += abs(pnl)


def _income_across(stats):
    """' across 18 covered calls and 2 short puts', or '' when uncounted.

    The dollars are premium received. Callers add the verb ('collected')
    themselves so a net P&L is never described with this phrase.
    """
    bits = []
    if stats["covered_calls"]:
        bits.append(_plural(stats["covered_calls"], "covered call"))
    if stats.get("short_calls"):
        bits.append(_plural(stats["short_calls"], "short call"))
    if stats["puts_sold"]:
        bits.append(_plural(stats["puts_sold"], "short put"))
    if not bits:
        return ""
    return " across " + " and ".join(bits)


def _dollars(v, decimals=None):
    """Tile figure. Losses keep the minus in front of ``$``."""
    if decimals is None:
        decimals = 2 if abs(v) < 100 else 0
    text = _money(v, decimals)
    if v < -0.5:
        return f"-{text}"
    return text


def _behavior_candidates(stats, symbol):
    """(score, sentence) pairs for the behaviors this position's chapters
    can prove, scored by the dollars (or repetition) behind them. Shared
    by the per-position mirror and the cross-position trader novel."""
    candidates = []
    if stats["premium_collected"] > 1:
        clause = (f"You traded {symbol} primarily for income: "
                  f"{_money(stats['premium_collected'])} of option premium collected"
                  f"{_income_across(stats)}")
        candidates.append((stats["premium_collected"], clause + "."))
    if stats["long_opens"] and stats["long_risk"] > 1:
        w, l = stats["contract_wins"], stats["contract_losses"]
        clause = (f"You put {_money(stats['long_risk'])} at risk across "
                  f"{stats['long_opens']} long-option purchase"
                  f"{'s' if stats['long_opens'] != 1 else ''}")
        if w + l:
            clause += f"; closed contracts here went {w}W / {l}L"
        candidates.append((stats["long_risk"], clause + "."))
    if stats["rolls"]:
        clause = (f"You rolled rather than closed "
                  f"{stats['rolls']} time{'s' if stats['rolls'] != 1 else ''}")
        if stats["roll_credit"] > 1:
            clause += f", collecting {_money(stats['roll_credit'])} while repositioning"
        elif stats["roll_credit"] < -1:
            clause += f", paying {_money(stats['roll_credit'])} to reposition"
        candidates.append((max(abs(stats["roll_credit"]), 500 * stats["rolls"]),
                           clause + "."))
    if stats["expired_kept"]:
        candidates.append((
            stats["expired_premium"],
            f"{stats['expired_kept']} short contract"
            f"{'s' if stats['expired_kept'] != 1 else ''} here expired "
            f"worthless, keeping the full {_money(stats['expired_premium'])} "
            f"of premium.",
        ))
    if stats["wheels_completed"]:
        candidates.append((
            2000.0 * stats["wheels_completed"],
            f"You turned {stats['wheels_completed']} full wheel cycle"
            f"{'s' if stats['wheels_completed'] != 1 else ''} — "
            f"put premium, assignment, call premium, called away.",
        ))
    quiet_net = stats["quiet_gain"] - stats["quiet_loss"]
    if stats["quiet_gain"] > 1 and quiet_net > 0:
        candidates.append((
            stats["quiet_gain"],
            f"{_money(stats['quiet_gain'])} of the gains accrued during "
            f"stretches with no trades placed.",
        ))
    if stats["dividend_total"] > 1:
        candidates.append((
            stats["dividend_total"],
            f"{symbol} paid {_money(stats['dividend_total'], 2)} in dividends "
            f"over the holding period.",
        ))
    if stats["adds"] >= 3 and stats["adds"] > 2 * max(stats["trims"], 1):
        candidates.append((
            300.0 * stats["adds"],
            f"You built the stock position incrementally — "
            f"{stats['adds']} separate buys.",
        ))

    candidates.sort(key=lambda c: c[0], reverse=True)
    return candidates


def compose_mirror(stats, symbol, book_rank=None, book_size=None):
    """2-4 evidence-only sentences reflecting HOW the trader traded this
    position, plus where it sits in their book. This is the mirror: it
    describes behavior the chapters below can prove, never intent (see
    AGENTS.md pattern-detection rules — no psychological labeling).

    ``book_rank``/``book_size``: 1-based P&L rank among the trader's
    symbols (from the tab-strip rollup), included when the book is big
    enough for rank to mean something.
    """
    if not stats or not stats["chapters"]:
        return []

    sentences = []

    # Shape of the position's history.
    shape = (f"{stats['chapters']} trade day"
             f"{'s' if stats['chapters'] != 1 else ''}")
    if stats["span_days"] >= 14:
        shape += f" across {_span_text(stats['span_days'])}"
    if stats["away_breaks"]:
        shape += (f", including {stats['away_breaks']} period"
                  f"{'s' if stats['away_breaks'] != 1 else ''} fully out of "
                  f"the position")
    sentences.append(f"{symbol}: {shape}.")

    # Keep only the two most load-bearing behaviors so the mirror stays a
    # reflection, not a report.
    sentences.extend(text for _, text in _behavior_candidates(stats, symbol)[:2])

    # Where it sits across the trader's full history.
    if book_rank and book_size and book_size >= 5:
        if book_rank == 1:
            sentences.append(
                f"Across everything you've traded, {symbol} is your best "
                f"position by total P&L ({book_size} symbols)."
            )
        elif book_rank <= max(3, round(book_size * 0.1)):
            sentences.append(
                f"Across everything you've traded, {symbol} ranks "
                f"#{book_rank} of {book_size} symbols by total P&L."
            )
        elif book_rank > book_size - max(3, round(book_size * 0.1)):
            sentences.append(
                f"Across everything you've traded, {symbol} ranks near the "
                f"bottom — #{book_rank} of {book_size} symbols by total P&L."
            )
        else:
            sentences.append(
                f"Across everything you've traded, {symbol} ranks "
                f"#{book_rank} of {book_size} symbols by total P&L."
            )

    return sentences


def _story_tiles(stats):
    """Up to two stat tiles, same facts and ranking as the mirror sentences.

    A tile is omitted when its count is zero. Income shows premium
    received ('collected across …'). A net result is labeled 'net' and
    is never called premium. 'Kept at expiry' is premium kept on short
    contracts that expired worthless.
    """
    tiles = []
    if stats["premium_collected"] > 1:
        across = _income_across(stats)
        net = stats.get("income_net")
        collected = _dollars(stats["premium_collected"], 0)
        # Expired shorts keep the whole credit, so net and collected
        # are the same dollar and the tile stays "Income strategy".
        show_net = (
            int(stats.get("closed_shorts") or 0) > 0
            and int(stats.get("closed_shorts") or 0)
                == int(stats.get("income_short_contracts") or 0)
            and net is not None
            and abs(float(net) - float(stats["premium_collected"])) > 1
        )
        if show_net:
            if net > 1:
                tone = "pos"
            elif net < -1:
                tone = "neg"
            else:
                tone = "neutral"
            tiles.append({
                # Rank by premium collected, not the smaller net, so a
                # real income book is not pushed out of the two tiles.
                "score": stats["premium_collected"],
                "label": "Income, net",
                "value": _dollars(net, 0),
                "tone": tone,
                "sub": f"{collected} premium collected{across}",
            })
        else:
            tiles.append({
                "score": stats["premium_collected"],
                "label": "Income strategy",
                "value": _dollars(stats["premium_collected"], 0),
                "tone": "pos",
                "sub": f"collected{across}" if across else "collected on short options",
            })
    if stats["long_opens"] and stats["long_risk"] > 1:
        closed = stats.get("long_wins", 0) + stats.get("long_losses", 0)
        net = stats.get("long_win_total", 0.0) - stats.get("long_loss_total", 0.0)
        if closed:
            if net > 1:
                tone = "pos"
            elif net < -1:
                tone = "neg"
            else:
                tone = "neutral"
            # The tile is the cash result of standalone longs the story
            # closed. It can differ from Strategies' Long Call + Long Put
            # because a long with no closing fill that settles at expiry
            # by estimate is not on the fill tape, and because the
            # story's wing detection is not the warehouse spread
            # classification.
            if closed == stats["long_opens"]:
                sub = (f"net across "
                       f"{_plural(stats['long_opens'], 'long-option purchase')}")
            else:
                sub = f"net on {_plural(closed, 'closed contract')}"
            value = _dollars(net, 0)
        else:
            tone = "neutral"
            value = _dollars(stats["long_risk"], 0)
            sub = (f"at risk across "
                   f"{_plural(stats['long_opens'], 'long-option purchase')}")
        tiles.append({
            "score": stats["long_risk"],
            "label": "Directional",
            "value": value,
            "tone": tone,
            "sub": sub,
        })
    if stats["expired_kept"]:
        tiles.append({
            "score": stats["expired_premium"],
            "label": "Kept at expiry",
            "value": _dollars(stats["expired_premium"], 0),
            "tone": "pos",
            "sub": (f"{_plural(stats['expired_kept'], 'short contract')} "
                    f"expired worthless"),
        })
    if stats["wheels_completed"]:
        n = stats["wheels_completed"]
        tiles.append({
            "score": 2000.0 * n,
            "label": "Wheels",
            "value": str(n),
            "tone": "neutral",
            "sub": ("full cycle completed" if n == 1
                    else "full cycles completed"),
        })
    if stats["rolls"]:
        credit = stats["roll_credit"]
        n = _plural(stats["rolls"], "roll")
        if credit > 1:
            tone, value = "pos", _dollars(credit, 0)
            sub = f"net credit across {n}"
        elif credit < -1:
            tone, value = "neg", _dollars(credit, 0)
            sub = f"paid to reposition across {n}"
        else:
            tone, value = "neutral", str(stats["rolls"])
            sub = n
        tiles.append({
            "score": max(abs(credit), 500 * stats["rolls"]),
            "label": "Rolls",
            "value": value,
            "tone": tone,
            "sub": sub,
        })
    quiet_net = stats["quiet_gain"] - stats["quiet_loss"]
    if stats["quiet_gain"] > 1 and quiet_net > 0:
        tiles.append({
            "score": stats["quiet_gain"],
            "label": "Quiet stretches",
            "value": _dollars(stats["quiet_gain"], 0),
            "tone": "pos",
            "sub": "accrued with no trades placed",
        })
    if stats["dividend_total"] > 1:
        tiles.append({
            "score": stats["dividend_total"],
            "label": "Dividends",
            "value": _dollars(stats["dividend_total"]),
            "tone": "pos",
            "sub": "paid over the holding period",
        })
    if stats["adds"] >= 3 and stats["adds"] > 2 * max(stats["trims"], 1):
        tiles.append({
            "score": 300.0 * stats["adds"],
            "label": "Built in pieces",
            "value": str(stats["adds"]),
            "tone": "neutral",
            "sub": "separate buys",
        })
    tiles.sort(key=lambda t: t["score"], reverse=True)
    return [{k: v for k, v in tile.items() if k != "score"} for tile in tiles[:2]]


def _story_rank(book_rank, book_size):
    """P&L rank bar. ``#1`` fills the bar; last place leaves a sliver.

    Same gate as ``compose_mirror``: rank is omitted when the book is
    too small for a place to mean anything.
    """
    if not book_rank or not book_size or book_size < 5:
        return None
    fill = (book_size - book_rank + 1) / float(book_size)
    fill = max(0.0, min(1.0, fill))
    return {
        "rank": int(book_rank),
        "size": int(book_size),
        "fill": round(fill * 100, 1),
        "label": f"of {book_size} symbols by total P&L",
    }


def compose_story_summary(stats, book_rank=None, book_size=None):
    """Structured facts for the position summary card.

    Same evidence as ``compose_mirror`` (fingerprint + book rank), laid
    out as tiles and a rank row instead of sentences. Returns None when
    there is no story to summarize. Tiles and rank are each omitted
    inside the dict when their data is absent.
    """
    if not stats or not stats.get("chapters"):
        return None
    return {
        "tiles": _story_tiles(stats),
        "rank": _story_rank(book_rank, book_size),
    }
