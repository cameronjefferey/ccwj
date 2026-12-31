"""Position Detail page (/position/<symbol>) + leg tag routes.

The deep-dive page — the most logic-heavy surface in the product.
Extracted verbatim from app/routes.py (routes.py refactor, Aug 2026).
Endpoint names unchanged (`position_detail`, `add_position_tag`,
`remove_position_tag`).

Key invariants live in AGENTS.md and
.cursor/rules/position-detail-orphan-tenancy-reconciliation.mdc:
hero total, Breakdown-by-Type total, and chart terminal must agree
(admin invariant card fires past $1); chart machinery itself lives in
app/pnl_charts.py.
"""

import json
import logging
import re
import time
from datetime import datetime, date, timedelta  # noqa: F401

import pandas as pd
from flask import abort, render_template, request, redirect, url_for, flash, jsonify, make_response
from flask_login import login_required, current_user
from urllib.parse import quote_plus

from app import app
from app.extensions import limiter
from app.bigquery_client import get_bigquery_client
from app.query_cache import (
    cached_query_df, cached_payload, frame_fingerprint, timed,
    get_request_stats,
)
from app.skeleton import skeleton_page
from app.models import get_tenant_ids_for_user, is_admin
from app.utils import user_local_today
from app.tenant_scope import (
    filter_df_by_tenant_ids as _filter_df_by_tenant_ids,
    tenant_sql_and as _tenant_sql_and,
)
from app.outcome_units import (
    annotate_strategy_structures,
    closing_without_an_open,
    group_vertical_spreads,
    net_collected,
)
from app.pnl_charts import (
    CHART_DATA_ALL_QUERY,
    CHART_DATA_QUERY,
    CHART_KPI_ALIGN_TOLERANCE_DOLLARS,
    CHART_SUBSTITUTION_KPI_MARGIN,
    _addback_phantom_writeoffs_to_summary,
    _align_position_pnl_chart_with_kpi,
    _build_chart_from_daily_pnl,
    _build_chart_from_daily_pnl_partition,
    _build_option_matrices,
    _chart_data_for_json,
    _chart_data_terminal,
    _collapse_mart_daily_pnl_duplicate_grain,
    _collect_activity_candidate_dates,
    _cumulative_pnl_from_leg_closes,
    _cumulative_pnl_from_stg_trades,
    _dedupe_enriched_current_positions,
    _drop_phantom_equity_writeoffs,
    _equity_slice_for_live_chart,
    _filter_current_for_chart_partition,
    _merge_position_pnl_chart_payloads,
    _narrow_mart_daily_pnl_chart_df_to_summary_tenant,
    _snap_position_chart_terminal_to_breakdown,
    _synthetic_cumulative_pnl_for_position,
)
from app.symbol_sql import bind_symbol, canonical_symbol
from app.routes import (
    _account_label_map,
    _bq_parallel,
    _df_normalize_account_column,
    _legs_df_to_sessions_list,
    _norm_account_label,
    _parse_date,
    _redirect_if_no_accounts,
    _resolve_position_leg_filter,
    _scope_query_string,
    _tags_for_leg_range,
    _tenant_label_map_for_user,
    _tenants_for_scope,
    _user_account_list,
    _user_tenant_list,
)

_log = logging.getLogger(__name__)

# Fills the trader placed — not broker DRIPs, cash dividends, or transfers.
_NOT_PLACED_TRADE_ACTIONS = frozenset({
    "dividend_reinvest", "dividend", "cash_transfer",
    "margin_interest", "credit_interest", "adr_fee",
    # An expiration is the contract ending, not a trade the person placed.
    "option_expired",
})


def _position_tab_scope_suffix():
    """Applied account/group query for Position Detail tab navigation."""
    scope = _scope_query_string()
    return f"?{scope}" if scope else ""


def _count_placed_fills(df):
    """Count history rows that are trades the user placed.

    DRIP reinvestments stay in the raw log (labeled) and in share lots;
    they must not inflate the hero fill count. Cash dividends / transfers
    / interest are the same class — income or cash movement, not a trade.
    """
    if df is None or df.empty:
        return 0
    mask = pd.Series(True, index=df.index)
    if "action" in df.columns:
        mask &= ~df["action"].astype(str).isin(_NOT_PLACED_TRADE_ACTIONS)
    if "is_dividend_reinvestment" in df.columns:
        drip = df["is_dividend_reinvestment"]
        mask &= ~drip.fillna(False).astype(bool)
    return int(mask.sum())


_OPEN_EQUITY_STRATEGIES = frozenset({"Buy and Hold", "Dividend", "Crypto"})


def _format_share_qty(quantity):
    """Render a share count without truncating fractional crypto lots.

    ``|int`` turns 0.004 BTC into 0. Whole shares stay integers.
    """
    if quantity is None:
        return ""
    try:
        if pd.isna(quantity):
            return ""
        qty = float(quantity)
    except (TypeError, ValueError):
        return ""
    if abs(qty) < 1e-12:
        return "0"
    rounded = round(qty)
    if abs(qty - rounded) < 1e-6:
        return str(int(rounded))
    return f"{qty:.8f}".rstrip("0").rstrip(".")


def _option_leg_cost_proceeds(leg):
    """Cost and proceeds for one option contract, both sides included.

    Direction used to pick a single cash column, so a call spread that
    was bought AND sold dropped the sell-to-open credit (CFLT Feb 21 '25
    $40C: +$1,216.78). P&L then disagreed with Proceeds − Cost, and the
    Closed Total inherited the same gap.

    Cost is premium paid plus buy-to-close. Proceeds are premium received
    plus sell-to-close. Any residual versus booked P&L (expiry /
    assignment cash that is not in those four buckets) is folded into
    the side that makes Proceeds − Cost equal P&L.
    """
    prem_recv = abs(float(leg.get("premium_received") or 0))
    prem_paid = abs(float(leg.get("premium_paid") or 0))
    cost_close = abs(float(leg.get("cost_to_close") or 0))
    proceeds_close = abs(float(leg.get("proceeds_from_close") or 0))
    cost = round(prem_paid + cost_close, 2)
    proceeds = round(prem_recv + proceeds_close, 2)
    pnl = round(float(leg.get("total_pnl") or 0), 2)
    residual = round(pnl - (proceeds - cost), 2)
    if residual >= 0.01:
        proceeds = round(proceeds + residual, 2)
    elif residual <= -0.01:
        cost = round(cost - residual, 2)
    return cost, proceeds, pnl


def _option_return_pct(leg, pnl):
    """Return on capital at risk, not on the buy-back.

    Shorts: credit received (a $40 buy-back against a $3,933 credit is
    ~99%, not 9680%). Longs: premium paid. No capital basis → None,
    which the template renders as an em dash.
    """
    direction = str(leg.get("direction") or "")
    prem_recv = abs(float(leg.get("premium_received") or 0))
    prem_paid = abs(float(leg.get("premium_paid") or 0))
    if direction == "Sold":
        basis = prem_recv
    elif direction == "Bought":
        basis = prem_paid
    else:
        basis = prem_recv or prem_paid
    if basis < 0.01:
        return None
    return round(float(pnl) / basis * 100, 1)


def _option_identity(symbol):
    """OCC identity so a long-form fill matches a snapshot OCC symbol.

    ``BE 10/02/2026 297.50 C`` and ``BE   261002C00297500`` are one contract.
    """
    from app.option_formatting import parse_occ

    parsed = parse_occ(symbol)
    if not parsed:
        return None
    return (
        parsed["root"],
        parsed["yy"],
        int(parsed["mm"]),
        int(parsed["dd"]),
        parsed["cp"],
        round(float(parsed["strike"]), 4),
    )


def _cp_letter(value) -> str:
    text = str(value or "").strip().upper()
    if text in ("C", "CALL"):
        return "C"
    if text in ("P", "PUT"):
        return "P"
    return ""


def _contract_key(row):
    """One identity for a contract, from the symbol or the parsed columns.

    The legs query's snapshot row is an OCC string. The opening fill may
    be the Schwab long form, or a symbol ``parse_occ`` does not recognize
    while ``option_expiry`` / strike / type are already parsed. Either
    shape has to land on the same key or the Sep 28 sell-to-open never
    reaches the Oct 2 row.
    """
    ident = _option_identity(row.get("trade_symbol"))
    if ident:
        return ident
    exp = str(row.get("option_expiry") or "")[:10]
    if len(exp) != 10 or exp[4] != "-" or exp[7] != "-":
        return None
    try:
        strike = round(float(row.get("option_strike")), 4)
        mm = int(exp[5:7])
        dd = int(exp[8:10])
    except (TypeError, ValueError):
        return None
    cp = _cp_letter(row.get("option_type"))
    if not cp or not (1 <= mm <= 12 and 1 <= dd <= 31):
        return None
    root = str(
        row.get("underlying") or row.get("symbol") or ""
    ).strip().upper()
    return (root, exp[2:4], mm, dd, cp, strike)


def _same_option_scope(outcome, trade) -> bool:
    ot = str(outcome.get("tenant_id") or "")
    tt = str(trade.get("tenant_id") or "")
    if ot and tt:
        return ot == tt
    oa = str(outcome.get("account") or "").strip()
    ta = str(trade.get("account") or "").strip()
    if oa and ta:
        return oa == ta
    return True


def _outcome_qty(outcome) -> float:
    try:
        return abs(float(outcome.get("quantity") or 0))
    except (TypeError, ValueError):
        return 0.0


def _premium_missing(outcome) -> bool:
    try:
        received = abs(float(outcome.get("premium_received") or 0))
        paid = abs(float(outcome.get("premium_paid") or 0))
    except (TypeError, ValueError):
        return True
    if received != received or paid != paid:  # NaN
        return True
    return received < 0.01 and paid < 0.01


def repair_snapshot_option_outcomes(outcomes, trades):
    """Fix an estimated expiry row that came from a snapshot-only contract.

    That row's open date is the snapshot day (often the expiry) and it
    has no premium, so kept % is an em dash. The sell-to-open is an
    earlier fill. Recover quantity, that open date, and premium from
    the fill. A history row for the same contract wins even when the
    snapshot row now has a quantity — the qty fix must not keep a
    second leg that still says it opened on the expiry.
    """
    rows = list(outcomes or [])
    fills_by_id = {}
    for trade in trades or []:
        ident = _contract_key(trade)
        if ident:
            fills_by_id.setdefault(ident, []).append(trade)

    priced = set()
    for outcome in rows:
        if outcome.get("type") not in (None, "option"):
            continue
        ident = _contract_key(outcome)
        if ident and not _premium_missing(outcome):
            priced.add((str(outcome.get("tenant_id") or ""), ident))

    kept = []
    for outcome in rows:
        if outcome.get("type") not in (None, "option"):
            kept.append(outcome)
            continue
        ident = _contract_key(outcome)
        key = (str(outcome.get("tenant_id") or ""), ident)
        if ident and _premium_missing(outcome) and key in priced:
            continue
        if ident:
            _fill_option_outcome_from_opens(outcome, fills_by_id.get(ident) or [])
        _clamp_open_to_market_date(outcome)
        kept.append(outcome)
    return kept


def _market_today():
    """New York market date. BigQuery current_date() is UTC."""
    from zoneinfo import ZoneInfo
    return datetime.now(ZoneInfo("America/New_York")).date()


def _clamp_open_to_market_date(outcome):
    """A UTC snapshot cannot open a settled contract on the next calendar day.

    The warehouse stamps snapshot_date with current_date(), which rolls
    at 20:00 ET. An expiry settled that evening then reads opened the
    next day and closed on the expiry. Pull the open back to the New
    York date, and never later than the close.
    """
    open_s = str(outcome.get("open_date") or "")[:10]
    if len(open_s) != 10:
        return
    close_s = str(outcome.get("close_date") or "")[:10]
    today = _market_today().isoformat()
    cap = today if open_s > today else open_s
    if len(close_s) == 10 and open_s > close_s:
        cap = close_s if cap > close_s else cap
    if cap == open_s:
        return
    outcome["open_date"] = cap
    if len(close_s) == 10:
        try:
            outcome["days_held"] = (
                pd.to_datetime(close_s) - pd.to_datetime(cap)
            ).days
        except Exception:
            pass


def _opening_fills(outcome, fills):
    direction = str(outcome.get("direction") or "")
    if direction == "Sold":
        actions = {"option_sell_to_open"}
    elif direction == "Bought":
        actions = {"option_buy_to_open"}
    else:
        actions = {"option_sell_to_open", "option_buy_to_open"}
    return [
        trade for trade in fills
        if str(trade.get("action") or "") in actions
        and _same_option_scope(outcome, trade)
    ]


def _fill_option_open_date(outcome, fills):
    """Use the earliest opening fill when the row's open date is later.

    A snapshot-only contract dates its open to the sync day. That day
    is often the expiry, but after the next rebuild it is the new
    snapshot date, which is not the close and not the expiry. The
    sell-to-open is still the real open. Never move an open date later.
    """
    opens = _opening_fills(outcome, fills)
    if not opens:
        return
    dates = [str(trade.get("trade_date") or "")[:10] for trade in opens]
    dates = [d for d in dates if len(d) == 10]
    if not dates:
        return
    opened = min(dates)
    open_s = str(outcome.get("open_date") or "")[:10]
    if open_s and opened >= open_s:
        return
    outcome["open_date"] = opened
    close_s = str(outcome.get("close_date") or "")[:10]
    if len(close_s) == 10:
        try:
            outcome["days_held"] = (
                pd.to_datetime(close_s) - pd.to_datetime(opened)
            ).days
        except Exception:
            pass


def _fill_option_outcome_from_opens(outcome, fills):
    opens = _opening_fills(outcome, fills)
    if not opens:
        _fill_option_open_date(outcome, fills)
        return
    filled_premium = False
    qty = sum(abs(float(trade.get("quantity") or 0)) for trade in opens)
    if _outcome_qty(outcome) < 1e-9 and qty >= 1e-9:
        outcome["quantity"] = qty
        outcome["quantity_display"] = _format_share_qty(qty)
    direction = str(outcome.get("direction") or "")
    cash = 0.0
    for trade in opens:
        try:
            amount = abs(float(trade.get("amount") or 0))
        except (TypeError, ValueError):
            amount = 0.0
        if amount >= 0.01:
            cash += amount
            continue
        try:
            cash += (
                abs(float(trade.get("quantity") or 0))
                * abs(float(trade.get("price") or 0))
                * 100
            )
        except (TypeError, ValueError):
            pass
    cash = round(cash, 2)
    premium_missing = _premium_missing(outcome)
    if premium_missing and cash >= 0.01:
        if direction == "Sold":
            outcome["premium_received"] = cash
        else:
            outcome["premium_paid"] = cash
        filled_premium = True
    _fill_option_open_date(outcome, fills)
    if filled_premium:
        pnl = float(outcome.get("pnl") or 0)
        cost, proceeds, _pnl = _option_leg_cost_proceeds({
            **outcome,
            "total_pnl": pnl,
        })
        outcome["cost"] = cost
        outcome["proceeds"] = proceeds
        outcome["return_pct"] = _option_return_pct(outcome, pnl)
    if str(outcome.get("close_type") or "") == "Settlement pending":
        outcome["is_winner"] = None


def _equity_session_keys(closed_equity_df):
    """One key per equity chapter, not per partial sell."""
    if closed_equity_df is None or closed_equity_df.empty:
        return []
    if "session_id" not in closed_equity_df.columns:
        return list(range(len(closed_equity_df)))
    keys = []
    seen = set()
    for _, row in closed_equity_df.iterrows():
        tid = str(row.get("tenant_id") or "")
        acct = str(row.get("account") or "").strip()
        key = (tid or acct, row.get("session_id"))
        if key in seen:
            continue
        seen.add(key)
        keys.append(key)
    return keys


def _wl_from_closed_frames(closed_legs_df, closed_equity_df):
    """Win/loss at the same grain as positions_summary.

    One closed option contract, plus one equity session (partial sells
    inside a chapter sum to a single win or loss). Rounded $0 is neither.
    """
    opt_wins = opt_losses = 0
    if (
        closed_legs_df is not None
        and not closed_legs_df.empty
        and "total_pnl" in closed_legs_df.columns
    ):
        pnl = pd.to_numeric(closed_legs_df["total_pnl"], errors="coerce").fillna(0).round(2)
        opt_wins = int((pnl > 0).sum())
        opt_losses = int((pnl < 0).sum())

    eq_wins = eq_losses = 0
    if (
        closed_equity_df is not None
        and not closed_equity_df.empty
        and "realized_pnl" in closed_equity_df.columns
    ):
        frame = closed_equity_df
        if "session_id" in frame.columns:
            group_cols = [
                c for c in ("tenant_id", "account", "session_id") if c in frame.columns
            ]
            pnl = (
                frame.groupby(group_cols, dropna=False)["realized_pnl"]
                .sum()
            )
        else:
            pnl = pd.to_numeric(frame["realized_pnl"], errors="coerce").fillna(0)
        pnl = pd.to_numeric(pnl, errors="coerce").fillna(0).round(2)
        eq_wins = int((pnl > 0).sum())
        eq_losses = int((pnl < 0).sum())
    return opt_wins + eq_wins, opt_losses + eq_losses


def _resolve_win_loss(
    summary_winners,
    summary_losers,
    *,
    leg_filtered,
    summary_empty,
    closed_legs_df,
    closed_equity_df,
):
    """Unfiltered detail uses the list's positions_summary counts.

    The old overwrite counted every partial equity sell, so UFO / CFLT /
    PLTR disagreed with the Positions list. A leg filter (or an empty
    mart) falls back to the same session grain.
    """
    if leg_filtered or summary_empty:
        return _wl_from_closed_frames(closed_legs_df, closed_equity_df)
    return int(summary_winners or 0), int(summary_losers or 0)


def _align_structure_names(strategy_rows, matrices):
    """One structure name on this page when every vertical in the family agrees."""
    rename = {}
    for row in strategy_rows or []:
        specific = str(row.get("structure_name") or "").strip()
        family = str(row.get("strategy") or "").strip()
        if specific and family and specific != family:
            rename[family] = specific
    for mat in matrices or []:
        family = str(mat.get("strategy") or "")
        if family in rename:
            mat["strategy"] = rename[family]
    return matrices


_LEGS_PAGE = 40
_LOG_PAGE = 40
_REVIEW_PAGE = 12


def _limited_rows(rows, limit, show_all):
    rows = list(rows or [])
    if show_all or len(rows) <= limit:
        return rows, 0
    return rows[:limit], len(rows) - limit


def _present_fill(row, today):
    """Readable contract text, and don't show a fee the broker hasn't posted."""
    from app.option_formatting import parse_occ

    desc = str(row.get("description") or "").strip()
    symbol = str(row.get("trade_symbol") or "").strip()
    parsed = parse_occ(desc) or parse_occ(symbol)
    raw = desc.replace(" ", "")
    if parsed and raw and " " not in desc and len(raw) >= 12:
        side = "call" if parsed.get("cp") == "C" else "put"
        strike = parsed.get("strike")
        try:
            strike_txt = f"{float(strike):g}"
        except (TypeError, ValueError):
            strike_txt = str(strike or "")
        row["description"] = (
            f"{parsed['root']} {int(parsed['mm'])}/{int(parsed['dd'])} "
            f"{strike_txt} {side}"
        )
        row["contract_pending"] = True
    fees = row.get("fees")
    try:
        fees_n = float(fees) if fees is not None and fees == fees else 0.0
    except (TypeError, ValueError):
        fees_n = 0.0
    trade_day = str(row.get("trade_date") or "")[:10]
    if abs(fees_n) < 0.005 and trade_day and trade_day == str(today):
        row["fees_pending"] = True
    return row


def _resolve_trade_count(summary_count, placed_fills, closed_legs_df, closed_equity_df):
    """Placed fills, then the mart count, then closed groups.

    An open snapshot row is not a trade. Counting ``current_df`` made
    snapshot-only crypto (BTC, SOL) read "1 trade" while the list said 0.
    """
    fills = int(placed_fills or 0)
    if fills > 0:
        return fills
    summary_n = int(summary_count or 0)
    if summary_n > 0:
        return summary_n
    n_opt = 0 if closed_legs_df is None or getattr(closed_legs_df, "empty", True) else len(closed_legs_df)
    return n_opt + len(_equity_session_keys(closed_equity_df))


def _matching_open_session(position, sessions_list):
    """Open chapter for this holding, matched on tenant — not the last pill."""
    inst = str(position.get("instrument_type") or "")
    want_options = inst in ("Call", "Put")
    tid = str(position.get("tenant_id") or "").strip()
    acct = str(position.get("account") or "").strip()

    def _owned(session):
        s_tid = str(session.get("tenant_id") or "").strip()
        if tid and s_tid:
            return s_tid == tid
        if acct:
            return str(session.get("account") or "").strip() == acct
        return True

    open_sessions = [
        s for s in (sessions_list or [])
        if str(s.get("status") or "").strip().lower() == "open" and _owned(s)
    ]
    preferred = [
        s for s in open_sessions if bool(s.get("options_only")) is want_options
    ]
    # A covered call's open date is the sell-to-open, not the share lot.
    # Falling back to the equity session dated the Oct 2 BE call Apr 23.
    pool = preferred if want_options else (preferred or open_sessions)
    if not pool:
        return None
    return max(pool, key=lambda s: int(s.get("display_leg") or 0))


def _option_fill_open_date(position, trades):
    """Earliest opening fill for this contract. Shorts use the sell-to-open."""
    ident = _contract_key(position)
    if not ident:
        return ""
    sto, bto = [], []
    for trade in trades or []:
        if _contract_key(trade) != ident:
            continue
        action = str(trade.get("action") or trade.get("Action") or "")
        raw = trade.get("trade_date") or trade.get("Date") or ""
        opened = str(raw)[:10]
        if len(opened) != 10:
            continue
        if action in ("option_sell_to_open", "Sell to Open"):
            sto.append(opened)
        elif action in ("option_buy_to_open", "Buy to Open"):
            bto.append(opened)
    if sto:
        return min(sto)
    if bto:
        return min(bto)
    return ""


def _annotate_open_legs(current_positions, sessions_list, symbol, today=None, trades=None):
    """Opened / days / fractional qty / Crypto label for live holdings."""
    from app.upload import holding_is_crypto

    today = today or date.today()
    for position in current_positions or []:
        inst = str(position.get("instrument_type") or "")
        trade_sym = str(position.get("trade_symbol") or "")
        row_sym = str(position.get("symbol") or symbol or "")
        sec_type = str(position.get("security_type") or position.get("security_type_raw") or "")
        desc = str(position.get("description") or "")
        if inst not in ("Call", "Put") and (
            holding_is_crypto(symbol, sec_type, desc)
            or holding_is_crypto(row_sym, sec_type, desc)
            or holding_is_crypto(trade_sym, sec_type, desc)
        ):
            position["leg_kind"] = "Crypto"
        else:
            position["leg_kind"] = inst
        position["quantity_display"] = _format_share_qty(position.get("quantity"))
        session = _matching_open_session(position, sessions_list)
        if session is None:
            position.setdefault("open_date", "")
            position.setdefault("close_date", "")
            position.setdefault("days_held", None)
        else:
            position["leg_num"] = session.get("display_leg")
            raw_open = session.get("open_date") or ""
            position["open_date"] = str(raw_open)[:10]
            position["close_date"] = ""
            days = session.get("days_held")
            if position["open_date"] and (days is None or days == ""):
                try:
                    days = (today - pd.to_datetime(position["open_date"]).date()).days
                except Exception:
                    days = None
            position["days_held"] = days
        if inst in ("Call", "Put"):
            opened = _option_fill_open_date(position, trades)
            if opened:
                position["open_date"] = opened
                try:
                    position["days_held"] = (today - pd.to_datetime(opened).date()).days
                except Exception:
                    pass
    return current_positions


def _position_is_short_option(position, trades) -> bool:
    try:
        if float(position.get("quantity") or 0) < 0:
            return True
    except (TypeError, ValueError):
        pass
    ident = _contract_key(position)
    for trade in trades or []:
        if _contract_key(trade) != ident:
            continue
        action = str(trade.get("action") or "")
        if action in ("option_sell_to_open", "Sell to Open"):
            return True
    return False


def _broker_closed_option(position, trades) -> bool:
    ident = _contract_key(position)
    closes = {
        "option_buy_to_close", "option_sell_to_close", "option_expired",
        "option_assigned", "option_exercised",
        "Buy to Close", "Sell to Close", "Expired", "Assigned",
    }
    for trade in trades or []:
        if _contract_key(trade) != ident:
            continue
        if str(trade.get("action") or "") in closes:
            return True
    return False


def _opening_cash_for_option(position, trades) -> float:
    ident = _contract_key(position)
    short = _position_is_short_option(position, trades)
    want = {"option_sell_to_open", "Sell to Open"} if short else {
        "option_buy_to_open", "Buy to Open",
    }
    cash = 0.0
    for trade in trades or []:
        if _contract_key(trade) != ident:
            continue
        if str(trade.get("action") or "") not in want:
            continue
        try:
            amount = abs(float(trade.get("amount") or 0))
        except (TypeError, ValueError):
            amount = 0.0
        if amount < 0.01:
            try:
                amount = (
                    abs(float(trade.get("quantity") or 0))
                    * abs(float(trade.get("price") or 0))
                    * 100
                )
            except (TypeError, ValueError):
                amount = 0.0
        cash += amount
    return round(cash, 2)


def promote_expired_snapshot_options(current_positions, trades, *, symbol, now_et=None):
    """Take an expired option off the open list and settle it.

    The share lot stays. The call's open date is its own sell-to-open.
    After the expiry session, ``settle_expired_option`` books an OTM
    short at $0 settlement — the premium kept, labeled Settled.
    """
    from zoneinfo import ZoneInfo

    from app.expiry_settlement import settle_expired_option
    from app.option_formatting import parse_occ

    now = now_et or datetime.now(ZoneInfo("America/New_York"))
    underlying = {}
    for position in current_positions or []:
        if str(position.get("instrument_type") or "") in ("Call", "Put"):
            continue
        sym = str(position.get("symbol") or symbol or "").strip().upper()
        price = position.get("current_price")
        if price in (None, ""):
            try:
                qty = float(position.get("quantity") or 0)
                mv = float(position.get("market_value") or 0)
                price = mv / qty if abs(qty) > 1e-9 else None
            except (TypeError, ValueError, ZeroDivisionError):
                price = None
        try:
            if price not in (None, "") and sym:
                underlying[sym] = float(price)
        except (TypeError, ValueError):
            continue

    kept = []
    outcomes = []
    for position in current_positions or []:
        inst = str(position.get("instrument_type") or "")
        if inst not in ("Call", "Put"):
            kept.append(position)
            continue
        parsed = parse_occ(position.get("trade_symbol"))
        if not parsed:
            kept.append(position)
            continue
        try:
            yy = int(parsed["yy"])
            year = 2000 + yy if yy < 80 else 1900 + yy
            expiry = date(year, int(parsed["mm"]), int(parsed["dd"]))
        except (TypeError, ValueError):
            kept.append(position)
            continue
        try:
            qty = abs(float(position.get("quantity") or 0))
        except (TypeError, ValueError):
            qty = 0.0
        short = _position_is_short_option(position, trades)
        direction = "Sold" if short else "Bought"
        cash = _opening_cash_for_option(position, trades)
        signed = cash if short else -cash
        root = str(parsed.get("root") or symbol or "").strip().upper()
        close = underlying.get(str(position.get("symbol") or symbol or "").strip().upper())
        if close is None:
            close = underlying.get(root)
        broker_closed = _broker_closed_option(position, trades)
        settlement = settle_expired_option(
            root=root,
            option_type=parsed["cp"],
            direction=direction,
            strike=parsed["strike"],
            close=close,
            quantity=qty,
            net_cash_flow=signed,
            expiry=expiry,
            now_et=now,
            broker_closed=broker_closed,
        )
        if not settlement.settled and not broker_closed:
            kept.append(position)
            continue
        shares = 0.0
        for held in current_positions or []:
            if str(held.get("instrument_type") or "") in ("Call", "Put"):
                continue
            if str(held.get("symbol") or symbol or "").strip().upper() != root:
                continue
            try:
                shares += abs(float(held.get("quantity") or 0))
            except (TypeError, ValueError):
                pass
        if settlement.settled:
            close_type = settlement.close_type
            pnl = round(float(settlement.realized_pnl or 0), 2)
            close_date = settlement.close_date.isoformat() if settlement.close_date else expiry.isoformat()
        else:
            close_type = "Expired"
            pnl = round(signed, 2)
            close_date = expiry.isoformat()
        open_date = _option_fill_open_date(position, trades) or str(position.get("open_date") or "")[:10]
        outcome = {
            "trade_symbol": position.get("trade_symbol"),
            "strategy": (
                "Covered Call" if short and inst == "Call" and shares >= 100
                else inst
            ),
            "direction": direction,
            "close_type": close_type,
            "open_date": open_date,
            "close_date": close_date,
            "quantity": qty,
            "quantity_display": _format_share_qty(qty),
            "pnl": pnl,
            "premium_received": cash if short else 0.0,
            "premium_paid": 0.0 if short else cash,
            "type": "option",
            "tenant_id": position.get("tenant_id"),
            "account": position.get("account"),
            "account_display": position.get("account_display"),
            "is_winner": True if pnl > 0 else False if pnl < 0 else None,
            "raw_trades": [
                t for t in (trades or [])
                if _contract_key(t) == _contract_key(position)
            ],
        }
        cost, proceeds, _pnl = _option_leg_cost_proceeds({
            **outcome,
            "total_pnl": pnl,
        })
        outcome["cost"] = cost
        outcome["proceeds"] = proceeds
        outcome["return_pct"] = _option_return_pct(outcome, pnl)
        try:
            outcome["days_held"] = (
                pd.to_datetime(close_date) - pd.to_datetime(open_date)
            ).days if open_date and close_date else 0
        except Exception:
            outcome["days_held"] = 0
        outcomes.append(outcome)
    return kept, outcomes


def _filter_execution_review_to_leg(
    execution_df,
    *,
    leg_filter_active,
    leg_ranges,
    leg_predicate,
):
    """Keep execution-review claims inside the selected position leg."""
    if (
        execution_df is None
        or execution_df.empty
        or not leg_filter_active
        or not leg_ranges
        or not callable(leg_predicate)
        or "open_date" not in execution_df.columns
    ):
        return execution_df
    out = execution_df.copy()
    opened = pd.to_datetime(out["open_date"], errors="coerce").dt.date
    return out[
        opened.apply(lambda d: pd.notna(d) and leg_predicate(d))
    ].copy()


def _dedupe_trade_display_rows(trades_df):
    """Collapse DRIP clones and drop zero-qty echoes of a dividend.

    SnapTrade sometimes ships the same fractional reinvestment twice, and
    the DRIP join can fan one history row into two when two drip candidates
    share a quantity. A same-day ``other`` row with no shares and the same
    dollar amount as the dividend is the cash leg of that reinvestment,
    not a second event. Rows with shares, or an amount that does not match
    the dividend, stay.
    """
    if trades_df is None or trades_df.empty:
        return trades_df
    frame = trades_df.copy().reset_index(drop=True)
    if "action" not in frame.columns:
        return frame

    def _key_amount(value):
        try:
            if pd.isna(value):
                return None
            return round(float(value), 2)
        except (TypeError, ValueError):
            return None

    def _key_qty(value):
        try:
            if pd.isna(value):
                return None
            return round(float(value), 6)
        except (TypeError, ValueError):
            return None

    actions = frame["action"].astype(str)
    qtys = frame["quantity"].map(_key_qty) if "quantity" in frame.columns else pd.Series(0, index=frame.index)
    amts = frame["amount"].map(_key_amount) if "amount" in frame.columns else pd.Series(None, index=frame.index)
    dates = frame["trade_date"].astype(str) if "trade_date" in frame.columns else pd.Series("", index=frame.index)
    symbols = (
        frame["symbol"].astype(str) if "symbol" in frame.columns else pd.Series("", index=frame.index)
    )
    tenants = (
        frame["tenant_id"].astype(str) if "tenant_id" in frame.columns else pd.Series("", index=frame.index)
    )

    dividend_amounts = {}
    for idx in frame.index:
        if actions.at[idx] != "dividend":
            continue
        bucket = (tenants.at[idx], dates.at[idx][:10], symbols.at[idx].upper())
        amt = amts.at[idx]
        if amt is None:
            continue
        dividend_amounts.setdefault(bucket, set()).add(abs(amt))

    drop = set()
    seen_clones = set()
    for idx in frame.index:
        action = actions.at[idx]
        qty = qtys.at[idx]
        amt = amts.at[idx]
        qty_f = 0.0 if qty is None else qty
        bucket = (tenants.at[idx], dates.at[idx][:10], symbols.at[idx].upper())
        if action == "other" and abs(qty_f) < 1e-6 and amt is not None:
            if abs(amt) in dividend_amounts.get(bucket, ()):
                drop.add(idx)
                continue
        fractional_buy = action == "equity_buy" and 0 < abs(qty_f) < 1
        if action == "dividend_reinvest" or fractional_buy:
            clone = bucket + (action, qty, amt)
            if clone in seen_clones:
                drop.add(idx)
                continue
            seen_clones.add(clone)
    if not drop:
        return frame
    return frame.drop(index=list(drop)).reset_index(drop=True)


def _pin_strategy_open_unrealized_to_snapshot(strategy_rows, current_df):
    """Make an open equity strategy row use the same unrealized as the legs.

    ``int_equity_sessions`` used to subtract ``total_buy_cost − cost_basis``
    even when nothing was sold. That booked a phantom reduction (IYW Sara
    401k, Sep 2026: strategy/list $38,302.28 vs legs $38,363.73). The
    warehouse formula is gated on sells; this pin keeps the page on the
    snapshot number the hero and Position Legs already use, including
    before the next dbt build.

    Only a tenant with exactly one Open equity-bucket row is adjusted, and
    only by the non-option snapshot unrealized. Option strategies are left
    alone.
    """
    if not strategy_rows or current_df is None or getattr(current_df, "empty", True):
        return strategy_rows
    if "unrealized_pnl" not in current_df.columns:
        return strategy_rows
    snap = current_df
    if "instrument_type" in snap.columns:
        inst = snap["instrument_type"].astype(str)
        snap = snap[~inst.isin(["Call", "Put"])]
    by_tenant = {}
    for _, row in snap.iterrows():
        tid = str(row.get("tenant_id") or "").strip()
        acct = str(row.get("account") or "").strip()
        key = tid or acct
        if not key:
            continue
        by_tenant[key] = by_tenant.get(key, 0.0) + float(row.get("unrealized_pnl") or 0)

    groups = {}
    for row in strategy_rows:
        if str(row.get("status") or "") != "Open":
            continue
        if str(row.get("strategy") or "") not in _OPEN_EQUITY_STRATEGIES:
            continue
        tid = str(row.get("tenant_id") or "").strip()
        acct = str(row.get("account") or "").strip()
        key = tid or acct
        groups.setdefault(key, []).append(row)

    for key, rows in groups.items():
        if len(rows) != 1 or key not in by_tenant:
            continue
        row = rows[0]
        target = round(by_tenant[key], 2)
        current = round(float(row.get("unrealized_pnl") or 0), 2)
        delta = round(target - current, 2)
        if abs(delta) < 0.01:
            continue
        row["unrealized_pnl"] = target
        for field in ("total_pnl", "total_return"):
            if row.get(field) is None:
                continue
            row[field] = round(float(row.get(field) or 0) + delta, 2)
    return strategy_rows


def _unique_open_strategy_labels(strategy_rows):
    """One label per open strategy, in first-seen order.

    Strategy Breakdown is one row per account, so four Buy and Hold rows
    used to read "split across Buy and Hold, Buy and Hold, ...".
    """
    seen = []
    for row in strategy_rows or []:
        if str(row.get("status") or "") != "Open":
            continue
        name = str(row.get("strategy") or "").strip()
        if name and name not in seen:
            seen.append(name)
    return seen


def _story_realized_footer(breakdown_rows):
    """Closed P&L for the review footer, same figures as Breakdown by Type.

    Returns None when nothing has been realized, so an open-only position
    does not grow a row of zeros.
    """
    options = shares = dividends = 0.0
    share_label = "shares"
    seen = False
    for row in breakdown_rows or []:
        kind = row.get("type")
        realized = float(row.get("realized") or 0)
        if kind == "Options":
            options = realized
            seen = True
        elif kind in ("Equity", "Crypto"):
            shares = realized
            seen = True
            if kind == "Crypto":
                share_label = "crypto"
        elif kind == "Dividends":
            dividends = realized
    if not seen:
        return None
    if abs(options) < 0.005 and abs(shares) < 0.005 and abs(dividends) < 0.005:
        return None
    return {
        "options": round(options, 2),
        "shares": round(shares, 2),
        "share_label": share_label,
        "dividends": round(dividends, 2),
        "combined": round(options + shares + dividends, 2),
    }


def align_headline_kpis(kpis, breakdown_rows):
    """Make realized + unrealized + dividends equal the headline total.

    Breakdown-by-type is the ledger the page reconciles against. Dividends
    are their own row (cash, no mark) and must not also sit inside realized,
    or the three parts would overshoot the total. Each part is the same
    cents the hero prints, so the sum is the number next to them.
    """
    if not kpis or not breakdown_rows:
        return kpis
    realized = 0.0
    unrealized = 0.0
    dividends = 0.0
    for row in breakdown_rows:
        if str(row.get("type") or "") == "Dividends":
            dividends += float(row.get("total") or 0)
            continue
        realized += float(row.get("realized") or 0)
        if row.get("unrealized") is not None:
            unrealized += float(row.get("unrealized") or 0)
    kpis["realized_pnl"] = round(realized, 2)
    kpis["unrealized_pnl"] = round(unrealized, 2)
    kpis["dividend_income"] = round(dividends, 2)
    kpis["total_return"] = round(
        kpis["realized_pnl"] + kpis["unrealized_pnl"] + kpis["dividend_income"],
        2,
    )
    return kpis


def history_window_hint(connected_on, first_trade):
    """Label when the account was connected after the first fill.

    The shared banner on other pages always names the connect date. Here
    the hint only earns a line when that date is after trading started,
    so the record is missing the earlier fills.
    """
    if connected_on is None or not first_trade:
        return None
    try:
        first = date.fromisoformat(str(first_trade)[:10])
    except ValueError:
        return None
    connected = connected_on
    if isinstance(connected, datetime):
        connected = connected.date()
    if not isinstance(connected, date) or connected <= first:
        return None
    from app.wealth import _fmt_as_of
    return _fmt_as_of(connected)


def _breakdown_footer(breakdown_rows):
    """Realized, unrealized, and count for the Breakdown-by-Type total."""
    realized = 0.0
    unrealized = 0.0
    has_unrealized = False
    count = 0
    for row in breakdown_rows or []:
        realized += float(row.get("realized") or 0)
        if row.get("unrealized") is not None:
            unrealized += float(row.get("unrealized") or 0)
            has_unrealized = True
        count += int(row.get("count") or 0)
    return {
        "realized": round(realized, 2),
        "unrealized": round(unrealized, 2) if has_unrealized else None,
        "count": count,
    }


# ======================================================================
# Position Detail  (/position/<symbol>)
# ======================================================================

POSITION_SUMMARY_QUERY = """
    SELECT *
    FROM `ccwj-dbt.analytics.positions_summary`
    WHERE UPPER(TRIM(COALESCE(symbol, ''))) = UPPER(TRIM(@symbol))
    {tenant_filter}
    ORDER BY account, strategy
"""

POSITION_TRADES_QUERY = """
    SELECT
        h.account,
        h.tenant_id,
        h.underlying_symbol AS symbol,
        h.trade_date,
        -- Surface DRIPs as their own action so the Raw Transaction Log
        -- and trade-history aggregations can show "I didn't choose to
        -- buy this — Schwab reinvested my dividend" rather than a
        -- chaotic stream of tiny equity_buy fills. Detection lives
        -- in `int_drip_fills` (downstream of `stg_daily_prices` so
        -- stg_history stays out of the price-dependent build pass).
        CASE WHEN d.matched_ex_div_date IS NOT NULL
             THEN 'dividend_reinvest'
             ELSE h.action
        END AS action,
        h.action_raw,
        h.trade_symbol,
        h.instrument_type,
        h.description,
        h.quantity,
        h.price,
        h.fees,
        h.amount,
        h.option_expiry,
        h.option_strike,
        h.option_type,
        (d.matched_ex_div_date IS NOT NULL) AS is_dividend_reinvestment
    FROM `ccwj-dbt.analytics.stg_history` h
    LEFT JOIN `ccwj-dbt.analytics.int_drip_fills` d
        ON  (d.tenant_id IS NOT DISTINCT FROM h.tenant_id)
        AND d.account            = h.account
        AND (d.user_id IS NOT DISTINCT FROM h.user_id)
        AND d.trade_date         = h.trade_date
        AND d.underlying_symbol  = h.underlying_symbol
        AND UPPER(TRIM(COALESCE(d.underlying_symbol, ''))) = UPPER(TRIM(@symbol))
        AND ABS(COALESCE(h.quantity, 0) - COALESCE(d.quantity, 0)) < 1e-9
        -- Same share count is not enough: two drip candidates (or a
        -- real fractional buy) can share a quantity and fan one history
        -- row into duplicates. Amount keeps the match on the reinvestment.
        AND ABS(ABS(COALESCE(h.amount, 0)) - ABS(COALESCE(d.amount, 0))) < 0.02
    WHERE h.trade_date IS NOT NULL
      AND (
        UPPER(TRIM(COALESCE(h.underlying_symbol, ''))) = UPPER(TRIM(@symbol))
        OR UPPER(TRIM(SPLIT(COALESCE(h.trade_symbol, ''), ' ')[SAFE_OFFSET(0)])) = UPPER(TRIM(@symbol))
      )
    {tenant_filter}
    ORDER BY h.trade_date DESC
"""

POSITION_CURRENT_QUERY = """
    SELECT
        account,
        user_id,
        tenant_id,
        underlying_symbol AS symbol,
        instrument_type,
        trade_symbol,
        description,
        quantity,
        current_price,
        market_value,
        cost_basis,
        unrealized_pnl,
        unrealized_pnl_pct,
        -- option_expiry / option_strike / option_type are needed by the
        -- chart's live-today override so it can defensively drop any
        -- past-expiry option rows from open-MTM addition (the dbt layer
        -- already filters auto-closed contracts via
        -- int_enriched_current.option_contract_status, but selecting
        -- these columns also lets test fixtures and post-build readers
        -- run the same expiry mask). See _build_chart_from_daily_pnl
        -- and the OTM-at-expiry inference in int_option_contracts.
        option_expiry,
        option_strike,
        option_type,
        -- Realized wedge of a partially-closed OPEN option contract (0 for
        -- equity rows and fully-open options). Added to the Breakdown-by-Type
        -- options-realized so a partial close's booked P&L reconciles with the
        -- chart / Strategy Breakdown instead of tripping the invariant card.
        option_realized_pnl
    FROM `ccwj-dbt.analytics.int_enriched_current`
    WHERE UPPER(TRIM(COALESCE(underlying_symbol, ''))) = UPPER(TRIM(@symbol))
    {tenant_filter}
"""

POSITION_CLOSED_LEGS_QUERY = """
    SELECT
        sc.account,
        sc.tenant_id,
        sc.symbol,
        sc.strategy,
        sc.trade_symbol,
        sc.open_date,
        sc.close_date,
        sc.total_pnl,
        sc.status,
        oc.contracts_sold_to_open + oc.contracts_bought_to_open AS quantity,
        oc.premium_received,
        oc.premium_paid,
        oc.cost_to_close,
        oc.proceeds_from_close,
        oc.direction,
        oc.close_type,
        oc.days_in_trade,
        oc.option_expiry,
        oc.option_strike,
        oc.option_type
    FROM `ccwj-dbt.analytics.int_strategy_classification` sc
    JOIN `ccwj-dbt.analytics.int_option_contracts` oc
      ON (sc.tenant_id IS NOT DISTINCT FROM oc.tenant_id)
     AND sc.account = oc.account
     AND sc.trade_symbol = oc.trade_symbol
     AND sc.user_id IS NOT DISTINCT FROM oc.user_id
    WHERE sc.status = 'Closed'
      AND sc.trade_group_type = 'option_contract'
      AND UPPER(TRIM(COALESCE(sc.symbol, ''))) = UPPER(TRIM(@symbol))
    {sc_tenant_filter}
"""

POSITION_CLOSED_EQUITY_QUERY = """
    SELECT
        account,
        tenant_id,
        symbol,
        trade_symbol,
        session_id,
        open_date,
        close_date,
        quantity,
        sale_price_per_share,
        sell_proceeds,
        cost_basis,
        realized_pnl,
        description
    FROM `ccwj-dbt.analytics.int_closed_equity_legs`
    WHERE UPPER(TRIM(COALESCE(symbol, ''))) = UPPER(TRIM(@symbol))
    {tenant_filter}
"""

POSITION_LEGS_QUERY = """
    SELECT
        tenant_id,
        account,
        user_id,
        symbol,
        leg_id,
        leg_type,
        status,
        open_date,
        last_activity_date,
        equity_pnl,
        closed_options_pnl,
        open_options_pnl,
        combined_pnl,
        options_count,
        open_options_count,
        max_quantity_held,
        num_trades,
        options_only,
        display_leg_num,
        days_held
    FROM `ccwj-dbt.analytics.int_position_legs`
    WHERE UPPER(TRIM(COALESCE(symbol, ''))) = UPPER(TRIM(@symbol))
    {tenant_filter}
    ORDER BY account, tenant_id, display_leg_num
"""

# Distinct accounts (tenants) that have traded this symbol, scoped to the
# viewer's FULL owned tenant set — NOT the ?tenants= on/off subset. Powers
# the Position Detail account-toggle bar so a toggled-OFF account can still
# be turned back on (it must appear in the list even when it's filtered out
# of the main legs query). Isolation is still enforced (owned tenants only).
POSITION_ACCOUNTS_QUERY = """
    SELECT DISTINCT
        tenant_id,
        account
    FROM `ccwj-dbt.analytics.int_position_legs`
    WHERE UPPER(TRIM(COALESCE(symbol, ''))) = UPPER(TRIM(@symbol))
    {tenant_filter}
"""

# Lightweight per-(account,symbol) rollup for the position-detail tab strip.
# Reads `positions_summary` (the precomputed mart) so the tab strip lists
# every symbol the user has ever traded with one trip to BQ. We deliberately
# keep the projection minimal — the strip only needs total_return for the
# pill, num_trades for the title, and a single "Open if any leg open"
# status for the dot. SCOPED with `_account_sql_and` per
# `.cursor/rules/bigquery-tenant-isolation.mdc`; the resulting frame also
# passes through `_filter_df_by_accounts` in Python before serialization.
SYMBOL_TABS_QUERY = """
    SELECT
        account,
        tenant_id,
        symbol,
        SUM(COALESCE(total_return, 0)) AS total_return,
        SUM(COALESCE(num_individual_trades, 0)) AS num_trades,
        MAX(IF(LOWER(TRIM(COALESCE(status, ''))) = 'open', 1, 0)) AS has_open_leg,
        STRING_AGG(DISTINCT strategy, '|' ORDER BY strategy) AS strategies_pipe
    FROM `ccwj-dbt.analytics.positions_summary`
    WHERE symbol IS NOT NULL
      {tenant_filter}
    GROUP BY account, tenant_id, symbol
"""

# Win/Loss matrix cells are PRE-BUCKETED in dbt (mart_option_win_matrix).
# Flask no longer loops over raw contracts to build the DTE x strike grid;
# it just reshapes these aggregated cells into the template's nested dict.
# The mart already restricts to closed contracts with a known strike
# distance (the old ``status='Closed' AND strike_distance IS NOT NULL``).
POSITION_MATRIX_QUERY = """
    SELECT
        account,
        user_id,
        tenant_id,
        underlying_symbol,
        trade_symbol,
        strategy,
        dte_label,
        dte_order,
        strike_col,
        strike_order,
        trade_count,
        wins,
        sum_pnl
    FROM `ccwj-dbt.analytics.mart_option_win_matrix`
    WHERE UPPER(TRIM(COALESCE(underlying_symbol, ''))) = UPPER(TRIM(@symbol))
    {tenant_filter}
"""

# Next-earnings date for a single symbol. Symbol-level public market data
# (yfinance via scripts/refresh_earnings_calendar.py) — no account or
# user_id column in stg_earnings_calendar, so no tenant filter is needed
# or possible here. The page itself is already tenant-scoped via the
# other position queries above; this just decorates the hero with
# "next earnings in N days" context.
# No DATE_DIFF "days until" column ON PURPOSE: CURRENT_DATE() is UTC and
# rolls to tomorrow at 5pm PT / 8pm ET, so a SQL day count is off by one
# every US evening (plus query-cache staleness). The lower bound is padded a
# day for the same reason; Python computes days_until against the user's
# profile-timezone today and hides the pill once the date has passed.
POSITION_EARNINGS_QUERY = """
    SELECT
        next_earnings_date,
        earnings_window_start,
        earnings_window_end
    FROM `ccwj-dbt.analytics.stg_earnings_calendar`
    WHERE UPPER(TRIM(symbol)) = UPPER(TRIM(@symbol))
      AND next_earnings_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
    ORDER BY next_earnings_date
    LIMIT 1
"""

def _equity_raw_trades_for_partial_close_outcome(
    trades: list,
    *,
    trade_symbol: str,
    account: str,
    session_range,
    close_milestone,
):
    """``int_closed_equity_legs`` is one mart row PER partial sell inside a chapter.
    When attaching ``raw_trades`` for drill-down, include only fills chronological
    through this row's realization date — otherwise each partial shows the SAME
    full session history (duplicate Leg 1 + duplicate buy + later sells visible
    everywhere). JEPI bought 2000 sold 1000 twice was the canonical bug."""
    ts = str(trade_symbol or "").strip()
    acct_o = str(account or "").strip()

    def _row_date(tv):
        try:
            return pd.to_datetime(tv).date()
        except Exception:
            return None

    out = []
    for t in trades or []:
        if str(t.get("instrument_type") or "") != "Equity":
            continue
        if str(t.get("trade_symbol") or "").strip() != ts:
            continue
        if acct_o and str(t.get("account") or "").strip() != acct_o:
            continue
        td = _row_date(t.get("trade_date"))
        if td is None:
            continue
        if session_range and session_range[0]:
            end = session_range[1] or date.today()
            if not (session_range[0] <= td <= end):
                continue
        cm = _row_date(close_milestone) if close_milestone is not None else None
        if cm is not None and td > cm:
            continue
        out.append(t)
    return sorted(out, key=lambda r: str(r.get("trade_date") or ""))


def _merge_position_strategy_breakdown(
    symbol: str,
    summary_df: pd.DataFrame,
    closed_legs_df: pd.DataFrame,
    closed_equity_df: pd.DataFrame,
    strategy_components_df: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Return a strategy table that includes any (account, strategy) in closed legs/equity
    missing from positions_summary, so the breakdown matches the Position Legs / history.

    positions_summary is one row per (account, symbol, strategy); in edge cases a closed
    strategy can be absent from the mart while int_strategy_classification still has legs.
    """
    existing = set()
    if summary_df is not None and not summary_df.empty and "account" in summary_df.columns:
        for _, r in summary_df.iterrows():
            a = r.get("account")
            s = r.get("strategy")
            if a is None or (isinstance(s, float) and pd.isna(s)) or s is None:
                continue
            st = str(s).strip()
            if not st:
                continue
            existing.add((str(a).strip(), st))

    def _row_from_option_group(acct: str, strat: str, sub: pd.DataFrame) -> dict:
        total = float(sub["total_pnl"].sum()) if "total_pnl" in sub.columns else 0.0
        prem_r = float(sub["premium_received"].sum()) if "premium_received" in sub.columns else 0.0
        prem_p = float(sub["premium_paid"].sum()) if "premium_paid" in sub.columns else 0.0
        n = len(sub)
        wins = int((sub["total_pnl"] > 0).sum()) if "total_pnl" in sub.columns else 0
        losses = n - wins
        wr = wins / n if n else 0.0
        days_mean = 0.0
        if "days_in_trade" in sub.columns:
            days_mean = float(sub["days_in_trade"].fillna(0).mean() or 0.0)
        od = (
            sub["open_date"].dropna().min() if "open_date" in sub.columns else None
        )
        cd = (
            sub["close_date"].dropna().max() if "close_date" in sub.columns else None
        )
        avg_pnl = total / n if n else 0.0
        return {
            "account": acct,
            "symbol": symbol,
            "strategy": strat,
            "status": "Closed",
            "total_pnl": round(total, 2),
            "realized_pnl": round(total, 2),
            "unrealized_pnl": 0.0,
            "total_premium_received": round(prem_r, 2),
            "total_premium_paid": round(prem_p, 2),
            "num_trade_groups": n,
            "num_individual_trades": n,
            "num_winners": wins,
            "num_losers": losses,
            "win_rate": wr,
            "avg_pnl_per_trade": round(avg_pnl, 2),
            "avg_days_in_trade": round(days_mean, 1),
            "first_trade_date": od,
            "last_trade_date": cd,
            "total_dividend_income": 0.0,
            "dividend_count": 0,
            "total_return": round(total, 2),
        }

    def _row_from_equity_group(acct: str, lbl: str, sub: pd.DataFrame) -> dict:
        real = float(sub["realized_pnl"].sum()) if "realized_pnl" in sub.columns else 0.0
        n = len(sub)
        wins = int((sub["realized_pnl"] > 0).sum()) if "realized_pnl" in sub.columns else 0
        losses = n - wins
        wr = wins / n if n else 0.0
        od = sub["open_date"].dropna().min() if "open_date" in sub.columns else None
        cd = sub["close_date"].dropna().max() if "close_date" in sub.columns else None
        days_mean = 0.0
        for _, er in sub.iterrows():
            o = er.get("open_date")
            c = er.get("close_date")
            if pd.notna(o) and pd.notna(c):
                try:
                    days_mean += (pd.to_datetime(c) - pd.to_datetime(o)).days
                except Exception:
                    pass
        if n:
            days_mean = round(days_mean / n, 1)
        avg_pnl = real / n if n else 0.0
        return {
            "account": acct,
            "symbol": symbol,
            "strategy": lbl,
            "status": "Closed",
            "total_pnl": round(real, 2),
            "realized_pnl": round(real, 2),
            "unrealized_pnl": 0.0,
            "total_premium_received": 0.0,
            "total_premium_paid": 0.0,
            "num_trade_groups": n,
            "num_individual_trades": n,
            "num_winners": wins,
            "num_losers": losses,
            "win_rate": wr,
            "avg_pnl_per_trade": round(avg_pnl, 2),
            "avg_days_in_trade": days_mean,
            "first_trade_date": od,
            "last_trade_date": cd,
            "total_dividend_income": 0.0,
            "dividend_count": 0,
            "total_return": round(real, 2),
        }

    # Equity bucket: positions_summary's "Buy and Hold" row gets reclassified
    # to "Dividend" when dividend income > trade gain — and Coinbase / crypto
    # holdings come through as "Crypto". All three occupy the same
    # equity-strategy slot in the breakdown — only one of them can ever exist
    # for a given (account, symbol). Track which accounts already have one
    # so we don't synthesize a duplicate Buy-and-Hold row alongside a real
    # Dividend / Crypto row from the mart.
    EQUITY_BUCKET = ("Buy and Hold", "Dividend", "Crypto")
    equity_covered_accounts: set[str] = set()
    for acct_existing, strat_existing in existing:
        if strat_existing in EQUITY_BUCKET:
            equity_covered_accounts.add(acct_existing)

    extra: list[dict] = []

    def _acct_sum(df, acct, col):
        if df is None or getattr(df, "empty", True):
            return 0.0
        if "account" not in getattr(df, "columns", []) or col not in df.columns:
            return 0.0
        mask = df["account"].astype(str).str.strip() == acct
        return float(pd.to_numeric(df.loc[mask, col], errors="coerce").fillna(0).sum())

    if closed_legs_df is not None and not closed_legs_df.empty and "strategy" in closed_legs_df.columns:
        g = closed_legs_df.copy()
        g = g[g["strategy"].notna() & (g["strategy"].astype(str).str.strip() != "")]
        for (acct, strat), sub in g.groupby(
            [g["account"].astype(str), g["strategy"].astype(str)]
        ):
            acct, strat = str(acct).strip(), str(strat).strip()
            if (acct, strat) in existing:
                continue
            extra.append(_row_from_option_group(acct, strat, sub))
            existing.add((acct, strat))

    # NOTE: `closed_equity_df` is `int_closed_equity_legs`, whose `description`
    # column is the LEG TYPE ("Equity Sold" / "Cost Written Off"), NOT a strategy.
    # Promoting the description into the strategy breakdown was creating spurious
    # rows: a single Buy-and-Hold session would render as three rows in the
    # Strategy Breakdown table (Buy and Hold + Equity Sold + Cost Written Off),
    # each one looking like a separate strategy outcome. The Position Legs section
    # already surfaces individual sells/transfers — the strategy breakdown should
    # stick to one row per real (account, strategy) classification.
    #
    # The original intent was: if positions_summary lacks a row for a closed
    # equity session that is recorded in int_closed_equity_legs, synthesize a
    # "Buy and Hold"-shaped row so the table isn't blank. We preserve that
    # narrow fallback by labeling synthetic equity rows "Buy and Hold" rather
    # than borrowing the leg description.
    if closed_equity_df is not None and not closed_equity_df.empty and "account" in closed_equity_df.columns:
        g = closed_equity_df.copy()
        for acct, sub in g.groupby(g["account"].astype(str)):
            acct = str(acct).strip()
            # Skip if positions_summary already has any equity-bucket row for
            # this account (Buy and Hold or its Dividend reclassification).
            # Otherwise we'd render two rows for the same closed equity session
            # — one "Dividend" with $16k divs, one synthetic "Buy and Hold"
            # with $0 divs — and they'd look like separate strategies.
            if acct in equity_covered_accounts:
                continue
            # A covered call or wheel already books the stock inside that
            # strategy row. positions_summary's Covered Call total is
            # stock plus the call, so a second Buy and Hold row repeats
            # the stock (SMTC: $3,240.50 beside the $1,824.16 covered
            # call). Compare realized with realized: closed_equity_df only
            # contains realized stock sales, while total_pnl also contains
            # remaining stock and option marks on an open position.
            equity_pnl = (
                float(pd.to_numeric(sub["realized_pnl"], errors="coerce").fillna(0).sum())
                if "realized_pnl" in sub.columns else 0.0
            )
            # positions_summary.realized_pnl also includes the realized
            # wedge of a partially-closed option contract whose status is
            # still Open. closed_legs_df cannot see that row, so subtract
            # option realized P&L from the canonical classification stream
            # rather than only subtracting fully-closed option totals.
            option_realized = 0.0
            if (
                strategy_components_df is not None
                and not strategy_components_df.empty
                and "trade_group_type" in strategy_components_df.columns
            ):
                option_components = strategy_components_df[
                    strategy_components_df["trade_group_type"].astype(str)
                    == "option_contract"
                ]
                option_realized = _acct_sum(
                    option_components, acct, "realized_pnl"
                )
            else:
                # Deploy-gap fallback for frames built before the component
                # query projected the realized split.
                option_realized = _acct_sum(
                    closed_legs_df, acct, "total_pnl"
                )
            explained = (
                _acct_sum(summary_df, acct, "realized_pnl")
                - option_realized
            )
            if abs(explained - equity_pnl) <= 1.0:
                continue
            extra.append(_row_from_equity_group(acct, "Buy and Hold", sub))
            existing.add((acct, "Buy and Hold"))
            equity_covered_accounts.add(acct)

    if not extra:
        return summary_df if summary_df is not None else pd.DataFrame()

    extra_df = pd.DataFrame(extra)
    if summary_df is None or summary_df.empty:
        out = extra_df
    else:
        extra_df = extra_df.reindex(columns=list(summary_df.columns))
        # Drop all-NA columns from extra_df before concat to avoid pandas 2.x
        # FutureWarning about dtype-inferring through empty/all-NA columns.
        extra_df = extra_df.dropna(axis=1, how="all")
        out = pd.concat([summary_df, extra_df], ignore_index=True)

    if "status" in out.columns:
        _open = out["status"].astype(str).str.lower().eq("open")
        out = out.assign(_o=_open)
        if "total_return" in out.columns:
            out = out.sort_values(["_o", "total_return"], ascending=[False, False])
        else:
            out = out.sort_values("_o", ascending=False)
        out = out.drop(columns=["_o"])
    return out


def _fetch_int_strategy_classification_by_symbol(
    client, safe_symbol: str, tenant_ids
) -> pd.DataFrame:
    """User-scoped rows from int_strategy_classification for one symbol. Used when
    positions_summary is empty but we still need strategy breakdown (mart lag / path gaps).
    """
    if tenant_ids is not None and not tenant_ids:
        return pd.DataFrame()
    acct = _tenant_sql_and(tenant_ids)
    sql = f"""
    SELECT
        account, tenant_id, symbol, strategy, status, total_pnl, num_trades,
        realized_pnl, unrealized_pnl, trade_group_type, is_winner,
        premium_received, premium_paid, days_in_trade, open_date, close_date,
        trade_symbol
    FROM `ccwj-dbt.analytics.int_strategy_classification`
    WHERE UPPER(TRIM(COALESCE(symbol, ''))) = UPPER(TRIM(@symbol))
    {acct}
    """
    try:
        bound, cfg = bind_symbol(sql, safe_symbol)
        df = cached_query_df(
            client, bound, job_config=cfg, label="strategy_classification_fallback",
        )
    except Exception as exc:
        app.logger.exception(
            "int_strategy_classification by symbol failed for %s: %s", safe_symbol, exc
        )
        return pd.DataFrame()
    df = _df_normalize_account_column(df)
    return _filter_df_by_tenant_ids(df, tenant_ids)


def _fetch_closed_option_legs_from_classification(
    client, safe_symbol: str, tenant_ids
) -> pd.DataFrame:
    """Closed option contract rows from int_strategy_classification only (no join).

    POSITION_CLOSED_LEGS joins to int_option_contracts. When that join misses (drift,
    renames, or partial loads), the page loses all closed option history. This query
    matches the P&L in classification and is the same grain as the join: one row per
    closed option trade group.
    """
    if tenant_ids is not None and not tenant_ids:
        return pd.DataFrame()
    acct = _tenant_sql_and(tenant_ids, col="sc.tenant_id")
    sql = f"""
    SELECT
        sc.account,
        sc.tenant_id,
        sc.symbol,
        sc.strategy,
        sc.trade_symbol,
        sc.open_date,
        sc.close_date,
        sc.total_pnl,
        sc.status,
        CAST(COALESCE(sc.num_trades, 1) AS INT64) AS quantity,
        sc.premium_received,
        sc.premium_paid,
        CAST(NULL AS FLOAT64) AS cost_to_close,
        CAST(NULL AS FLOAT64) AS proceeds_from_close,
        sc.direction,
        sc.close_type,
        sc.days_in_trade
    FROM `ccwj-dbt.analytics.int_strategy_classification` sc
    WHERE sc.status = 'Closed'
      AND sc.trade_group_type = 'option_contract'
      AND UPPER(TRIM(COALESCE(sc.symbol, ''))) = UPPER(TRIM(@symbol))
    {acct}
    """
    try:
        bound, cfg = bind_symbol(sql, safe_symbol)
        df = cached_query_df(
            client, bound, job_config=cfg, label="closed_option_legs_fallback",
        )
    except Exception as exc:
        app.logger.exception(
            "closed option legs fallback (classification) failed for %s: %s",
            safe_symbol,
            exc,
        )
        return pd.DataFrame()
    df = _df_normalize_account_column(df)
    return _filter_df_by_tenant_ids(df, tenant_ids)


def _rollup_int_strategy_to_summary_shape(cdf: pd.DataFrame) -> pd.DataFrame:
    """Replicate the strategy_summary grain of positions_summary from raw classification rows."""
    if cdf is None or cdf.empty or "account" not in cdf.columns or "strategy" not in cdf.columns:
        return pd.DataFrame()
    cdf = cdf.copy()
    for c in (
        "total_pnl", "realized_pnl", "unrealized_pnl", "num_trades",
        "premium_received", "premium_paid", "days_in_trade",
    ):
        if c in cdf.columns:
            cdf[c] = pd.to_numeric(cdf[c], errors="coerce").fillna(0.0)
    if "is_winner" in cdf.columns:
        # NULL is neither. fillna(False) would book a rounded $0 close as a loss.
        cdf["_win"] = cdf["is_winner"].eq(True).fillna(False)
        cdf["_loss"] = cdf["is_winner"].eq(False).fillna(False)
    else:
        cdf["_win"] = False
        cdf["_loss"] = False
    if "status" in cdf.columns:
        cdf["_st"] = cdf["status"].astype(str).str.strip().str.lower()
    else:
        cdf["_st"] = "unknown"
    if "symbol" not in cdf.columns:
        return pd.DataFrame()
    out = []
    for (acct, sym, strat), sub in cdf.groupby(
        [cdf["account"].astype(str), cdf["symbol"].astype(str), cdf["strategy"].astype(str)]
    ):
        ssub = sub.copy()
        is_open = ssub["_st"].eq("open")
        n_closed = int((~is_open).sum())
        if {"realized_pnl", "unrealized_pnl"}.issubset(ssub.columns):
            # Classification already owns this split, including realized P&L
            # from a partial close whose contract remains Open.
            c_real = float(ssub["realized_pnl"].sum())
            c_unrl = float(ssub["unrealized_pnl"].sum())
        else:
            c_real = (
                float(ssub.loc[~is_open, "total_pnl"].sum())
                if n_closed else 0.0
            )
            c_unrl = (
                float(ssub.loc[is_open, "total_pnl"].sum())
                if is_open.any() else 0.0
            )
        tot = float(ssub["total_pnl"].sum())
        pcr = float(ssub["premium_received"].sum()) if "premium_received" in ssub else 0.0
        ppd = float(ssub["premium_paid"].sum()) if "premium_paid" in ssub else 0.0
        n_groups = len(ssub)
        n_indiv = int(ssub["num_trades"].sum()) if "num_trades" in ssub else n_groups
        closed_mask = ~is_open
        n_w = int((closed_mask & ssub["_win"]).sum())
        n_l = int((closed_mask & ssub["_loss"]).sum())
        win_rate = n_w / (n_w + n_l) if (n_w + n_l) else 0.0
        avg_p = c_real / n_closed if n_closed else 0.0
        avg_d = 0.0
        if "days_in_trade" in ssub.columns:
            avg_d = float(ssub["days_in_trade"].fillna(0).mean() or 0.0)
        ftd, ltd = None, None
        if "open_date" in ssub.columns:
            ftd = ssub["open_date"].min()
        if "close_date" in ssub.columns:
            ltd = ssub["close_date"].max()
        row_status = "Open" if is_open.any() else "Closed"
        out.append(
            {
                "account": str(acct).strip(),
                "symbol": str(sym).strip(),
                "strategy": str(strat).strip(),
                "status": row_status,
                "total_pnl": round(tot, 2),
                "realized_pnl": round(c_real, 2),
                "unrealized_pnl": round(c_unrl, 2),
                "total_premium_received": round(pcr, 2),
                "total_premium_paid": round(ppd, 2),
                "num_trade_groups": n_groups,
                "num_individual_trades": n_indiv,
                "num_winners": n_w,
                "num_losers": n_l,
                "win_rate": win_rate,
                "avg_pnl_per_trade": round(avg_p, 2),
                "avg_days_in_trade": round(avg_d, 1) if avg_d else 0.0,
                "first_trade_date": ftd,
                "last_trade_date": ltd,
                "total_dividend_income": 0.0,
                "dividend_count": 0,
                "total_return": round(tot, 2),
            }
        )
    return pd.DataFrame(out) if out else pd.DataFrame()


def _supplement_summary_with_rolled(
    summary_df: pd.DataFrame, rolled_df: pd.DataFrame
) -> pd.DataFrame:
    """Return summary_df with rows from rolled_df whose (account, strategy) are
    missing. Keeps the mart as source of truth when it has the pair; fills gaps
    from int_strategy_classification so closed history shows up even when the
    mart lags (common right after a sync/CSV seed write, before dbt rebuilds).

    **Equity slot (Buy and Hold / Dividend):** ``positions_summary`` renames a
    top dividend-ranking ``Buy and Hold`` row to strategy label ``Dividend``
    post-aggregation — but rolled rows from ``int_strategy_classification``
    always say ``Buy and Hold``. Supplements previously keyed only on
    ``(account, strategy)``, so they'd add a second equity row with the realized
    P&L while the mart row already folded trade + dividends. That summed to
    ~trade_return + dividends + trade_return in the Strategy Breakdown and
    tripped the reconciliation invariant ($4,312 = exactly the double-count).
    Skip rolling in ``Buy and Hold`` when this account × symbol already has
    *either* label from the mart.
    """
    if rolled_df is None or rolled_df.empty:
        return summary_df if summary_df is not None else pd.DataFrame()
    if summary_df is None or summary_df.empty:
        return rolled_df
    # ``Crypto`` joins the equity-strategy slot for the same reason
    # ``Dividend`` does: it's the rename ``positions_summary`` applies
    # to a ``Buy and Hold`` row whose symbol is on the crypto whitelist
    # (Coinbase via SnapTrade). Without it, a rolled ``Buy and Hold``
    # from ``int_strategy_classification`` (which already says
    # ``Crypto`` for crypto symbols) would supplement on top of the
    # mart's ``Crypto`` row and double-count the realized P&L for
    # BTC / ETH / etc.
    _EQUITY_STRAT_SLOT = frozenset({"Buy and Hold", "Dividend", "Crypto"})
    existing: set[tuple[str, str]] = set()
    equity_slot_covered: set[tuple[str, str]] = set()
    for _, r in summary_df.iterrows():
        a = r.get("account")
        s = r.get("strategy")
        sym = (
            str(r.get("symbol") or "").strip()
            if r.get("symbol") is not None
            else ""
        )
        if a is None or s is None or (isinstance(s, float) and pd.isna(s)):
            continue
        st = str(s).strip()
        if not st:
            continue
        ac = str(a).strip()
        existing.add((ac, st))
        if sym and st in _EQUITY_STRAT_SLOT:
            equity_slot_covered.add((ac, sym))
    mask = []
    for _, r in rolled_df.iterrows():
        a = str(r.get("account") or "").strip()
        s = str(r.get("strategy") or "").strip()
        sym = (
            str(r.get("symbol") or "").strip()
            if r.get("symbol") is not None
            else ""
        )
        if not a or not s:
            mask.append(False)
            continue
        if (a, s) in existing:
            mask.append(False)
            continue
        # Mart already occupies the lone equity-slot row for this symbol.
        if s in _EQUITY_STRAT_SLOT and sym and (a, sym) in equity_slot_covered:
            mask.append(False)
            continue
        mask.append(True)
    add = rolled_df[mask] if mask else rolled_df.iloc[0:0]
    if add.empty:
        return summary_df
    add = add.reindex(columns=list(summary_df.columns))
    add = add.dropna(axis=1, how="all")
    return pd.concat([summary_df, add], ignore_index=True)


def _synthetic_open_strategy_from_current(current_df: pd.DataFrame) -> pd.DataFrame:
    """When there is a live snapshot in int_enriched_current but no mart / classification rows
    (only unrealized in positions_summary or empty), show one Open row so Strategy Breakdown is not empty.
    """
    if current_df is None or current_df.empty:
        return pd.DataFrame()
    from app.upload import holding_is_crypto
    rows = []
    for _, r in current_df.iterrows():
        acct = str(r.get("account", "") or "").strip()
        it = str(r.get("instrument_type", "") or "")
        sym = str(r.get("symbol", "") or "").strip()
        if it == "Call":
            lab = "Long Call"
        elif it == "Put":
            lab = "Long Put"
        elif it == "Equity":
            # Equity rows for real crypto (Coinbase BTC) get the Crypto
            # label. Colliding tickers (SNX, SEI) stay Buy and Hold unless
            # the broker type and description name the token.
            lab = "Crypto" if holding_is_crypto(
                sym,
                str(r.get("security_type") or r.get("security_type_raw") or ""),
                str(r.get("description") or ""),
            ) else "Buy and Hold"
        else:
            lab = "Open"
        u = float(r.get("unrealized_pnl") or 0)
        rows.append(
            {
                "account": acct,
                "symbol": sym,
                "strategy": lab,
                "status": "Open",
                "total_pnl": round(u, 2),
                "realized_pnl": 0.0,
                "unrealized_pnl": round(u, 2),
                "total_premium_received": 0.0,
                "total_premium_paid": 0.0,
                "num_trade_groups": 1,
                "num_individual_trades": 0,
                "num_winners": 0,
                "num_losers": 0,
                "win_rate": 0.0,
                "avg_pnl_per_trade": 0.0,
                "avg_days_in_trade": 0.0,
                "first_trade_date": None,
                "last_trade_date": None,
                "total_dividend_income": 0.0,
                "dividend_count": 0,
                "total_return": round(u, 2),
            }
        )
    if not rows:
        return pd.DataFrame()
    return pd.DataFrame(rows)


def _compute_breakdown_by_type(
    *,
    client,
    safe_symbol: str,
    tenant_scope,
    closed_equity_df: pd.DataFrame,
    closed_legs_df: pd.DataFrame,
    current_df: pd.DataFrame,
    leg_predicate,
    dividends_df: pd.DataFrame = None,
):
    """Build the Equity / Options / Dividends rollup the position page renders
    above Strategy Breakdown.

    All P&L source frames passed in here are already leg-filtered by the
    caller (closed_legs_df, closed_equity_df by date overlap; current_df is
    cleared in position_detail() when no selected leg is Open). For dividends we
    have to do the leg-scope here because there is no per-row dividend
    frame upstream — int_dividend_events is queried directly and filtered
    by ``trade_date`` against ``leg_predicate``.

    leg_predicate: callable(date) -> bool when leg-filtered, else None.
    When None, every dividend event for the symbol counts.

    Returns a list of dict rows ready for Jinja:
        type, total, realized, unrealized, count, count_label, count_open
    Empty list when there is no activity at all (page won't render the card).

    Crypto positions (``safe_symbol`` on the ``CRYPTO_SYMBOLS`` whitelist
    — Coinbase via SnapTrade today) emit a ``Crypto`` row in place of the
    Equity row and suppress the Dividends row. The mechanics of crypto
    holdings on this product are identical to a long equity sit-and-hold
    (buy → hold → sell, no options, no ex-div) so the math is the same;
    relabeling preserves the asset-class signal in the UI. See
    ``app.upload.CRYPTO_SYMBOLS`` and ``stg_crypto_symbols`` for the
    source of truth.

    Numbers should sum to the page-level kpis['total_return'] within
    rounding (positions_summary uses rounded P&L per strategy; the mart's
    open_options unrealized has full precision).
    """
    from app.upload import symbol_defaults_to_crypto
    is_crypto = symbol_defaults_to_crypto(safe_symbol)
    eq_realized = 0.0
    eq_unrealized = 0.0
    eq_session_count = 0
    eq_open_count = 0
    if closed_equity_df is not None and not closed_equity_df.empty:
        if "realized_pnl" in closed_equity_df.columns:
            eq_realized = float(
                pd.to_numeric(closed_equity_df["realized_pnl"], errors="coerce")
                .fillna(0)
                .sum()
            )
        # int_closed_equity_legs has one row per *closure event* (each sell
        # in a session), not per session. Count distinct session_ids so the
        # UI says "1 session" when a trader sold their PLTR position over
        # three trips, not "3 sessions".
        if "session_id" in closed_equity_df.columns:
            eq_session_count += int(
                closed_equity_df[["account", "session_id"]].drop_duplicates().shape[0]
            )
        else:
            eq_session_count += len(closed_equity_df)
    if current_df is not None and not current_df.empty and "instrument_type" in current_df.columns:
        eq_open = current_df[current_df["instrument_type"] == "Equity"]
        if not eq_open.empty and "unrealized_pnl" in eq_open.columns:
            eq_unrealized = float(
                pd.to_numeric(eq_open["unrealized_pnl"], errors="coerce")
                .fillna(0)
                .sum()
            )
            eq_session_count += len(eq_open)
            eq_open_count += len(eq_open)

    opt_realized = 0.0
    opt_unrealized = 0.0
    opt_count = 0
    opt_open_count = 0
    if closed_legs_df is not None and not closed_legs_df.empty and "total_pnl" in closed_legs_df.columns:
        opt_realized = float(
            pd.to_numeric(closed_legs_df["total_pnl"], errors="coerce")
            .fillna(0)
            .sum()
        )
        opt_count += len(closed_legs_df)
    if current_df is not None and not current_df.empty and "instrument_type" in current_df.columns:
        opt_open = current_df[current_df["instrument_type"].isin(["Call", "Put"])]
        if not opt_open.empty and "unrealized_pnl" in opt_open.columns:
            opt_unrealized = float(
                pd.to_numeric(opt_open["unrealized_pnl"], errors="coerce")
                .fillna(0)
                .sum()
            )
            opt_count += len(opt_open)
            opt_open_count += len(opt_open)
            # Partial-close realized wedge: a contract that's still Open
            # (some sold, some held) has already-booked realized P&L that
            # lives on int_enriched_current.option_realized_pnl — NOT in
            # closed_legs_df (status='Closed' only) nor in unrealized_pnl
            # (the open remainder's MTM). Add it so the Options row totals
            # realized_on_closed + unrealized_on_open and the breakdown
            # reconciles with the chart / Strategy Breakdown (CRWV Aug 2026:
            # +$10,736 realized on 10 sold + $20,465 unrealized on 15 held).
            if "option_realized_pnl" in opt_open.columns:
                opt_realized += float(
                    pd.to_numeric(opt_open["option_realized_pnl"], errors="coerce")
                    .fillna(0)
                    .sum()
                )

    div_total = 0.0
    div_count = 0
    # Admin (`tenant_scope is None`) must run the query. The unscoped
    # predicate drops known Alpaca Paper tenants and otherwise returns
    # every real tenant — same precedent as the rest of the position page.
    # A paper-id lookup miss leaves the filter empty so the admin still
    # sees the book.
    # Pre-fix the `is not None` guard short-circuited admin browsers and
    # `breakdown_rows.Dividends.total = 0` then OVERRODE the correctly-
    # computed Hero `dividend_income` (line ~3216 sync block) with $0,
    # producing the May 2026 JEPI bug: $0 dividends in Hero / Breakdown-
    # by-Type while Strategy Breakdown showed $77,780 (the same data).
    # Empty list `[]` (logged-in user with zero linked accounts) still
    # short-circuits — that's the correct "no data to show" path.
    #
    # Crypto holdings don't pay dividends in our pipeline (no ex-div
    # calendar from yfinance, no broker dividend rows for BTC/ETH/etc.).
    # Skip the query entirely so the breakdown card doesn't render a
    # noisy ``$0 dividends`` row for every crypto position page. If
    # staking yield ever lands as a dividend event we'll revisit.
    if is_crypto:
        pass
    elif tenant_scope is None or len(tenant_scope) > 0:
        try:
            # Prefer the frame fetched in the position_detail parallel batch
            # (one wave instead of a serial ~1-2s BQ round trip here). Fall
            # back to a direct query for any other caller / when not provided.
            if dividends_df is not None:
                div_df = dividends_df
            else:
                tenant_filter = _tenant_sql_and(tenant_scope)
                div_sql, div_cfg = bind_symbol(
                    POSITION_DIVIDENDS_QUERY.format(tenant_filter=tenant_filter),
                    safe_symbol,
                )
                div_df = cached_query_df(
                    client, div_sql, job_config=div_cfg, label="position_dividends",
                )
            # Belt-and-suspenders tenancy guard. The SQL is already user_id +
            # account scoped via _account_sql_and, but the BQ-tenant rule
            # requires a Python filter on every BQ result before any
            # re-aggregation. See .cursor/rules/bigquery-tenant-isolation.mdc.
            div_df = _filter_df_by_tenant_ids(div_df, tenant_scope)
            if not div_df.empty:
                if leg_predicate is not None and "trade_date" in div_df.columns:
                    div_df = div_df.copy()
                    div_df["_d"] = pd.to_datetime(div_df["trade_date"]).dt.date
                    div_df = div_df[div_df["_d"].apply(leg_predicate)]
                if not div_df.empty and "amount" in div_df.columns:
                    div_total = float(
                        pd.to_numeric(div_df["amount"], errors="coerce")
                        .fillna(0)
                        .sum()
                    )
                    div_count = len(div_df)
        except Exception as exc:
            # Dividends are a nice-to-have on the breakdown; if int_dividend_events
            # is unavailable or schema-drifted, log and show a 0 row rather than
            # crashing the whole position page.
            app.logger.exception(
                "breakdown by-type dividends fetch failed for %s: %s", safe_symbol, exc
            )

    eq_total = eq_realized + eq_unrealized
    opt_total = opt_realized + opt_unrealized

    if (
        eq_session_count == 0
        and opt_count == 0
        and div_count == 0
    ):
        return []

    equity_or_crypto_row = {
        # Relabel the equity row as Crypto for crypto positions. The
        # underlying math is identical (sessions / realized / unrealized
        # all come from the same int_equity_sessions →
        # int_closed_equity_legs path); only the row label changes so
        # the user sees their BTC / ETH / USDC bucketed by asset class
        # instead of fused into "Equity" alongside their VOO and JEPI.
        "type": "Crypto" if is_crypto else "Equity",
        "total": round(eq_total, 2),
        "realized": round(eq_realized, 2),
        "unrealized": round(eq_unrealized, 2),
        "count": eq_session_count,
        "count_label": (
            ("holding" if eq_session_count == 1 else "holdings")
            if is_crypto
            else ("session" if eq_session_count == 1 else "sessions")
        ),
        "count_open": eq_open_count,
    }
    rows = [
        equity_or_crypto_row,
        {
            "type": "Options",
            "total": round(opt_total, 2),
            "realized": round(opt_realized, 2),
            "unrealized": round(opt_unrealized, 2),
            "count": opt_count,
            "count_label": "contract" if opt_count == 1 else "contracts",
            "count_open": opt_open_count,
        },
    ]
    if not is_crypto:
        # Suppress the Dividends row for crypto — we never query for it
        # above (no ex-div feed) and rendering ``$0 dividends`` would
        # be noisy on every BTC / ETH page.
        rows.append({
            "type": "Dividends",
            "total": round(div_total, 2),
            "realized": round(div_total, 2),
            # Dividends are realized cash income — no mark-to-market component,
            # so leave a sentinel the template can render as an em-dash.
            "unrealized": None,
            "count": div_count,
            "count_label": "event" if div_count == 1 else "events",
            "count_open": 0,
        })
    return rows


def _realized_pnl_from_closed_frames(
    closed_legs_df: pd.DataFrame,
    closed_equity_df: pd.DataFrame,
    current_df: pd.DataFrame | None = None,
) -> float:
    """Sum realized P&L, including closed portions of still-open options."""
    r = 0.0
    if (
        closed_legs_df is not None
        and not closed_legs_df.empty
        and "total_pnl" in closed_legs_df.columns
    ):
        r += float(closed_legs_df["total_pnl"].sum())
    if (
        closed_equity_df is not None
        and not closed_equity_df.empty
        and "realized_pnl" in closed_equity_df.columns
    ):
        r += float(closed_equity_df["realized_pnl"].sum())
    if (
        current_df is not None
        and not current_df.empty
        and "option_realized_pnl" in current_df.columns
    ):
        option_rows = current_df
        if "instrument_type" in option_rows.columns:
            option_rows = option_rows[
                option_rows["instrument_type"].isin(["Call", "Put"])
            ]
        r += float(
            pd.to_numeric(
                option_rows["option_realized_pnl"], errors="coerce"
            ).fillna(0).sum()
        )
    return r


def _premium_totals_from_closed_options(closed_legs_df: pd.DataFrame) -> tuple:
    if closed_legs_df is None or closed_legs_df.empty:
        return 0.0, 0.0
    pr = (
        float(closed_legs_df["premium_received"].sum())
        if "premium_received" in closed_legs_df.columns
        else 0.0
    )
    pp = (
        float(closed_legs_df["premium_paid"].sum())
        if "premium_paid" in closed_legs_df.columns
        else 0.0
    )
    return pr, pp


# Pre-aggregated daily P&L data for chart rendering (single symbol)
# Per-symbol dividend events for the Breakdown-by-Type card. Extracted to a
# module constant (was inlined inside _compute_breakdown_by_type) so the
# position_detail route can fetch it in the SAME parallel _bq_parallel wave
# as everything else instead of paying a separate ~1-2s BigQuery job round
# trip serially after the batch. _compute_breakdown_by_type still owns the
# tenant + leg filtering of the returned frame.
POSITION_DIVIDENDS_QUERY = """
    SELECT account, tenant_id, user_id, symbol, trade_date, amount
    FROM `ccwj-dbt.analytics.int_dividend_events`
    WHERE UPPER(TRIM(COALESCE(symbol, ''))) = UPPER(TRIM(@symbol))
    {tenant_filter}
"""

# Synthesized opening balances (int_opening_balances): positions whose buys
# predate the imported broker history window. Powers the "history starts
# here" disclosure banner — the share quantity is provable arithmetic, but
# the opening COST is estimated (price_source says how), so the page must
# say so and offer the CSV-upload path to fill the gap with real fills.
POSITION_OPENING_BALANCES_QUERY = """
    SELECT account, tenant_id, user_id, symbol, opening_date,
           first_trade_date, opening_qty, price_source, est_amount
    FROM `ccwj-dbt.analytics.int_opening_balances`
    WHERE UPPER(TRIM(COALESCE(symbol, ''))) = UPPER(TRIM(@symbol))
    {tenant_filter}
"""

# Symbol-grain public market data (same class as POSITION_EARNINGS_QUERY):
# no tenant column exists and none is needed — a split applies identically
# to every holder. Do NOT run the result through _filter_df_by_tenant_ids
# (it would fail-closed to empty for non-admins).
POSITION_SPLITS_QUERY = """
    SELECT symbol, split_date, split_ratio
    FROM `ccwj-dbt.analytics.stg_split_events`
    WHERE UPPER(TRIM(COALESCE(symbol, ''))) = UPPER(TRIM(@symbol))
    ORDER BY split_date
"""


# ── Position story mode ──────────────────────────────────────────────────
# Plain-English narrative of the position ("Story" card) plus event markers
# overlaid on the cumulative P&L chart. The engine lives in
# app/position_story.py: semantic maneuver detection (rolls, wheels,
# covered calls, assignments, kept premium) + interludes narrated from the
# daily-mark chart series. Built entirely from frames the page already
# fetches — no extra queries.
from app.position_story import (  # noqa: E402
    attach_realized_pnl,
    build_position_story,
    close_pnl_by_day,
    compose_story_summary,
    story_header,
)
from app.covered_call_runs import build_covered_call_runs  # noqa: E402
from app.execution_quality import (  # noqa: E402
    POSITION_EXECUTION_QUERY,
    exit_notes as _execution_exit_notes,
    symbol_execution_callout as _symbol_execution_callout,
)
from app.held_chart import (  # noqa: E402
    build_held_charts,
    expand_held_round_trips,
    fetch_held_series,
    held_page_summary,
    peek_held_summary,
    stamp_held_column,
)


def _position_sql(sql, symbol, **fmt):
    """Format tenant clauses, then bind ``@symbol`` when the text uses it."""
    rendered = sql.format(**fmt) if fmt else sql
    if "@symbol" in rendered:
        return bind_symbol(rendered, symbol)
    return rendered


# Existence check. An unknown ticker stops after these three reads.
_POSITION_PROBE_KEYS = ("summary", "trades", "current")


def position_detail_query_batch(symbol, tenant_scope, all_owned_scope):
    """The tenant-scoped Position Detail parallel batch.

    Shared by the view and the cache warmer so warmed keys match a request.
    ``symbol`` is the canonical uppercase ticker. Queries that filter on it
    carry ``@symbol`` as a query parameter — the value is not interpolated.
    Values are either a SQL string or ``(sql, job_config)``.
    """
    from app.upload import symbol_defaults_to_crypto

    _pos_acct = _tenant_sql_and(tenant_scope)
    _pos_all_acct = _tenant_sql_and(all_owned_scope)
    _pos_sc_acct = _tenant_sql_and(tenant_scope, col="sc.tenant_id")
    _pos_h_acct = _tenant_sql_and(tenant_scope, col="h.tenant_id")
    queries = {
        "summary": _position_sql(
            POSITION_SUMMARY_QUERY, symbol, tenant_filter=_pos_acct
        ),
        "trades": _position_sql(
            POSITION_TRADES_QUERY, symbol, tenant_filter=_pos_h_acct
        ),
        "current": _position_sql(
            POSITION_CURRENT_QUERY, symbol, tenant_filter=_pos_acct
        ),
        "closed_legs": _position_sql(
            POSITION_CLOSED_LEGS_QUERY, symbol, sc_tenant_filter=_pos_sc_acct
        ),
        "closed_equity": _position_sql(
            POSITION_CLOSED_EQUITY_QUERY, symbol, tenant_filter=_pos_acct
        ),
        "matrix": _position_sql(
            POSITION_MATRIX_QUERY, symbol, tenant_filter=_pos_acct
        ),
        "legs": _position_sql(
            POSITION_LEGS_QUERY, symbol, tenant_filter=_pos_acct
        ),
        "accounts_all": _position_sql(
            POSITION_ACCOUNTS_QUERY, symbol, tenant_filter=_pos_all_acct
        ),
        "tabs": _position_sql(SYMBOL_TABS_QUERY, symbol, tenant_filter=_pos_acct),
        "earnings": _position_sql(POSITION_EARNINGS_QUERY, symbol),
        "chart": _position_sql(
            CHART_DATA_QUERY, symbol, tenant_filter=_pos_acct
        ),
        "splits": _position_sql(POSITION_SPLITS_QUERY, symbol),
        "execution": _position_sql(
            POSITION_EXECUTION_QUERY, symbol, tenant_filter=_pos_acct
        ),
        "opening": _position_sql(
            POSITION_OPENING_BALANCES_QUERY, symbol, tenant_filter=_pos_acct
        ),
        # Underlying closes and option marks are NOT in this batch.
        # fetch_held_series loads them on their own and swallows errors
        # so a bad marks/price query cannot blank this page.
    }
    if not symbol_defaults_to_crypto(symbol):
        queries["dividends"] = _position_sql(
            POSITION_DIVIDENDS_QUERY, symbol, tenant_filter=_pos_acct
        )
    return queries


def unique_open_strategy_names(strategy_rows):
    """Open strategy labels, one each.

    Strategy rows are per account. Four accounts in Buy and Hold used to
    read "Buy and Hold, Buy and Hold, Buy and Hold, Buy and Hold".
    """
    names = []
    seen = set()
    for row in strategy_rows or []:
        if str((row or {}).get("status") or "") != "Open":
            continue
        name = str(row.get("strategy") or "").strip()
        if not name or name in seen:
            continue
        seen.add(name)
        names.append(name)
    return names


def attach_open_leg_dates(current_positions, sessions_list):
    """Fill Opened / Days on open position-leg rows from the session.

    ``int_enriched_current`` has no open date. The matching open session
    in ``int_position_legs`` already carries ``open_date`` and ``days_held``.
    Closed stays blank — the position is still open.
    """
    sessions = list(sessions_list or [])
    for p in current_positions or []:
        tid = str(p.get("tenant_id") or "")
        leg = p.get("leg_num")
        candidates = []
        for s in sessions:
            if leg is not None and s.get("display_leg") != leg:
                continue
            s_tid = str(s.get("tenant_id") or "")
            if tid and s_tid and s_tid != tid:
                continue
            candidates.append(s)
        opens = [
            s for s in candidates
            if str(s.get("status") or "").strip().lower() == "open"
        ]
        sess = opens[-1] if opens else (candidates[-1] if candidates else None)
        if not sess:
            p["open_date"] = ""
            p["close_date"] = ""
            p["days_held"] = None
            continue
        od = str(sess.get("open_date") or "")[:10]
        p["open_date"] = od
        status = str(sess.get("status") or "").strip().lower()
        if status == "open":
            p["close_date"] = ""
        else:
            p["close_date"] = str(sess.get("last_trade_date") or "")[:10]
        try:
            p["days_held"] = int(sess.get("days_held"))
        except (TypeError, ValueError):
            p["days_held"] = None
    return current_positions


def collapse_raw_trade_log(trades):
    """Drop display-duplicate rows in the raw transaction log.

    Two kinds show up on the same day for one coupon:

    * an identical DRIP buy written twice (same tenant, date, qty, amount)
    * an ``other`` cash line (qty ~ 0) beside a ``dividend`` of the same
      dollars — an unmapped broker label for the coupon that is already
      on the dividend row

    Distinct fills (different qty, amount, or description) stay.
    """
    if not trades:
        return []

    def _num(v, default=0.0):
        try:
            if v is None or (isinstance(v, float) and pd.isna(v)):
                return default
            return float(v)
        except (TypeError, ValueError):
            return default

    def _date(v):
        return str(v or "")[:10]

    def _action(row):
        if row.get("is_dividend_reinvestment"):
            return "dividend_reinvest"
        return str(row.get("action") or "").strip().lower()

    kept = []
    seen = set()
    for row in trades:
        qty = _num(row.get("quantity"))
        amt = round(_num(row.get("amount")), 2)
        key = (
            str(row.get("tenant_id") or ""),
            _date(row.get("trade_date")),
            _action(row),
            str(row.get("symbol") or row.get("trade_symbol") or "").strip().upper(),
            round(qty, 4),
            amt,
            " ".join(str(row.get("description") or "").split()).lower(),
        )
        if key in seen:
            continue
        seen.add(key)
        kept.append(row)

    dividend_amounts = set()
    for row in kept:
        if _action(row) != "dividend":
            continue
        dividend_amounts.add((
            str(row.get("tenant_id") or ""),
            _date(row.get("trade_date")),
            str(row.get("symbol") or "").strip().upper(),
            round(_num(row.get("amount")), 2),
        ))
    if not dividend_amounts:
        return kept

    out = []
    for row in kept:
        if _action(row) == "other" and abs(_num(row.get("quantity"))) < 1e-6:
            sig = (
                str(row.get("tenant_id") or ""),
                _date(row.get("trade_date")),
                str(row.get("symbol") or "").strip().upper(),
                round(_num(row.get("amount")), 2),
            )
            if sig in dividend_amounts:
                continue
        out.append(row)
    return out


_SHARE_VIEW_STRATEGIES = frozenset({
    "Covered Call",
    "Partially Covered Call",
    "Wheel",
    "Buy and Hold",
    "Dividend",
})
_COVERED_SHARE_STRATEGIES = frozenset({
    "Covered Call",
    "Partially Covered Call",
    "Wheel",
})


def _fill_day(value):
    if value is None or value == "":
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value)[:10]
    try:
        return date.fromisoformat(text)
    except ValueError:
        return None


def _norm_contract(value):
    return "".join(str(value or "").split()).upper()


def _span_contains(day, open_date, close_date):
    start = _fill_day(open_date)
    if day is None or start is None:
        return False
    end = _fill_day(close_date) or date.today()
    return start <= day <= end


def _spans_overlap(a_open, a_close, b_open, b_close):
    a0, b0 = _fill_day(a_open), _fill_day(b_open)
    if a0 is None or b0 is None:
        return False
    a1 = _fill_day(a_close) or date.today()
    b1 = _fill_day(b_close) or date.today()
    return a0 <= b1 and b0 <= a1


def _is_share_fill(row):
    action = str(row.get("action") or "").strip().lower()
    instrument = str(row.get("instrument_type") or "").strip().lower()
    if action in {"dividend", "dividend_reinvest"} or instrument == "dividend":
        return True
    if instrument in {"equity", "stock", "etf"}:
        return True
    return action.startswith("equity_")


def assign_fill_strategies(trades_df, classification_df):
    """Label each fill with the strategy of the session or contract it belongs to.

    Stock classification rows are named like ``XYZ_session_1``, not the
    ticker, so a stock fill matches tenant, account, and symbol, with the
    fill date inside that session. An option fill matches the contract,
    and a reopened contract uses the episode whose dates contain the fill.
    """
    if trades_df is None or getattr(trades_df, "empty", True):
        return trades_df
    out = trades_df.copy()
    out["strategy"] = None
    if classification_df is None or getattr(classification_df, "empty", True):
        return out
    classes = classification_df.to_dict("records")
    labels = []
    for row in out.to_dict("records"):
        labels.append(_strategy_for_fill(row, classes))
    out["strategy"] = labels
    return out


def _strategy_for_fill(row, classes):
    day = _fill_day(row.get("trade_date"))
    tenant = str(row.get("tenant_id") or "")
    account = str(row.get("account") or "")
    symbol = str(row.get("symbol") or "").strip().upper()
    if _is_share_fill(row):
        hits = []
        for item in classes:
            if str(item.get("trade_group_type") or "") != "equity_session":
                if "_session_" not in str(item.get("trade_symbol") or ""):
                    continue
            if str(item.get("tenant_id") or "") != tenant:
                continue
            if str(item.get("account") or "") != account:
                continue
            if str(item.get("symbol") or "").strip().upper() != symbol:
                continue
            if _span_contains(day, item.get("open_date"), item.get("close_date")):
                hits.append(item)
        if len(hits) == 1:
            return hits[0].get("strategy")
        if hits:
            hits.sort(key=lambda item: str(item.get("open_date") or ""), reverse=True)
            return hits[0].get("strategy")
        return None
    contract = _norm_contract(row.get("trade_symbol"))
    hits = []
    for item in classes:
        if str(item.get("tenant_id") or "") != tenant:
            continue
        if str(item.get("account") or "") != account:
            continue
        if _norm_contract(item.get("trade_symbol")) != contract:
            continue
        if str(item.get("trade_group_type") or "") == "equity_session":
            continue
        hits.append(item)
    dated = [
        item for item in hits
        if _span_contains(day, item.get("open_date"), item.get("close_date"))
    ]
    # A reopened contract has more than one episode. A fill outside every
    # episode stays unassigned rather than inheriting the latest strategy.
    if len(hits) > 1:
        chosen = dated
    else:
        chosen = dated or hits
    if not chosen:
        return None
    chosen.sort(key=lambda item: str(item.get("open_date") or ""), reverse=True)
    return chosen[0].get("strategy")


def filter_trades_for_strategy(trades_df, classification_df, strategy):
    """Keep the fills that belong on one strategy view.

    Covered-call, wheel, and buy-and-hold views keep the share fills and
    dividends of the overlapping stock session. A pure option view keeps
    only that strategy's option fills. A fill that cannot be placed is
    left off the filtered view and counted, so the page can say so.
    """
    labeled = assign_fill_strategies(trades_df, classification_df)
    if labeled is None or getattr(labeled, "empty", True) or not strategy:
        return labeled, 0
    classes = []
    if classification_df is not None and not getattr(classification_df, "empty", True):
        classes = classification_df.to_dict("records")
    keep = []
    excluded = 0
    share_view = strategy in _SHARE_VIEW_STRATEGIES
    covered_view = strategy in _COVERED_SHARE_STRATEGIES
    option_spans = []
    if covered_view:
        for item in classes:
            if str(item.get("strategy") or "") != strategy:
                continue
            if str(item.get("trade_group_type") or "") == "equity_session":
                continue
            option_spans.append(item)
    for row in labeled.to_dict("records"):
        assigned = row.get("strategy")
        share = _is_share_fill(row)
        if not share and assigned == strategy:
            keep.append(row)
            continue
        if share and share_view and not covered_view and assigned == strategy:
            keep.append(row)
            continue
        if share and covered_view and _share_overlaps_strategy(row, classes, option_spans):
            keep.append(row)
            continue
        excluded += 1
    if not keep:
        return labeled.iloc[0:0].copy(), excluded
    return pd.DataFrame(keep), excluded


def _share_overlaps_strategy(row, classes, option_spans):
    day = _fill_day(row.get("trade_date"))
    tenant = str(row.get("tenant_id") or "")
    account = str(row.get("account") or "")
    symbol = str(row.get("symbol") or "").strip().upper()
    session = None
    for item in classes:
        if str(item.get("trade_group_type") or "") != "equity_session" and "_session_" not in str(item.get("trade_symbol") or ""):
            continue
        if str(item.get("tenant_id") or "") != tenant:
            continue
        if str(item.get("account") or "") != account:
            continue
        if str(item.get("symbol") or "").strip().upper() != symbol:
            continue
        if _span_contains(day, item.get("open_date"), item.get("close_date")):
            session = item
            break
    if session is None:
        return False
    for option in option_spans:
        if str(option.get("tenant_id") or "") != tenant:
            continue
        if str(option.get("account") or "") != account:
            continue
        if str(option.get("symbol") or "").strip().upper() != symbol:
            continue
        if _spans_overlap(
            session.get("open_date"), session.get("close_date"),
            option.get("open_date"), option.get("close_date"),
        ):
            return True
    return False


def select_position_chart(mart_chart, fallback_chart=None, *, strategy_filtered=False):
    """A strategy view keeps the whole-symbol daily chart.

    Fallback cash charts are built from the fills on the page. After a
    strategy filter those fills are a subset, and a short fallback can
    land closer to the strategy headline than the whole-symbol series.
    The unfiltered page still decides for itself whether a fallback wins.
    """
    if strategy_filtered or fallback_chart is None:
        return mart_chart
    return fallback_chart


@app.route("/position/<symbol>")
@login_required
@limiter.limit("120 per minute; 2000 per hour")
@skeleton_page
def position_detail(symbol):
    bounce = _redirect_if_no_accounts()
    if bounce:
        return bounce
    # First-visit calm (any symbol, cookie-gated so there's no
    # localStorage flash-of-content): a brand-new user's very first
    # Position Detail load collapses the analytical tables behind one
    # toggle — hero + one review sentence + chart stay up front. Every
    # subsequent visit (same or different symbol) renders fully expanded.
    first_visit = not request.cookies.get("ht_pd_seen")
    canon = canonical_symbol(symbol)
    if canon is None:
        abort(404)
    if symbol != canon:
        target = url_for("position_detail", symbol=canon)
        qs = request.query_string.decode()
        if qs:
            target = f"{target}?{qs}"
        return redirect(target, code=302)
    symbol = canon
    # Canonical ticker. Queries bind it as @symbol; this name stays so the
    # rest of the page can pass the same string into helpers.
    safe_symbol = symbol

    # `_tenant_sql_and` scopes by broker-stable `tenant_id`; `?account=`
    # maps to tenant_ids via `_tenants_for_scope`. Resolve that before
    # the warehouse client so a private-from-admin URL 404s first.
    selected_account = request.args.get("account", "").strip()
    tenant_scope = _tenants_for_scope(selected_account)
    client = get_bigquery_client()
    user_accounts = _user_account_list()
    paper_orders = []
    try:
        from app.paper_practice import paper_orders_for_page
        paper_orders = paper_orders_for_page(getattr(current_user, "id", None), symbol)
    except Exception as exc:
        app.logger.warning("paper orders on %s failed: %s", symbol, exc)
        paper_orders = []

    # Full owned-tenant scope (ignores the ?tenants= on/off subset) so the
    # account-toggle bar can list every account that traded this symbol —
    # including ones currently toggled off. Isolation is preserved: for a
    # non-admin this is exactly their owned tenants, for admin it's None.
    all_owned_scope = _user_tenant_list()

    _fetch_t0 = time.perf_counter()
    try:
        from app.upload import symbol_defaults_to_crypto
        _is_crypto = symbol_defaults_to_crypto(safe_symbol)
        _pos_queries = position_detail_query_batch(
            safe_symbol, tenant_scope, all_owned_scope)
        # Unknown tickers stop after the existence read. A symbol with
        # rows still loads the rest of the batch (cache keys match the warmer).
        _probe = {k: _pos_queries[k] for k in _POSITION_PROBE_KEYS}
        _rest = {
            k: v for k, v in _pos_queries.items() if k not in _POSITION_PROBE_KEYS
        }
        dfs = _bq_parallel(client, _probe)

        def _frame_empty(frame):
            return frame is None or getattr(frame, "empty", True)

        if all(_frame_empty(dfs.get(k)) for k in _POSITION_PROBE_KEYS):
            for key in _rest:
                dfs[key] = pd.DataFrame()
        elif _rest:
            dfs.update(_bq_parallel(client, _rest))
        summary_df = dfs["summary"]
        trades_df = dfs["trades"]
        current_df = dfs["current"]
        closed_legs_df = dfs["closed_legs"]
        closed_equity_df = dfs["closed_equity"]
        matrix_df = dfs["matrix"]
        legs_df = dfs["legs"]
        accounts_all_df = dfs.get("accounts_all", pd.DataFrame())
        tabs_df = dfs["tabs"]
        earnings_df = dfs["earnings"]
        # Fetched in the batch above; post-processed later in the route
        # (chart) / inside _compute_breakdown_by_type (dividends). Not run
        # through _df_normalize_account_column to match their prior serial
        # behavior.
        chart_df = dfs.get("chart", pd.DataFrame())
        dividends_df = dfs.get("dividends")
        splits_df = dfs.get("splits", pd.DataFrame())
        execution_df = dfs.get("execution", pd.DataFrame())
        opening_df = dfs.get("opening", pd.DataFrame())
        summary_df = _df_normalize_account_column(summary_df)
        trades_df = _df_normalize_account_column(trades_df)
        current_df = _df_normalize_account_column(current_df)
        closed_legs_df = _df_normalize_account_column(closed_legs_df)
        closed_equity_df = _df_normalize_account_column(closed_equity_df)
        matrix_df = _df_normalize_account_column(matrix_df)
        legs_df = _df_normalize_account_column(legs_df)
        accounts_all_df = _df_normalize_account_column(accounts_all_df)
        tabs_df = _df_normalize_account_column(tabs_df)
    except Exception as exc:
        app.logger.exception("position detail failed for %s", symbol)
        return render_template(
            "position_detail.html",
            title=symbol,
            symbol=symbol,
            paper_orders=paper_orders,
            error="We couldn't load this position. Try again in a moment.",
            first_visit=False,
            kpis={},
            strategy_rows=[],
            breakdown_rows=[],
            trades=[],
            trade_outcomes=[],
            current_positions=[],
            option_matrices=[],
            sessions=[],
            legs_by_account=[],
            account_toggles=[],
            tenants_param="",
            selected_legs=[],
            leg_param="",
            chart_data_json="{}",
            story_days=[],
            story_markers_json="[]",
            story_summary=None,
            story_callout=None,
            covered_call_runs=[],
            held_charts=[],
            held_summary=None,
            has_underlying_price=False,
            symbol_sector="",
            symbol_subsector="",
            symbol_company="",
            symbol_next_earnings=None,
            opening_balances=[],
            history_hint=None,
            tabs=[],
            active_symbol=symbol,
            tab_href_base="/position/",
            tab_href_suffix="",
            mode="navigate",
        )

    # If-held series, outside the batch that blanks the page on failure.
    # Public closes have no tenant column — do not tenant-filter them.
    # Option marks are tenant data and are filtered below with the rest.
    underlying_closes_df = pd.DataFrame()
    option_marks_df = pd.DataFrame()
    try:
        underlying_closes_df, option_marks_df = fetch_held_series(
            client, safe_symbol, _tenant_sql_and(tenant_scope)
        )
    except Exception as exc:
        app.logger.warning(
            "if-held series fetch failed for %s: %s", symbol, exc
        )

    # Diagnostic timers (Sep 2026): "story"/"chart"/"matrix" already report
    # their own wall time via timed(), but a fully-warm page (every BQ
    # query AND the chart/story payloads a cache hit) still measured
    # 2.9-4.4s total_ms with nothing in REQUEST_TIMING to explain where it
    # went. "fetch" covers the initial _bq_parallel call + account
    # normalization (even on an all-cache-hit request this still pays 17x
    # ThreadPoolExecutor dispatch + DataFrame .copy()); "compute" covers
    # everything from there to render_template; "render" (below) covers
    # the Jinja call itself.
    _stats = get_request_stats()
    if _stats is not None:
        _stats.add_step("fetch", (time.perf_counter() - _fetch_t0) * 1000.0)
    _compute_t0 = time.perf_counter()

    # Clean numeric types for summary
    num_cols = [
        "total_pnl", "realized_pnl", "unrealized_pnl",
        "total_premium_received", "total_premium_paid",
        "num_trade_groups", "num_individual_trades",
        "num_winners", "num_losers", "win_rate",
        "avg_pnl_per_trade", "avg_days_in_trade",
        "total_dividend_income", "dividend_count", "total_return",
    ]
    for col in num_cols:
        if col in summary_df.columns:
            summary_df[col] = pd.to_numeric(summary_df[col], errors="coerce").fillna(0)

    # Clean trades
    for col in ["amount", "quantity", "price", "fees"]:
        if col in trades_df.columns:
            trades_df[col] = pd.to_numeric(trades_df[col], errors="coerce").fillna(0)
    if "trade_date" in trades_df.columns:
        trades_df["trade_date"] = pd.to_datetime(trades_df["trade_date"]).dt.date

    # Clean current positions
    for col in ["unrealized_pnl", "market_value", "quantity", "current_price", "cost_basis"]:
        if col in current_df.columns:
            current_df[col] = pd.to_numeric(current_df[col], errors="coerce").fillna(0)
    if "unrealized_pnl_pct" in current_df.columns:
        current_df["unrealized_pnl_pct"] = pd.to_numeric(
            current_df["unrealized_pnl_pct"], errors="coerce"
        ).fillna(0)

    # Filter to user's accounts (must run on every BQ frame — queries are by symbol
    # only, so unfiltered closed_legs/closed_equity/matrix would include all tenants.)
    # Use ``tenant_scope`` so admin viewing a non-personal selected_account
    # doesn't strip the just-fetched rows. ``_filter_df_by_accounts`` still
    # enforces the user_id boundary for non-admins.
    summary_df = _filter_df_by_tenant_ids(summary_df, tenant_scope)
    trades_df = _filter_df_by_tenant_ids(trades_df, tenant_scope)
    trades_df = _dedupe_trade_display_rows(trades_df)
    current_df = _filter_df_by_tenant_ids(current_df, tenant_scope)
    closed_legs_df = _filter_df_by_tenant_ids(closed_legs_df, tenant_scope)
    closed_equity_df = _filter_df_by_tenant_ids(closed_equity_df, tenant_scope)
    matrix_df = _filter_df_by_tenant_ids(matrix_df, tenant_scope)
    # Tab strip data has the same tenancy boundary as everything else above.
    tabs_df = _filter_df_by_tenant_ids(tabs_df, tenant_scope)
    opening_df = _filter_df_by_tenant_ids(opening_df, tenant_scope)
    option_marks_df = _filter_df_by_tenant_ids(option_marks_df, tenant_scope)
    # earnings_df is symbol-grain PUBLIC market data (stg_earnings_calendar
    # has no tenant/account/user column at all — it cannot leak tenant rows).
    # It must NOT go through _filter_df_by_tenant_ids: the filter fails
    # CLOSED on a missing tenant_id column, which silently blanked the
    # earnings hero pill for every non-admin user (Aug 2026 regression when
    # the fail-closed behavior shipped). The tenant-isolation rule governs
    # tenant data; this frame carries none.

    # Joined closed legs are empty: int_option_contracts can fail to match while
    # int_strategy_classification still has closed option P&L — use classification only.
    if closed_legs_df.empty and (
        tenant_scope is None
        or (isinstance(tenant_scope, list) and len(tenant_scope) > 0)
    ):
        _cl_sup = _fetch_closed_option_legs_from_classification(
            client, safe_symbol, tenant_scope
        )
        if not _cl_sup.empty:
            closed_legs_df = _cl_sup
            for col in ["total_pnl", "premium_received", "premium_paid", "days_in_trade"]:
                if col in closed_legs_df.columns:
                    closed_legs_df[col] = pd.to_numeric(
                        closed_legs_df[col], errors="coerce"
                    ).fillna(0)

    # Optional filters carried from Positions page
    selected_account = request.args.get("account", "")
    selected_strategy = request.args.get("strategy", "")
    selected_statuses = request.args.getlist("status")
    # Date params from an older Positions link are ignored. Position Detail
    # is the full position; filtering only the raw log made the headline and
    # the fills disagree.
    # No secondary ``account == selected_account`` narrowing: tenant scope
    # (resolved from the selected display label, incl. disambiguated
    # colliding labels) already filtered these frames by tenant_id.
    if not current_df.empty:
        current_df = _dedupe_enriched_current_positions(current_df)
    # Full tenant-scoped history seeds the narrative state when strategy,
    # date, or leg filters hide earlier fills. The story engine replays only
    # rows before its first visible day, silently and split-aware.
    story_seed_trades = trades_df.copy()
    summary_for_chart = summary_df.copy()
    strategy_excluded_fills = 0
    if selected_strategy:
        if "strategy" in summary_df.columns:
            summary_df = summary_df[summary_df["strategy"] == selected_strategy]
        class_rows = pd.DataFrame()
        if tenant_scope is None or len(tenant_scope) > 0:
            class_rows = _fetch_int_strategy_classification_by_symbol(
                client, safe_symbol, tenant_scope
            )
        trades_df, strategy_excluded_fills = filter_trades_for_strategy(
            trades_df, class_rows, selected_strategy
        )
        story_seed_trades = assign_fill_strategies(story_seed_trades, class_rows)
    if selected_statuses and "status" in summary_df.columns:
        summary_df = summary_df[summary_df["status"].isin(selected_statuses)]

    # ── Position legs (read from int_position_legs mart) ──
    # The mart owns the canonical leg definition (equity sessions + option-only
    # orphan legs, with Open status whenever any attached option is still live
    # so the pill agrees with the banner). _legs_df_to_sessions_list reshapes
    # the mart rows into the legacy dict shape the template + downstream
    # helpers consume, preserving the leg_id ↔ session_id contract that keeps
    # bookmarked ?leg=<n> URLs working.
    legs_df = _filter_df_by_tenant_ids(legs_df, tenant_scope)
    # Tenant scope already narrowed legs to the selected account's tenant.

    sessions_list = _legs_df_to_sessions_list(legs_df)

    # ── Attach user-defined leg tags (Postgres, isolated by user_id) ──
    # Match each stored tag to the current leg by date-containment (see
    # _tags_for_leg_range). tenant_scope restricts the read to in-scope
    # accounts; a distinct-tag list feeds the "+ tag" autocomplete datalist.
    from app.models import (
        get_leg_tags_for_symbol as _get_leg_tags_for_symbol,
        get_distinct_tags_for_user as _get_distinct_tags_for_user,
    )
    _leg_tag_rows = _get_leg_tags_for_symbol(
        getattr(current_user, "id", None), symbol, tenant_scope
    )
    for s in sessions_list:
        s["tags"] = _tags_for_leg_range(
            _leg_tag_rows, s.get("tenant_id"), s.get("open_date"),
            s.get("last_trade_date"),
        )
    all_user_tags = _get_distinct_tags_for_user(getattr(current_user, "id", None))

    # ── Group legs by account ──
    # When a symbol is traded across several accounts, leg_id / display_leg
    # restart per tenant (so two accounts can both show "Leg 1"). Attach a
    # disambiguated per-account label to each session so the template can
    # GROUP the pills under account headers instead of interleaving a
    # confusing run of duplicate leg numbers.
    _viewer_id = getattr(current_user, "id", None)
    _tenant_label_map = _tenant_label_map_for_user(_viewer_id)
    _acct_nick_map = _account_label_map(_viewer_id)

    def _account_display_for(tenant_id, account_raw):
        label = _tenant_label_map.get(tenant_id or "") if tenant_id else None
        if not label:
            raw = account_raw or ""
            label = _acct_nick_map.get(raw, raw)
        label = label or "Account"
        from app.privacy import shown_account
        return shown_account(label, tenant_id)

    for s in sessions_list:
        s["account_display"] = _account_display_for(
            s.get("tenant_id"), s.get("account")
        )

    legs_by_account = []
    _leg_groups = {}
    for s in sessions_list:
        _leg_groups.setdefault(s.get("tenant_id") or "", []).append(s)
    for _tid, _sess in _leg_groups.items():
        legs_by_account.append({
            "tenant_id": _tid,
            "label": _sess[0].get("account_display") or "Account",
            "sessions": _sess,
        })
    legs_by_account.sort(key=lambda g: (g.get("label") or "").lower())
    from app.privacy import sort_masked_account_choices
    legs_by_account = sort_masked_account_choices(legs_by_account)

    # ── Account toggle bar (turn entire accounts on/off) ──
    # Built from the FULL owned-tenant set (accounts_all_df), so a real
    # account that's currently toggled off still appears and can be turned
    # back on. Alpaca Paper is omitted unless this scope explicitly includes
    # that paper tenant — the default real book must not count it in
    # "traded in N accounts".
    accounts_all_df = _filter_df_by_tenant_ids(accounts_all_df, all_owned_scope)
    from app.account_scope import nickname_map as _nickname_map
    from app.models import get_broker_tenants_for_user as _tenants_for_picker
    from app.paper_accounts import symbol_account_chips
    _broker_rows = []
    try:
        _broker_rows = list(_tenants_for_picker(_viewer_id) or [])
        _picker_labels = _nickname_map(_broker_rows)
    except Exception as exc:
        app.logger.warning("position account nicknames failed: %s", exc)
        _picker_labels = {}
    _traded_ids = []
    if (
        accounts_all_df is not None
        and not accounts_all_df.empty
        and "tenant_id" in accounts_all_df.columns
    ):
        _traded_ids = accounts_all_df["tenant_id"].tolist()
        # A broker-row miss still classifies "Alpaca Paper Account" from
        # the warehouse label, so the chip cannot sneak into the count.
        _known = {str(r.get("tenant_id") or "") for r in _broker_rows}
        for _, _r in accounts_all_df.iterrows():
            _tid = str(_r.get("tenant_id") or "")
            if _tid and _tid not in _known:
                _broker_rows.append({
                    "tenant_id": _tid,
                    "account_name": _r.get("account"),
                })
                _known.add(_tid)
    account_toggles = symbol_account_chips(
        _traded_ids, tenant_scope, _broker_rows, _picker_labels,
    )
    account_toggles = sort_masked_account_choices(account_toggles)
    # Preserve the current account subset on leg "Show All" / navigation.
    tenants_param = request.args.get("tenants", "").strip()
    if isinstance(tenant_scope, list):
        share_tenants = ",".join(str(t) for t in tenant_scope if t)
    else:
        share_tenants = ""

    leg_param, selected_legs = _resolve_position_leg_filter(
        sessions_list, request.args.get("leg", "")
    )

    # Build date ranges for selected sessions
    _leg_ranges = []
    _has_open_leg = False
    for s in sessions_list:
        if s["session_id"] in selected_legs:
            od = pd.to_datetime(s["open_date"]).date() if s["open_date"] else None
            ltd = pd.to_datetime(s["last_trade_date"]).date() if s["last_trade_date"] else None
            is_open = str(s.get("status", "")).strip().lower() == "open"
            if is_open:
                _has_open_leg = True
            _leg_ranges.append((od, ltd if not is_open else date.today()))

    def _in_leg_range(d):
        """Return True if date d falls within any selected leg's date range."""
        if not _leg_ranges:
            return True
        for lo, hi in _leg_ranges:
            if lo and hi and lo <= d <= hi:
                return True
            if lo and not hi and d >= lo:
                return True
        return False

    # Snapshot before leg filter so hero + chart can use full symbol history
    # when the selected leg has no trade rows in-range (common for new option legs).
    trades_pre_leg = trades_df.copy()
    # Live marks for an open covered-call run. Captured before a closed-leg
    # filter empties current_df — the run is the whole share cycle, and the
    # open lot still needs today's price.
    covered_call_current = current_df.copy() if current_df is not None else pd.DataFrame()

    # Apply leg filter to trades
    if leg_param and "trade_date" in trades_df.columns and _leg_ranges:
        trades_df = trades_df[trades_df["trade_date"].apply(_in_leg_range)]

    # Apply leg filter to current positions (only show if an open leg is selected)
    if leg_param and not _has_open_leg:
        current_df = current_df.iloc[0:0]

    # For open equity positions: if cost_basis is missing/zero, derive from trade history
    # so unrealized P&L = market_value - cost_basis (true P/L for open positions)
    if not current_df.empty and not trades_df.empty and "action" in trades_df.columns:
        for idx, row in current_df.iterrows():
            if row.get("instrument_type") != "Equity":
                continue
            cost_basis = float(row.get("cost_basis") or 0)
            market_value = float(row.get("market_value") or 0)
            if market_value <= 0:
                continue
            if cost_basis is None or cost_basis == 0:
                acct, sym = row.get("account"), row.get("symbol")
                buys = trades_df[
                    (trades_df["account"] == acct)
                    & (trades_df["symbol"] == sym)
                    & (trades_df["action"].astype(str).str.lower().str.strip() == "buy")
                ]
                if not buys.empty:
                    cost_basis = abs(float(buys["amount"].sum()))
                    current_df.at[idx, "cost_basis"] = cost_basis
                    current_df.at[idx, "unrealized_pnl"] = market_value - cost_basis
                    if cost_basis:
                        current_df.at[idx, "unrealized_pnl_pct"] = 100.0 * (market_value - cost_basis) / cost_basis

    # ── Filter closed legs early so KPIs can use them ──
    # (tenant scope already narrowed to the selected account's tenant)
    closed_legs_unfiltered = closed_legs_df.copy()
    closed_equity_unfiltered = closed_equity_df.copy()
    if selected_strategy and not closed_legs_df.empty and "strategy" in closed_legs_df.columns:
        closed_legs_df = closed_legs_df[closed_legs_df["strategy"] == selected_strategy]
    # Defense in depth: drop ``int_closed_equity_legs`` "Cost Written Off"
    # rows when ``int_enriched_current`` still shows the symbol held on
    # the same account. dbt's ``account_symbol_holdings`` suppression is
    # the source of truth, but BigQuery may serve stale rows until the
    # next ``dbt build``. Doing the same suppression here prevents
    # phantom writeoffs from poisoning legs / breakdown / chart-substitute
    # in the meantime. See ``_drop_phantom_equity_writeoffs`` doc.
    pre_strip_n = len(closed_equity_df)
    closed_equity_df, _stripped_writeoffs = _drop_phantom_equity_writeoffs(
        closed_equity_df, current_df
    )
    if len(closed_equity_df) != pre_strip_n:
        try:
            app.logger.info(
                "position_detail: stripped %d phantom Cost Written Off "
                "row(s) for %s/%s — broker still holds the shares; "
                "dbt int_closed_equity_legs.account_symbol_holdings will "
                "make this redundant after the next build.",
                pre_strip_n - len(closed_equity_df),
                selected_account or "ALL",
                safe_symbol,
            )
        except Exception as exc:
            _log.info(
                "position_detail: stripped %d phantom writeoff row(s) for %s/%s "
                "(logger unavailable: %s)",
                pre_strip_n - len(closed_equity_df),
                selected_account or "ALL",
                safe_symbol,
                exc,
            )
        # ``positions_summary`` aggregates the same phantom row into a
        # Closed strategy rollup. Reverse it so Strategy Breakdown
        # agrees with Position Legs + Breakdown by Type until dbt
        # rebuilds and the source row is gone.
        summary_df = _addback_phantom_writeoffs_to_summary(
            summary_df, _stripped_writeoffs
        )
    # Before leg scoping, keep copies for "first/last activity" on the page
    closed_legs_pre_leg = closed_legs_df.copy()
    closed_equity_pre_leg = closed_equity_df.copy()
    if leg_param and _leg_ranges:
        if not closed_legs_df.empty and "open_date" in closed_legs_df.columns:
            closed_legs_df["_od"] = pd.to_datetime(closed_legs_df["open_date"]).dt.date
            closed_legs_df = closed_legs_df[closed_legs_df["_od"].apply(_in_leg_range)]
            closed_legs_df = closed_legs_df.drop(columns=["_od"])
        # Equity session leg-filter: use open_date overlap, NOT session_id.
        # int_closed_equity_legs.session_id is the int_equity_sessions
        # session number (1, 2, ...), which used to also be our leg pill's
        # session_id. Under the merged-interval int_position_legs the pill
        # leg_id is sequential per merged chapter and may not equal the
        # equity session_id at all (a single equity session can be merged
        # into a leg labeled 2 because an earlier orphan-options leg got
        # leg_id 1). Filtering by session_id collisions used to spill the
        # equity session into the wrong leg's tables — visible bug for
        # PLTR / Cameron Investment ?leg=1 (Buy and Hold appeared in the
        # Nov 2024 orphan leg's strategy table).
        if not closed_equity_df.empty and "open_date" in closed_equity_df.columns:
            closed_equity_df["_od"] = pd.to_datetime(closed_equity_df["open_date"]).dt.date
            closed_equity_df = closed_equity_df[closed_equity_df["_od"].apply(_in_leg_range)]
            closed_equity_df = closed_equity_df.drop(columns=["_od"])

    # Min/max activity for hero + chart when summary/leg filter hides dates (e.g. open option leg).
    _activity_all_dates = _collect_activity_candidate_dates(
        trades_pre_leg, closed_legs_pre_leg, closed_equity_pre_leg, sessions_list
    )
    _activity_date_min = min(_activity_all_dates) if _activity_all_dates else None
    _activity_date_max = max(_activity_all_dates) if _activity_all_dates else None

    # Status (needed for open-only realized logic)
    status_col = None
    for c in ("status", "Status", "STATUS"):
        if c in (summary_df.columns if not summary_df.empty else []):
            status_col = c
            break
    statuses = summary_df[status_col].unique().tolist() if status_col and not summary_df.empty else []
    _has_open = any(str(s).strip().lower() == "open" for s in statuses if s is not None)
    _has_closed = any(str(s).strip().lower() == "closed" for s in statuses if s is not None)
    # Open equity/options from snapshots have no positions_summary row until trades exist in stg_history.
    if not _has_open and not current_df.empty:
        _has_open = True
    if _has_open:
        overall_status = "Open"
    else:
        overall_status = "Closed"

    # When leg filter is active, override overall_status based on selected sessions
    if leg_param:
        overall_status = "Open" if _has_open_leg else "Closed"

    # ── KPIs and Strategy Rows ──
    # When leg filter is active, recompute from filtered trade data instead of summary_df
    if leg_param and _leg_ranges:
        # Filter summary_df by date overlap with selected leg ranges
        if not summary_df.empty and "first_trade_date" in summary_df.columns:
            summary_df["_ftd"] = pd.to_datetime(summary_df["first_trade_date"]).dt.date
            summary_df = summary_df[summary_df["_ftd"].apply(_in_leg_range)]
            summary_df = summary_df.drop(columns=["_ftd"])

    total_winners = int(summary_df["num_winners"].sum()) if not summary_df.empty else 0
    total_losers = int(summary_df["num_losers"].sum()) if not summary_df.empty else 0
    total_closed = total_winners + total_losers

    _sell_actions = ("equity_sell", "option_sell_to_close", "option_buy_to_close")
    has_sell_trades = (
        not trades_df.empty
        and "action" in trades_df.columns
        and trades_df["action"].astype(str).str.strip().isin(_sell_actions).any()
    )
    # True only for snapshot-only / no-history edge cases (not "any open position").
    is_open_only = (total_closed == 0 and not current_df.empty) or (
        not has_sell_trades and not current_df.empty
    )

    if leg_param and _leg_ranges:
        realized_for_display = _realized_pnl_from_closed_frames(
            closed_legs_df, closed_equity_df, current_df
        )
    else:
        has_closed_frame = (not closed_legs_pre_leg.empty) or (
            not closed_equity_pre_leg.empty
        )
        if has_closed_frame:
            realized_for_display = _realized_pnl_from_closed_frames(
                closed_legs_pre_leg, closed_equity_pre_leg, current_df
            )
        else:
            realized_for_display = (
                float(summary_df["realized_pnl"].sum()) if not summary_df.empty else 0.0
            )

    if app.debug and symbol == "ATZAF":
        app.logger.warning(
            "position_detail ATZAF: status_col=%s overall_status=%s total_closed=%s is_open_only=%s realized_for_display=%s",
            status_col, overall_status, total_closed, is_open_only, realized_for_display,
        )

    kpis = {}
    # positions_summary is trade-derived; open lots synced without matching history have current_df only.
    _show_position_kpis = (
        leg_param
        or not summary_df.empty
        or not current_df.empty
        or not trades_df.empty
    )
    if _show_position_kpis:
        # Prefer positions_summary's unrealized_pnl when we have it — it is trade-derived
        # and rolls up *every* open leg (equity + each option contract). int_enriched_current
        # can be partial for a symbol (e.g. broker positions feed has the open option but not
        # the long stock, or vice versa) which is what was making the hero disagree with the
        # strategy-breakdown row underneath it. Only fall back to current_df when summary is
        # empty (positions imported with no transaction history at all).
        if not summary_df.empty and "unrealized_pnl" in summary_df.columns:
            unrealized_from_summary = float(summary_df["unrealized_pnl"].sum())
        elif not current_df.empty and "unrealized_pnl" in current_df.columns:
            unrealized_from_summary = float(current_df["unrealized_pnl"].sum())
        else:
            unrealized_from_summary = 0.0

        # When leg-filtered, premium = filtered closed options only (never full-history
        # legs when the filtered frame is empty for that range).
        if leg_param and _leg_ranges:
            if not closed_legs_df.empty:
                pr, pp = _premium_totals_from_closed_options(closed_legs_df)
            else:
                pr, pp = 0.0, 0.0
            premium_collected, premium_paid = pr, pp
        else:
            pr, pp = _premium_totals_from_closed_options(closed_legs_pre_leg)
            premium_collected, premium_paid = pr, pp
            if (premium_collected == 0.0 and premium_paid == 0.0) and not summary_df.empty:
                premium_collected = float(summary_df["total_premium_received"].sum())
                premium_paid = float(summary_df["total_premium_paid"].sum())

        # Trade count: use row count when summary is empty (e.g. Schwab positions-only path)
        if leg_param or summary_df.empty:
            trade_count = _count_placed_fills(trades_df)
            if trade_count == 0:
                trade_count = _count_placed_fills(trades_pre_leg)
        else:
            trade_count = int(
                summary_df["num_individual_trades"].sum()
            ) if "num_individual_trades" in summary_df.columns else 0
            if trade_count == 0:
                trade_count = _count_placed_fills(trades_pre_leg)

        # Date range: prefer stg (trades_pre_leg) when present — positions_summary can lag
        # and show 0 trades + a bogus same-day "first" and "last" as-of stamp.
        if leg_param and not trades_df.empty and "trade_date" in trades_df.columns:
            first_trade = str(trades_df["trade_date"].min())[:10]
            last_trade = str(trades_df["trade_date"].max())[:10]
        elif (not leg_param) and (not trades_pre_leg.empty) and "trade_date" in trades_pre_leg.columns:
            first_trade = str(trades_pre_leg["trade_date"].min())[:10]
            last_trade = str(trades_pre_leg["trade_date"].max())[:10]
        elif not summary_df.empty and "first_trade_date" in summary_df.columns:
            first_trade = str(pd.to_datetime(summary_df["first_trade_date"].min()).date())
            last_trade = str(pd.to_datetime(summary_df["last_trade_date"].max()).date())
        elif not trades_df.empty and "trade_date" in trades_df.columns:
            first_trade = str(trades_df["trade_date"].min())[:10]
            last_trade = str(trades_df["trade_date"].max())[:10]
        else:
            first_trade = ""
            last_trade = ""
        if (not first_trade) and _activity_date_min is not None:
            first_trade = str(_activity_date_min)
        if (not last_trade) and _activity_date_max is not None:
            last_trade = str(_activity_date_max)

        # Open, still no real range (e.g. only summary as-of) — session open + through today
        if (
            not leg_param
            and overall_status == "Open"
            and sessions_list
            and (not first_trade or (first_trade == last_trade and trade_count == 0))
        ):
            ods = []
            for s in sessions_list:
                if str(s.get("status", "")).strip().lower() == "open" and s.get("open_date"):
                    try:
                        ods.append(pd.to_datetime(s["open_date"]).date())
                    except Exception:
                        pass
            if ods:
                d0 = min(ods)
                first_trade = str(d0)[:10]
                last_trade = str(date.today())

        # Stg placed-fill count for hero. Prefer it when history exists so a
        # lagging positions_summary cannot show 0; DRIPs / cash dividends
        # are not trades the user placed (see _count_placed_fills).
        # Open snapshot rows are not fills — counting them made BTC read
        # "1 trade" with an empty raw log.
        _fills = _count_placed_fills(trades_df if leg_param else trades_pre_leg)
        _closed_for_count = closed_legs_df if leg_param else closed_legs_pre_leg
        _eq_for_count = closed_equity_df if leg_param else closed_equity_pre_leg
        trade_count = _resolve_trade_count(
            0 if (leg_param or summary_df.empty) else trade_count,
            _fills,
            _closed_for_count,
            _eq_for_count,
        )

        # Win/loss matches the Positions list: positions_summary closed
        # groups. A leg filter recounts at that same grain (one option
        # contract, one equity session — not each partial sell).
        total_winners, total_losers = _resolve_win_loss(
            total_winners,
            total_losers,
            leg_filtered=bool(leg_param and _leg_ranges),
            summary_empty=summary_df.empty,
            closed_legs_df=closed_legs_df if (leg_param and _leg_ranges) else closed_legs_pre_leg,
            closed_equity_df=closed_equity_df if (leg_param and _leg_ranges) else closed_equity_pre_leg,
        )
        total_closed = total_winners + total_losers
        if trade_count == 0:
            # No placed fills and no closed groups. A summary as-of stamp
            # is not "activity on" a date (snapshot-only BTC / SOL).
            first_trade = ""
            last_trade = ""

        if summary_df.empty or "avg_days_in_trade" not in summary_df.columns:
            avg_days_val = 0.0
        else:
            days = pd.to_numeric(summary_df["avg_days_in_trade"], errors="coerce")
            weights = (
                pd.to_numeric(summary_df["num_trade_groups"], errors="coerce").fillna(0)
                if "num_trade_groups" in summary_df.columns
                else pd.Series(1.0, index=summary_df.index)
            )
            usable = days.notna() & weights.gt(0)
            if bool(usable.any()):
                avg_days_val = float((days[usable] * weights[usable]).sum() / weights[usable].sum())
            elif days.notna().any():
                avg_days_val = float(days.mean())
            else:
                avg_days_val = 0.0
        if pd.isna(avg_days_val):
            avg_days_val = 0.0
        if (not closed_legs_pre_leg.empty) and "days_in_trade" in closed_legs_pre_leg.columns:
            d_alt = float(closed_legs_pre_leg["days_in_trade"].fillna(0).mean() or 0.0)
            if d_alt > 0 and avg_days_val == 0.0:
                avg_days_val = d_alt

        div_income = (
            float(summary_df["total_dividend_income"].sum()) if not summary_df.empty else 0.0
        )

        kpis = {
            "total_return": realized_for_display + unrealized_from_summary + div_income,
            "realized_pnl": realized_for_display,
            "unrealized_pnl": unrealized_from_summary,
            "premium_collected": premium_collected,
            "premium_paid": premium_paid,
            "dividend_income": div_income,
            "win_rate": (total_winners / total_closed) if total_closed else None,
            "avg_days": avg_days_val,
            "total_trades": trade_count,
            "num_winners": total_winners,
            "num_losers": total_losers,
            "first_trade": first_trade,
            "last_trade": last_trade,
        }

    # Strategy rows.
    #
    # Two distinct data paths because the question "what are my strategy
    # results?" has different right answers depending on scope:
    #
    #  • No leg filter (whole symbol) — positions_summary is the source of
    #    truth, supplemented from int_strategy_classification when the mart
    #    lags by a dbt run (common right after a sync/CSV seed write).
    #
    #  • Leg-filtered — positions_summary CANNOT be used. It aggregates per
    #    (account, symbol, strategy) across the entire symbol history, so its
    #    per-strategy P&L, trade count, win-rate are full-symbol numbers
    #    that don't move when you click a leg pill (which is exactly the
    #    "Strategy Breakdown didn't update" bug). Rebuild the strategy
    #    rollup from int_strategy_classification rows whose open_date falls
    #    inside the selected leg(s) — same grain as positions_summary, but
    #    scoped correctly. Also skip the supplement step (it would re-inject
    #    full-history numbers).
    #
    # See `_compute_breakdown_by_type`'s gate comment — `is None` means
    # admin and must NOT short-circuit.
    # Empty list still short-circuits (genuine "no tenants" state).
    int_raw = pd.DataFrame()
    if leg_param and _leg_ranges:
        summary_for_strat = pd.DataFrame()
        if tenant_scope is None or len(tenant_scope) > 0:
            int_raw = _fetch_int_strategy_classification_by_symbol(
                client, safe_symbol, tenant_scope
            )
            if not int_raw.empty and "open_date" in int_raw.columns:
                int_raw = int_raw.copy()
                int_raw["_od"] = pd.to_datetime(int_raw["open_date"]).dt.date
                int_raw = int_raw[int_raw["_od"].apply(_in_leg_range)].drop(
                    columns=["_od"]
                )
                if not int_raw.empty:
                    summary_for_strat = _rollup_int_strategy_to_summary_shape(int_raw)
    else:
        summary_for_strat = summary_df
        if tenant_scope is None or len(tenant_scope) > 0:
            int_raw = _fetch_int_strategy_classification_by_symbol(
                client, safe_symbol, tenant_scope
            )
            if not int_raw.empty:
                rolled = _rollup_int_strategy_to_summary_shape(int_raw)
                if not rolled.empty:
                    summary_for_strat = _supplement_summary_with_rolled(
                        summary_for_strat, rolled
                    )
    _cl_for_strat = closed_legs_pre_leg if not leg_param else closed_legs_df
    _eq_for_strat = closed_equity_pre_leg if not leg_param else closed_equity_df
    merged_strategy_df = _merge_position_strategy_breakdown(
        safe_symbol,
        summary_for_strat,
        _cl_for_strat,
        _eq_for_strat,
        strategy_components_df=int_raw,
    )
    if merged_strategy_df.empty and not current_df.empty:
        syn = _synthetic_open_strategy_from_current(current_df)
        if not syn.empty:
            merged_strategy_df = syn
    strategy_rows = (
        merged_strategy_df.to_dict(orient="records")
        if not merged_strategy_df.empty
        else []
    )

    # Disambiguate the Strategy Breakdown's Account column by tenant_id.
    # N physical accounts can share one broker `account` string (e.g. 5
    # SnapTrade "Schwab Account" tenants), so labeling off the account
    # string collapses them all to a single nickname (last-write-wins in
    # `_account_label_map`) — the page then renders 5 identical-looking
    # "Sara Investment" rows for what are really 5 distinct accounts
    # (Emmory / Sara 401k / Sara Investment / Cameron Investment /
    # Cameron 401k). Resolve the label off the broker-stable tenant_id so
    # each row shows its own nickname; fall back to the raw account label
    # when no per-tenant mapping exists (admin browsing, synthesized
    # cross-tenant closed rows that carry no tenant_id).
    _tenant_labels = _tenant_label_map_for_user(getattr(current_user, "id", None))
    for _sr in strategy_rows:
        _sr["total_premium_received"] = round(net_collected(
            _sr.get("total_premium_received"),
            _sr.get("total_premium_paid"),
            _sr.get("strategy"),
        ), 2)
        _tid = _sr.get("tenant_id")
        _lbl = _tenant_labels.get(_tid) if _tid else None
        _sr["account_display"] = _lbl or _norm_account_label(_sr.get("account"))
    if kpis and not leg_param and strategy_rows:
        kpis["premium_collected"] = round(sum(
            float(r.get("total_premium_received") or 0) for r in strategy_rows
        ), 2)

    # Open equity unrealized follows the close-based snapshot (same number
    # as Position Legs and the hero ledger). See
    # _pin_strategy_open_unrealized_to_snapshot.
    _pin_strategy_open_unrealized_to_snapshot(strategy_rows, current_df)
    open_strategy_labels = _unique_open_strategy_labels(strategy_rows)

    # ── Breakdown by type (equity / options / dividends) ──
    # Sums roll up across the selected legs (or the whole symbol when no
    # leg filter is active). Sources:
    #   - equity realized:    closed_equity_df (already leg-filtered)
    #   - equity unrealized:  current_df rows where instrument_type='Equity'
    #   - options realized:   closed_legs_df (already leg-filtered)
    #   - options unrealized: current_df rows where instrument_type in (Call, Put)
    #   - dividends:          int_dividend_events filtered by leg date range
    # See _compute_breakdown_by_type for the full contract.
    breakdown_rows = _compute_breakdown_by_type(
        client=client,
        safe_symbol=safe_symbol,
        tenant_scope=tenant_scope,
        closed_equity_df=closed_equity_df,
        closed_legs_df=closed_legs_df,
        current_df=current_df,
        leg_predicate=(_in_leg_range if (leg_param and _leg_ranges) else None),
        dividends_df=dividends_df,
    )

    # Fee drag (Sep 2026) — informational only, NOT folded into
    # breakdown_rows / bd_total. ``trades_df`` at this point is already
    # tenant-filtered and leg-filtered (same scope as the rows above), and
    # its ``fees`` column is the real per-fill broker fee (SnapTrade's
    # per-fill ``fee`` / Schwab CSV "Fees & Comm") — already netted into
    # each fill's ``amount``, and therefore already inside Realized above.
    # This is deliberately a caption under the card, not a new row: adding
    # it to the sum would double-subtract fees and trip the Hero/Breakdown/
    # chart-terminal reconciliation invariant this page is audited against.
    breakdown_fees_total = 0.0
    if trades_df is not None and not trades_df.empty and "fees" in trades_df.columns:
        breakdown_fees_total = float(
            pd.to_numeric(trades_df["fees"], errors="coerce").fillna(0).sum()
        )

    # Headline KPI used ``Σ positions_summary.total_dividend_income`` + realized
    # frames + unreal — but Breakdown-by-type / mart chart fold dividends from
    # ``int_dividend_events`` (synthesised ex-div × holdings etc.). Those streams
    # can materially diverge (~12k on BE Schwab •••0044): hero read low while
    # ledger + chart agreed. Pin the hero parts to that ledger so realized +
    # unrealized + dividends is the same total the card and the chart use.
    align_headline_kpis(kpis, breakdown_rows)

    breakdown_totals = _breakdown_footer(breakdown_rows)

    # Build chart data from pre-aggregated mart_daily_pnl
    chart_data = {"dates": [], "equity": [], "options": [], "dividends": [], "total": [], "underlying_price": [], "has_underlying_price": False}
    prices_through_date = None
    try:
        # chart_df was fetched in the parallel batch above (was a serial
        # ~2s BQ round trip here). Everything below is unchanged Python
        # post-processing on the same frame.
        chart_df = _filter_df_by_tenant_ids(chart_df, tenant_scope)
        chart_df = _narrow_mart_daily_pnl_chart_df_to_summary_tenant(
            chart_df, summary_for_chart if selected_strategy else summary_df
        )
        # Filter chart data by selected session date ranges and re-zero cumulative columns
        if leg_param and _leg_ranges and not chart_df.empty and "date" in chart_df.columns:
            chart_df["_d"] = pd.to_datetime(chart_df["date"]).dt.date
            chart_df = chart_df[chart_df["_d"].apply(_in_leg_range)].copy()
            chart_df = chart_df.drop(columns=["_d"])
            if not chart_df.empty:
                # Re-zero cumulative columns relative to the leg's
                # first day so the chart starts at $0 inside the
                # filtered window. ``cumulative_options_pnl`` is now
                # realize-on-close cumulative (see mart_daily_pnl
                # header) — its baseline subtraction still produces a
                # well-defined "delta during this leg" series.
                for cum_col in (
                    "cumulative_options_pnl",
                    "cumulative_dividends_pnl",
                    "cumulative_other_pnl",
                ):
                    if cum_col in chart_df.columns:
                        baseline = float(chart_df[cum_col].iloc[0] or 0)
                        chart_df[cum_col] = chart_df[cum_col].astype(float) - baseline
                # Open MTM and snapshot diagnostics cover ALL open
                # options for the symbol, not just those in the
                # selected leg. Zero them out so the chart's
                # within-leg series isn't inflated by other legs'
                # open contracts. Realized contributions inside the
                # leg window are still attributed via the rezeroed
                # cumulative.
                for col in (
                    "open_options_unrealized_pnl",
                    "option_market_value",
                    "option_cost_basis",
                ):
                    if col in chart_df.columns:
                        chart_df[col] = 0 if col == "open_options_unrealized_pnl" else None
        if not chart_df.empty:
            # Cache the computed chart payload keyed on the (tenant- and
            # leg-scoped) input frames + today. The equity P&L walk is a
            # heavy row-by-row Python state machine; on a warm cache we skip
            # it and only pay the vectorized fingerprint hash. Tenant-safe:
            # the key is a content hash of the already tenant-scoped inputs.
            _chart_key = (
                "pos_chart",
                str(date.today()),
                frame_fingerprint(chart_df, current_df),
            )
            with timed("chart"):
                chart_data = cached_payload(
                    _chart_key,
                    lambda: _build_chart_from_daily_pnl(chart_df, current_df),
                )
            # Latest date we have close_price for (from pipeline); user can run current_position_stock_price.py to refresh
            if "date" in chart_df.columns:
                prices_through_date = str(chart_df["date"].max())[:10]
    except Exception as exc:
        app.logger.exception(
            "position_detail chart query or build failed for %s: %s", safe_symbol, exc
        )

    # Prefer stg/leg when mart is unusably short — but NEVER replace a mart chart
    # whose terminal agrees with KPI with ``_cumulative_pnl_from_*`` substitutes.
    #
    # Those substitutes are legacy cash-close stepping (only closed legs / raw
    # stg HISTORY amounts): they omit open unrealized MTM, realize-on-close option
    # shape, ``int_dividend_events``, etc. After a Schwab sync, ``trades_pre_leg``
    # often spans *more calendar days than mart_daily_pnl* while the mart spine
    # still reconciles KPI + breakdown. The naive rule ``best_n > n_m`` then
    # threw away the correct mart series (~\$85k) for a truncated cash ladder
    # (~\$20k) — reconciliation invariant explosion (May 2026 BE).
    _chart_dates = chart_data.get("dates") or []
    n_m = len(_chart_dates)
    kp_ref = float(kpis.get("total_return") or 0) if kpis else None
    mart_term = _chart_data_terminal(chart_data)
    mart_chart = {
        key: (list(value) if isinstance(value, list) else value)
        for key, value in chart_data.items()
    }

    # Strategy views build fallback charts from the unfiltered fills and
    # closed legs, so a later comparison cannot prefer a short subset.
    chart_trades = story_seed_trades if selected_strategy else trades_pre_leg
    chart_closed_legs = (
        closed_legs_unfiltered if selected_strategy else closed_legs_pre_leg
    )
    chart_closed_equity = (
        closed_equity_unfiltered if selected_strategy else closed_equity_pre_leg
    )
    if not chart_trades.empty:
        # Same numbers as a direct call. The walk is pure in its inputs,
        # so a repeat view of this symbol skips it.
        _stg_key = (
            "pos_stg_chart",
            str(date.today()),
            frame_fingerprint(chart_trades, current_df),
        )
        ch_stg = cached_payload(
            _stg_key,
            lambda: _cumulative_pnl_from_stg_trades(chart_trades, current_df),
        )
    else:
        ch_stg = None
    n_stg = len(ch_stg["dates"]) if ch_stg and ch_stg.get("dates") else 0
    _leg_key = (
        "pos_leg_chart",
        str(date.today()),
        frame_fingerprint(chart_closed_legs, chart_closed_equity),
    )
    ch_leg = cached_payload(
        _leg_key,
        lambda: _cumulative_pnl_from_leg_closes(chart_closed_legs, chart_closed_equity),
    )
    n_leg = len(ch_leg["dates"]) if ch_leg and ch_leg.get("dates") else 0

    cands_src = []
    if ch_leg and n_leg >= 2:
        cands_src.append(("leg", ch_leg, n_leg))
    if ch_stg and n_stg >= 2:
        cands_src.append(("stg", ch_stg, n_stg))

    if cands_src:
        # Tie-break: prefer candidates with more x-points, leg path over stg.
        cands_src.sort(key=lambda t: (-t[2], 0 if t[0] == "leg" else 1))
        _, cand_data, best_n = cands_src[0]
        cand_term = _chart_data_terminal(cand_data)
        mart_useless = n_m <= 2
        substitute = False

        if mart_useless:
            # Mart spine is insufficient — pick whichever substitute lands closest to
            # KPI (prefer longer tie-break among equally-close substitutes).
            if kp_ref is not None:
                scored = []
                for _nm, cd, bn in cands_src:
                    g = abs(_chart_data_terminal(cd) - kp_ref)
                    scored.append((g, -bn, 0 if _nm == "leg" else 1, cd))
                scored.sort(key=lambda z: z[:3])
                chart_data = scored[0][3]
            else:
                chart_data = cand_data
        elif kp_ref is not None:
            gap_mart_k = abs(mart_term - kp_ref)
            gap_cand_k = abs(cand_term - kp_ref)
            materially_better_cand = gap_cand_k + 5 < gap_mart_k
            extended_but_not_worse = (
                best_n > n_m
                and gap_cand_k <= gap_mart_k + CHART_SUBSTITUTION_KPI_MARGIN
                and gap_cand_k
                <= max(250.0, 0.01 * max(abs(kp_ref), 1.0))
            )
            substitute = materially_better_cand or extended_but_not_worse
            # Never discard a KPI-aligned mart spine for cash-flow substitutes that
            # miss open unreal / realize-on-close / synthesized dividends (~\$65k on BE).
            if substitute and gap_cand_k > gap_mart_k + CHART_SUBSTITUTION_KPI_MARGIN:
                substitute = False
            if substitute:
                chart_data = cand_data

    # Chart.js needs at least two x values to draw a line; a single mart day
    # (e.g. new option leg) would otherwise show only a blank chart.
    _chart_dates = chart_data.get("dates") or []
    if kpis and (not _chart_dates or len(_chart_dates) < 2):
        chart_data = _synthetic_cumulative_pnl_for_position(
            kpis, sessions_list, leg_param, selected_legs, current_df
        )

    if kpis:
        _align_position_pnl_chart_with_kpi(chart_data, kpis)
        # The daily chart is the whole symbol. Snapping its last point to a
        # strategy-filtered headline draws the full book, then jumps.
        if not selected_strategy:
            _snap_position_chart_terminal_to_breakdown(
                chart_data, breakdown_rows
            )

    # Strategy views keep the whole-symbol daily chart, including the same
    # point count and price line as the unfiltered page.
    chart_data = select_position_chart(
        mart_chart, chart_data, strategy_filtered=bool(selected_strategy)
    )

    # Trade history rows
    trades_for_table = trades_df.copy()
    if "trade_date" in trades_for_table.columns:
        trades_for_table["trade_date"] = trades_for_table["trade_date"].astype(str)
    trades = trades_for_table.to_dict(orient="records") if not trades_for_table.empty else []
    # Disambiguate each trade's Account cell by tenant_id (same reason as the
    # Strategy Breakdown — all of a user's "Schwab Account" tenants share one
    # broker label). `_tenant_labels` was built above for strategy_rows.
    _fill_today = user_local_today()
    for _t in trades:
        _tid = _t.get("tenant_id")
        _t["account_display"] = (
            (_tenant_labels.get(_tid) if _tid else None)
            or _norm_account_label(_t.get("account"))
        )
        _present_fill(_t, _fill_today)
    trades = collapse_raw_trade_log(trades)

    # Current positions
    current_positions = current_df.to_dict(orient="records") if not current_df.empty else []
    for _p in current_positions:
        _tid = _p.get("tenant_id")
        _p["account_display"] = (
            (_tenant_labels.get(_tid) if _tid else None)
            or _norm_account_label(_p.get("account"))
        )

    # ── Closed option legs (with cost/proceeds) ──
    closed_legs_list = []
    if not closed_legs_df.empty:
        closed_legs_list = closed_legs_df.sort_values("close_date").to_dict(orient="records")
        for r in closed_legs_list:
            r["open_date"] = str(r["open_date"]) if pd.notna(r.get("open_date")) else ""
            r["close_date"] = str(r["close_date"]) if pd.notna(r.get("close_date")) else ""
            r["total_pnl"] = round(float(r.get("total_pnl") or 0), 2)

    # ── Closed equity legs ──
    closed_equity_list = []
    if not closed_equity_df.empty:
        closed_equity_list = closed_equity_df.sort_values("close_date").to_dict(orient="records")
        for r in closed_equity_list:
            r["open_date"] = str(r["open_date"]) if pd.notna(r.get("open_date")) else ""
            r["close_date"] = str(r["close_date"]) if pd.notna(r.get("close_date")) else ""
            r["realized_pnl"] = round(float(r.get("realized_pnl") or 0), 2)

    # ── Trade Outcomes ──
    trade_outcomes = []
    for leg in closed_legs_list:
        direction = str(leg.get("direction") or "")
        o_cost, o_proceeds, o_pnl = _option_leg_cost_proceeds(leg)
        o_return = _option_return_pct(leg, o_pnl)
        trade_outcomes.append({
            "trade_symbol": leg.get("trade_symbol"),
            "strategy": leg.get("strategy") or "",
            "direction": direction,
            "close_type": str(leg.get("close_type") or ""),
            "open_date": leg.get("open_date") or "",
            "close_date": leg.get("close_date") or "",
            "days_held": leg.get("days_in_trade"),
            "quantity": leg.get("quantity"),
            "cost": round(o_cost, 2),
            "proceeds": round(o_proceeds, 2),
            "pnl": round(o_pnl, 2),
            "return_pct": o_return,
            "is_winner": (
                True if round(o_pnl, 2) > 0
                else False if round(o_pnl, 2) < 0
                else None
            ),
            "type": "option",
            "tenant_id": leg.get("tenant_id"),
            "account": str(leg.get("account") or "").strip(),
            "premium_received": leg.get("premium_received"),
            "premium_paid": leg.get("premium_paid"),
            "option_expiry": str(leg.get("option_expiry") or "")[:10],
            "option_strike": leg.get("option_strike"),
            "option_type": leg.get("option_type"),
            "underlying": leg.get("symbol"),
        })
    for leg in closed_equity_list:
        eq_proceeds = float(leg.get("sell_proceeds") or 0)
        eq_cost = float(leg.get("cost_basis") or 0)
        eq_pnl = float(leg.get("realized_pnl") or 0)
        eq_return = round(eq_pnl / eq_cost * 100, 1) if eq_cost else None
        od = leg.get("open_date") or ""
        cd = leg.get("close_date") or ""
        try:
            days = (pd.to_datetime(cd) - pd.to_datetime(od)).days if od and cd else None
        except Exception:
            days = None
        trade_outcomes.append({
            "trade_symbol": leg.get("trade_symbol") or symbol,
            "strategy": leg.get("description") or "Equity Sold",
            "direction": "Sold",
            "close_type": "Sold",
            "open_date": od,
            "close_date": cd,
            "days_held": days,
            "quantity": leg.get("quantity"),
            "cost": round(eq_cost, 2),
            "proceeds": round(eq_proceeds, 2),
            "pnl": round(eq_pnl, 2),
            "return_pct": eq_return,
            "is_winner": (
                True if round(eq_pnl, 2) > 0
                else False if round(eq_pnl, 2) < 0
                else None
            ),
            "type": "equity",
            "session_id": leg.get("session_id"),
            "tenant_id": leg.get("tenant_id"),
            "account": str(leg.get("account") or "").strip(),
        })
    trade_outcomes.sort(key=lambda x: x.get("close_date") or "", reverse=True)
    for _o in trade_outcomes:
        _tid = _o.get("tenant_id")
        _o["account_display"] = (
            (_tenant_labels.get(_tid) if _tid else None)
            or _norm_account_label(_o.get("account"))
        )
        _o["quantity_display"] = _format_share_qty(_o.get("quantity"))

    # Attach raw transactions to each outcome for drill-down
    # Build session date range lookup for scoping equity trades
    _session_ranges = {}
    for s in sessions_list:
        sid = s.get("session_id")
        if sid is not None:
            s_od = pd.to_datetime(s["open_date"]).date() if s.get("open_date") else None
            s_ltd = pd.to_datetime(s["last_trade_date"]).date() if s.get("last_trade_date") else None
            s_open = str(s.get("status", "")).strip().lower() == "open"
            _session_ranges[sid] = (s_od, s_ltd if not s_open else date.today())

    trades_by_symbol = {}
    for t in trades:
        ts = str(t.get("trade_symbol") or "")
        trades_by_symbol.setdefault(ts, []).append(t)

    for o in trade_outcomes:
        ts = str(o.get("trade_symbol") or "")
        if o["type"] == "option":
            matching = trades_by_symbol.get(ts, [])
        else:
            sid = o.get("session_id")
            s_range = _session_ranges.get(sid)
            matching = _equity_raw_trades_for_partial_close_outcome(
                trades,
                trade_symbol=ts,
                account=str(o.get("account") or "").strip(),
                session_range=s_range,
                close_milestone=o.get("close_date"),
            )
        o["raw_trades"] = matching

    trade_outcomes = repair_snapshot_option_outcomes(trade_outcomes, trades)

    # Assign leg numbers to trade outcomes and open positions
    def _date_to_leg(d_str):
        """Return display_leg number for a date string, or None.
        Prefers equity sessions over orphan (options-only) sessions to avoid
        the orphan's wide date range swallowing trades that belong to a real session."""
        if not d_str or not sessions_list:
            return None
        try:
            d = pd.to_datetime(d_str).date()
        except Exception:
            return None
        # First pass: check equity sessions (non-orphan)
        for s in sessions_list:
            if s.get("options_only"):
                continue
            s_od = pd.to_datetime(s["open_date"]).date() if s.get("open_date") else None
            s_ltd = pd.to_datetime(s["last_trade_date"]).date() if s.get("last_trade_date") else None
            s_open = str(s.get("status", "")).strip().lower() == "open"
            s_end = s_ltd if not s_open else date.today()
            if s_od and s_end and s_od <= d <= s_end:
                return s["display_leg"]
        # Second pass: fall back to orphan (options-only) sessions
        for s in sessions_list:
            if not s.get("options_only"):
                continue
            s_od = pd.to_datetime(s["open_date"]).date() if s.get("open_date") else None
            s_ltd = pd.to_datetime(s["last_trade_date"]).date() if s.get("last_trade_date") else None
            s_end = s_ltd or date.today()
            if s_od and s_end and s_od <= d <= s_end:
                return s["display_leg"]
        return None

    for o in trade_outcomes:
        o["leg_num"] = _date_to_leg(o.get("open_date") or o.get("close_date"))
    # ``int_closed_equity_legs`` emits one outcome row per sell inside the same
    # equity chapter; merged ``int_position_legs`` assigns one display leg for that
    # whole span → every partial closure gets the SAME leg_num. Label partials so
    # it reads as intentional (one chapter, sequential exits), not buggy duplication.
    _eq_sess = {}
    for o in trade_outcomes:
        if o.get("type") != "equity" or o.get("session_id") is None:
            continue
        k = (o.get("account"), o["session_id"])
        _eq_sess.setdefault(k, []).append(o)
    for lst in _eq_sess.values():
        lst_chrono = sorted(lst, key=lambda x: x.get("close_date") or "")
        n = len(lst_chrono)
        for i, o in enumerate(lst_chrono, start=1):
            o["equity_partial_ix"] = i
            o["equity_partial_n"] = n
    _annotate_open_legs(current_positions, sessions_list, symbol, trades=trades)
    current_positions, _expired_options = promote_expired_snapshot_options(
        current_positions, trades, symbol=symbol,
    )
    for _o in _expired_options:
        _tid = _o.get("tenant_id")
        _o["account_display"] = (
            (_tenant_labels.get(_tid) if _tid else None)
            or _o.get("account_display")
            or _norm_account_label(_o.get("account"))
        )
        _o["quantity_display"] = _format_share_qty(_o.get("quantity"))
        _o["leg_num"] = _date_to_leg(_o.get("open_date") or _o.get("close_date"))
    trade_outcomes.extend(_expired_options)

    # ── Option matrices (DTE × Strike Distance heatmap) ──
    # (tenant scope already narrowed matrix_df to the selected account's tenant)
    # Filter matrix by selected legs (date range overlap via trade_symbol matching closed legs)
    if leg_param and _leg_ranges and not matrix_df.empty:
        filtered_trade_syms = set(r.get("trade_symbol") for r in closed_legs_list)
        if "trade_symbol" in matrix_df.columns:
            matrix_df = matrix_df[matrix_df["trade_symbol"].isin(filtered_trade_syms)]
    # matrix_df is tenant-scoped to the current ?account/?tenant selection
    # upstream, so the matrices honor the filter by construction.
    with timed("matrix"):
        option_matrices = (
            _build_option_matrices(matrix_df, symbol) if not matrix_df.empty else []
        )

    # Available accounts for filter. Non-admin: the full disambiguated
    # account set so each physical account (incl. colliding "Schwab
    # Account"s) is selectable even after tenant scope narrowed the data
    # to one. Admin: data-derived (summary may be empty for open-only lots).
    if user_accounts:
        all_accounts = sorted(user_accounts)
    elif not summary_df.empty and "account" in summary_df.columns:
        all_accounts = sorted(summary_df["account"].dropna().unique())
    elif not current_df.empty and "account" in current_df.columns:
        all_accounts = sorted(current_df["account"].dropna().unique())
    else:
        all_accounts = []

    # Sector / subsector: take the first non-Unknown value we can find from
    # either summary or current. Both sources are joined to stg_symbol_metadata
    # in dbt, so they should agree — falling through is just defensive.
    def _first_nonempty(df_, col):
        if df_ is None or df_.empty or col not in df_.columns:
            return ""
        vals = df_[col].dropna().astype(str).str.strip()
        vals = vals[(vals != "") & (vals.str.lower() != "unknown")]
        if vals.empty:
            # Fall back to whatever we have, including 'Unknown', so the UI
            # can still render a label rather than nothing.
            any_vals = df_[col].dropna().astype(str).str.strip()
            return any_vals.iloc[0] if not any_vals.empty else ""
        return vals.iloc[0]

    symbol_sector = _first_nonempty(summary_df, "sector") or _first_nonempty(current_df, "sector")
    symbol_subsector = _first_nonempty(summary_df, "subsector") or _first_nonempty(current_df, "subsector")
    from app.sector_labels import (
        classify_symbol,
        display_company_name,
        strategies_are_crypto,
    )
    page_strategies = []
    if summary_df is not None and not summary_df.empty and "strategy" in summary_df.columns:
        page_strategies = summary_df["strategy"].tolist()
    elif strategy_rows:
        page_strategies = [row.get("strategy") for row in strategy_rows]
    page_strategy = "Crypto" if strategies_are_crypto(page_strategies) else None
    symbol_sector, symbol_subsector = classify_symbol(
        symbol, symbol_sector, symbol_subsector, strategy=page_strategy,
    )
    symbol_company = _first_nonempty(summary_df, "company_name") or _first_nonempty(current_df, "company_name")
    if page_strategy:
        symbol_company = display_company_name(symbol, symbol_company, strategy=page_strategy)

    # Next-earnings pill for the hero. dict form: {"date": "YYYY-MM-DD",
    # "display": "Tue Jun 15", "days_until": 28} or None if the symbol
    # has no upcoming earnings (ETFs, indices, crypto, or a symbol whose
    # last yfinance fetch returned no calendar). Template hides the pill
    # entirely when None — no "NaT" / "None" leaks to the UI.
    symbol_next_earnings = None
    try:
        if earnings_df is not None and not earnings_df.empty:
            erow = earnings_df.iloc[0]
            ed = erow.get("next_earnings_date")
            if ed is not None and not (hasattr(ed, "__float__") and pd.isna(ed)):
                ed_date = ed.date() if hasattr(ed, "date") and not isinstance(ed, date) else ed
                # Day count vs the USER's today (profile tz), not SQL's UTC
                # CURRENT_DATE() — see POSITION_EARNINGS_QUERY comment.
                try:
                    days_until = (ed_date - user_local_today()).days
                except TypeError:
                    days_until = None
                if days_until is None or days_until >= 0:
                    symbol_next_earnings = {
                        "date": ed_date.strftime("%Y-%m-%d") if hasattr(ed_date, "strftime") else str(ed_date)[:10],
                        "display": ed_date.strftime("%a %b %-d") if hasattr(ed_date, "strftime") else str(ed_date)[:10],
                        "days_until": days_until,
                    }
    except Exception:
        symbol_next_earnings = None

    # Cross-source reconciliation invariant.
    #
    # Σ strategy_rows.total_pnl is NOT a reliable ledger rollup — attribution
    # spreads equity realization across strategies (Wheel, CSP, Dividend/Buy &
    # Hold, …). Summing labeled rows may disagree with ledger paths while still
    # being "correct by label" (May 2026 BE: breakdown ≈ chart; strategy rows
    # lower by ~ dividends + equity credited elsewhere).
    #
    # Compare three full-symbol measures grounded in fills + mart spine:
    #   - Hero KPI total_return — realized (+ unreal + Σ summary dividends).
    #   - Breakdown by Type — Σ equity/options/dividend rollups above Strategy.
    #   - Chart terminal — mart_daily_pnl walk.
    #
    # Partition drift (Σ strategies vs KPI) logs at INFO for debugging only.
    invariant_warning = None
    try:
        strategy_partition_sum = round(
            sum(float(r.get("total_pnl") or 0) for r in strategy_rows), 2
        )
        kpi_total = round(float(kpis.get("total_return") or 0), 2) if kpis else 0.0
        # ``breakdown_rows`` dicts come from ``_compute_breakdown_by_type``,
        # which emits ``"total"`` (not ``"total_pnl"`` — that key belongs to the
        # strategy_rows shape from positions_summary).
        bt_total = round(sum(float(r.get("total") or 0) for r in breakdown_rows), 2)
        chart_terminal = round(float((chart_data.get("total") or [0.0])[-1] or 0.0), 2)
        if abs(strategy_partition_sum - kpi_total) > 1.0:
            app.logger.info(
                "position_detail strategy partition sum vs KPI: %s/%s "
                "partition=%.2f kpi=%.2f (labels need not match ledger rollups)",
                selected_account or "ALL",
                safe_symbol,
                strategy_partition_sum,
                kpi_total,
            )
        # Skip when the by-type card didn't render — nothing to reconcile.
        if breakdown_rows:
            worst_gap = max(
                abs(kpi_total - bt_total),
                abs(bt_total - chart_terminal),
                abs(kpi_total - chart_terminal),
            )
            if worst_gap > 1.0:
                invariant_warning = {
                    "hero_total_return": kpi_total,
                    "breakdown_by_type_total": bt_total,
                    "chart_terminal": chart_terminal,
                    "worst_gap": round(worst_gap, 2),
                }
                app.logger.warning(
                    "position_detail invariant: %s/%s ledger totals disagree — "
                    "kpi=%.2f, breakdown_by_type=%.2f, chart_terminal=%.2f (gap=%.2f)",
                    selected_account or "ALL",
                    safe_symbol,
                    kpi_total,
                    bt_total,
                    chart_terminal,
                    worst_gap,
                )
    except Exception as exc:
        # Invariant computation must never break the page render. Log and move
        # on — the worst case here is "no canary" not "broken page".
        app.logger.exception(
            "position_detail invariant calc failed for %s: %s", safe_symbol, exc
        )

    # Build the symbol tab strip payload from the lightweight `tabs_df`
    # rollup. One row per (symbol) — when the user spans multiple accounts we
    # collapse so each ticker shows up once in the strip with combined P&L
    # and trade count, and "open" wins over "closed" for the dot.
    # Paper rows stay out unless this scope named that paper account, so a
    # symbol held in both books lands on the real account.
    from app.paper_accounts import drop_unselected_paper_rows
    tabs_df = drop_unselected_paper_rows(tabs_df, tenant_scope, _broker_rows)
    tabs = []
    if not tabs_df.empty:
        tdf = tabs_df.copy()
        for col in ("total_return", "num_trades"):
            if col in tdf.columns:
                tdf[col] = pd.to_numeric(tdf[col], errors="coerce").fillna(0)
        if "has_open_leg" in tdf.columns:
            tdf["has_open_leg"] = pd.to_numeric(tdf["has_open_leg"], errors="coerce").fillna(0).astype(int)
        # Collapse to one row per symbol across the in-scope accounts.
        agg_funcs = {
            "total_return": "sum",
            "num_trades": "sum",
            "has_open_leg": "max",
        }
        if "strategies_pipe" in tdf.columns:
            agg_funcs["strategies_pipe"] = lambda s: "|".join(sorted({
                p for v in s.dropna() for p in str(v).split("|") if p
            }))
        if "tenant_id" in tdf.columns:
            tdf["account"] = tdf.apply(
                lambda r: _account_display_for(
                    str(r.get("tenant_id") or "").strip() or None,
                    r.get("account"),
                ),
                axis=1,
            )
        if "account" in tdf.columns:
            agg_funcs["account"] = lambda s: ", ".join(sorted({str(v) for v in s.dropna() if str(v).strip()}))
        rolled = tdf.groupby("symbol", as_index=False).agg(agg_funcs)
        rolled = rolled.sort_values("total_return", ascending=False)
        for r in rolled.to_dict(orient="records"):
            strats_pipe = str(r.get("strategies_pipe") or "")
            tabs.append({
                "symbol": r.get("symbol"),
                "account": r.get("account") or "",
                "total_return": round(float(r.get("total_return") or 0.0), 2),
                "num_trades": int(r.get("num_trades") or 0),
                "status": "Open" if int(r.get("has_open_leg") or 0) else "Closed",
                "strategies": [s for s in strats_pipe.split("|") if s] if strats_pipe else [],
            })

    # Tab strip uses navigate-mode anchors. Preserve the complete applied
    # account/group scope; keeping only the legacy ?account= label widened
    # ?tenants= / ?groups= views back to every owned tenant on the next tab.
    tab_qs = _position_tab_scope_suffix()

    # ── "History starts here" disclosure ─────────────────────────────
    # One row per account whose imported history begins mid-position
    # (int_opening_balances synthesized an opening fill). The share count
    # is provable; the COST is estimated — the banner says which method
    # priced it and offers the CSV-upload path to replace the estimate
    # with real fills. Already tenant-filtered above.
    opening_balances = []
    try:
        if opening_df is not None and not opening_df.empty:
            for _, ob in opening_df.iterrows():
                qty = float(ob.get("opening_qty") or 0.0)
                if qty <= 0:
                    continue
                opening_balances.append({
                    "tenant_id": str(ob.get("tenant_id") or "").strip() or None,
                    "account": _account_display_for(
                        str(ob.get("tenant_id") or "").strip() or None,
                        ob.get("account"),
                    ),
                    "qty": round(qty, 2),
                    "first_trade_date": ob.get("first_trade_date"),
                    "est_cost": round(abs(float(ob.get("est_amount") or 0.0)), 2),
                    "price_source": str(ob.get("price_source") or ""),
                })
    except Exception as exc:
        app.logger.warning("opening-balance banner build failed for %s: %s", symbol, exc)
        opening_balances = []

    # ── If held to expiration: one price path per closed option ──────
    # Reuses int_option_exit_quality (the hindsight dollar) plus the
    # underlying's daily closes and, when the snapshot history has them,
    # daily option marks. Open contracts are not in that grain.
    held_charts = []
    try:
        _held_exec = _filter_df_by_tenant_ids(execution_df, tenant_scope)
        _held_exec = _filter_execution_review_to_leg(
            _held_exec,
            leg_filter_active=bool(leg_param),
            leg_ranges=_leg_ranges,
            leg_predicate=_in_leg_range,
        )
        held_charts = build_held_charts(
            _held_exec,
            underlying_closes_df,
            option_marks_df,
            label_for=_account_display_for,
        )
        stamp_held_column(held_charts, trade_outcomes)
        held_charts = expand_held_round_trips(held_charts, trade_outcomes)
    except Exception as exc:
        app.logger.warning("held-to-expiry chart build failed for %s: %s", symbol, exc)
        held_charts = []
    held_summary = held_page_summary(held_charts)
    # Verticals are one row: net credit, width, and one win/loss. The long
    # protective leg stays inside the expand, not as its own red loss.
    trade_outcomes = group_vertical_spreads(trade_outcomes)
    annotate_strategy_structures(strategy_rows, trade_outcomes)
    # Win rate stays the positions_summary counts. The Positions list
    # reads the same columns, so the header and the list cannot diverge.

    # ── Story mode: narrative timeline + chart event markers ─────────
    # Built from the ALREADY tenant- and leg-filtered trades_df; dividends
    # get the same tenant + leg treatment here (the raw batch frame is
    # unfiltered — _compute_breakdown_by_type filters its own copy).
    try:
        _story_div_df = _filter_df_by_tenant_ids(
            dividends_df if dividends_df is not None else pd.DataFrame(),
            tenant_scope,
        )
        if leg_param and not _story_div_df.empty and "trade_date" in _story_div_df.columns:
            _story_div_df = _story_div_df.copy()
            _story_div_df["_d"] = pd.to_datetime(_story_div_df["trade_date"]).dt.date
            _story_div_df = _story_div_df[_story_div_df["_d"].apply(_in_leg_range)]
        # Execution review: after-the-fact verdicts graded in dbt
        # (int_option_exit_quality). Tenant-filtered like every other
        # frame and leg-filtered like the story itself; otherwise the
        # summary can claim dollars from a different position chapter.
        _exec_df = _filter_df_by_tenant_ids(execution_df, tenant_scope)
        _exec_df = _filter_execution_review_to_leg(
            _exec_df,
            leg_filter_active=bool(leg_param),
            leg_ranges=_leg_ranges,
            leg_predicate=_in_leg_range,
        )
        _exit_notes = _execution_exit_notes(_exec_df)
        with timed("story"):
            story_days, story_markers, story_stats = build_position_story(
                trades_df,
                _story_div_df,
                chart_data,
                splits_df=splits_df,
                seed_trades_df=story_seed_trades,
                exit_notes=_exit_notes,
                label_map=_tenant_label_map,
            )
            attach_realized_pnl(
                story_days,
                close_pnl_by_day(
                    closed_legs_df,
                    "close_date",
                    "total_pnl",
                    grain_cols=("tenant_id", "account", "trade_symbol"),
                ),
                close_pnl_by_day(
                    closed_equity_df,
                    "close_date",
                    "realized_pnl",
                    grain_cols=("tenant_id", "account", "session_id"),
                ),
            )
            story_head = story_header(story_stats)
        # The mirror prologue: how this position was traded + where it
        # sits in the trader's book. Rank comes from the tab-strip rollup
        # (already tenant-scoped) so the mirror needs no extra query.
        book_rank, book_size = None, None
        ranked = sorted(
            (t for t in tabs if t.get("total_return") is not None),
            key=lambda t: t["total_return"], reverse=True,
        )
        for i, t in enumerate(ranked):
            if str(t.get("symbol") or "").upper() == symbol.upper():
                book_rank, book_size = i + 1, len(ranked)
                break
        # Same facts as the old prose mirror: fingerprint tiles, book
        # rank, and the graded early-exit callout. Each piece is omitted
        # when its data is absent.
        story_summary = compose_story_summary(story_stats, book_rank, book_size)
        story_callout = _symbol_execution_callout(_exec_df)
    except Exception as exc:
        app.logger.warning("position story build failed for %s: %s", symbol, exc)
        story_days, story_markers = [], []
        story_head = None
        story_summary = None
        story_callout = None

    # Covered-call / wheel runs use the tenant-scoped fill stream from
    # before the leg filter, so clicking one leg does not split a cycle
    # into a share piece and a call piece. Inferred opening balances restore
    # shares acquired before the broker's history window. The whole-run
    # net subtracts broker fees; each call's amount stays the premium.
    covered_call_runs = []
    try:
        covered_call_runs = build_covered_call_runs(
            trades_pre_leg,
            current_df=covered_call_current,
            splits_df=splits_df,
            opening_df=opening_df,
            as_of=user_local_today(),
            label_map=_tenant_label_map,
        )
    except Exception as exc:
        app.logger.warning("covered call runs failed for %s: %s", symbol, exc)
        covered_call_runs = []

    # _stats set once near the top (right after the initial query batch);
    # reused here and after render_template below.
    if _stats is not None:
        _stats.add_step("compute", (time.perf_counter() - _compute_t0) * 1000.0)
    _render_t0 = time.perf_counter()
    open_strategy_names = unique_open_strategy_names(strategy_rows)
    chart_read = None
    try:
        from app.llm_access import user_can_use_paid_llm
        from app.position_chart_read import (
            load_chart_read,
            review_brief,
            store_chart_brief,
            visible_chart_read,
        )

        _brief = review_brief(story_markers)
        if _brief:
            _scope_ids = ",".join(sorted(str(t) for t in (tenant_scope or [])))
            _scope = f"{_scope_ids}|{leg_param or ''}"
            _digest = store_chart_brief(
                current_user.id, symbol, _scope, _brief, "",
            )
            _saved = load_chart_read(current_user.id, symbol, _scope, _digest) or {}
            _body = (_saved.get("body") or "").strip()
            _unlocked = user_can_use_paid_llm(current_user.id)
            _lead, _rest = visible_chart_read(_body, unlocked=_unlocked)
            chart_read = {
                "lead": _lead or "Reading this chart…",
                "rest": _rest,
                "digest": _digest,
                "scope": _scope,
                "pending": not _body,
                "locked": not _unlocked,
                # The button is an upsell for a withheld remainder. An
                # entitled user (paid AI add-on) never sees it. A locked
                # user does not see it until a read actually exists —
                # "read the rest" with an empty body is not a remainder.
                "show_upgrade": (not _unlocked) and bool(_body),
            }
    except Exception as exc:
        app.logger.warning("chart read prep failed for %s: %s", symbol, exc)
        chart_read = None
    _direction_by_symbol = {}
    for _leg in closed_legs_list:
        _tsym = str(_leg.get("trade_symbol") or "").strip()
        _direction = str(_leg.get("direction") or "").strip()
        if _tsym and _direction:
            _direction_by_symbol[_tsym] = _direction
    for _trade in trades:
        if str(_trade.get("action") or "") != "option_exercised":
            continue
        _tsym = str(_trade.get("trade_symbol") or "").strip()
        if _tsym in _direction_by_symbol:
            _trade["direction"] = _direction_by_symbol[_tsym]
    history_before_open = closing_without_an_open(trades)
    history_hint = None
    if kpis and kpis.get("first_trade") and tenant_scope:
        try:
            from app.accounts_page import _account_connected_on
            history_hint = history_window_hint(
                _account_connected_on(tenant_scope), kpis.get("first_trade")
            )
        except Exception:
            app.logger.exception(
                "position history hint failed for %s", safe_symbol
            )
            history_hint = None
    beginner_trades = []
    try:
        from app.paper_practice import beginner_readouts
        beginner_trades = beginner_readouts(tenant_scope, symbol)
    except Exception as exc:
        app.logger.warning("beginner readout on %s failed: %s", symbol, exc)
        beginner_trades = []
    all_in_costs = []
    try:
        from app.all_in_cost import position_all_in_costs
        all_in_costs = position_all_in_costs(
            trades_pre_leg,
            covered_call_current,
            opening_balances,
            splits_df,
            label_for=_account_display_for,
            symbol=symbol,
        )
    except Exception:
        app.logger.exception("all-in cost failed for %s", safe_symbol)
        all_in_costs = []
    _align_structure_names(strategy_rows, option_matrices)
    _show_all = request.args.get("show") == "all"
    trade_outcomes, legs_hidden = _limited_rows(
        trade_outcomes, _LEGS_PAGE, _show_all)
    trades, log_hidden = _limited_rows(trades, _LOG_PAGE, _show_all)
    _review_days = [
        item for item in (story_days or [])
        if isinstance(item, dict) and item.get("type") == "day"
    ]
    if not _show_all and len(_review_days) > _REVIEW_PAGE:
        _keep = {id(item) for item in _review_days[-_REVIEW_PAGE:]}
        review_hidden = len(_review_days) - _REVIEW_PAGE
        story_days = [
            item for item in story_days
            if not isinstance(item, dict)
            or item.get("type") != "day"
            or id(item) in _keep
        ]
    else:
        review_hidden = 0
    resp = make_response(render_template(
        "position_detail.html",
        title=symbol,
        paper_orders=paper_orders,
        beginner_trades=beginner_trades,
        symbol=symbol,
        open_strategy_names=open_strategy_names,
        kpis=kpis,
        overall_status=overall_status,
        strategy_rows=strategy_rows,
        open_strategy_labels=open_strategy_labels,
        breakdown_rows=breakdown_rows,
        breakdown_totals=breakdown_totals,
        breakdown_fees_total=round(breakdown_fees_total, 2),
        trades=trades,
        log_hidden=log_hidden,
        strategy_excluded_fills=strategy_excluded_fills,
        legs_hidden=legs_hidden,
        review_hidden=review_hidden,
        history_before_open=history_before_open,
        history_hint=history_hint,
        trade_outcomes=trade_outcomes,
        current_positions=current_positions,
        option_matrices=option_matrices,
        sessions=sessions_list,
        legs_by_account=legs_by_account,
        all_user_tags=all_user_tags,
        account_toggles=account_toggles,
        tenants_param=tenants_param,
        share_tenants=share_tenants,
        selected_legs=selected_legs,
        leg_param=leg_param,
        chart_data_json=json.dumps(_chart_data_for_json(chart_data)),
        story_days=story_days,
        story_markers_json=json.dumps(story_markers),
        story_summary=story_summary,
        story_callout=story_callout,
        story_header=story_head,
        story_realized=_story_realized_footer(breakdown_rows),
        story_share_label="Coins" if _is_crypto else "Shares",
        covered_call_runs=covered_call_runs,
        held_charts=held_charts,
        held_summary=held_summary,
        has_underlying_price=chart_data.get("has_underlying_price", False),
        prices_through_date=prices_through_date,
        accounts=all_accounts,
        selected_account=selected_account,
        selected_strategy=selected_strategy,
        symbol_sector=symbol_sector,
        symbol_subsector=symbol_subsector,
        symbol_company=symbol_company,
        symbol_next_earnings=symbol_next_earnings,
        invariant_warning=invariant_warning,
        opening_balances=opening_balances,
        all_in_costs=all_in_costs,
        viewer_is_admin=is_admin(current_user.username),
        tabs=tabs,
        active_symbol=symbol,
        tab_href_base="/position/",
        tab_href_suffix=tab_qs,
        mode="navigate",
        first_visit=first_visit,
        chart_read=chart_read,
    ))
    if _stats is not None:
        _stats.add_step("render", (time.perf_counter() - _render_t0) * 1000.0)
    if first_visit:
        resp.set_cookie(
            "ht_pd_seen", "1",
            max_age=60 * 60 * 24 * 365 * 2,
            httponly=True, samesite="Lax", secure=not app.debug,
        )
    return resp


@app.route("/position/<symbol>/chart-read", methods=["POST"])
@login_required
# A position page posts this on load. 3/minute and 10/hour 429'd the
# second or third symbol in one sitting (RKLB, then KLAC). Browsing a
# book of symbols has to fit; the brief is cached after the first write.
@limiter.limit("30 per minute; 200 per hour")
def position_chart_read(symbol):
    """Generate the chart read and return only the caller-visible portion.

    The brief was stored when the page rendered, from the chart already on
    screen. The paid remainder never crosses the response boundary for a
    locked user.
    """
    from app.db import execute, release_request_connection
    from app.llm_access import user_can_use_paid_llm
    from app.position_chart_read import (
        chart_body_within,
        load_chart_read,
        visible_chart_read,
    )

    digest = (request.form.get("digest") or "").strip()[:64]
    scope = (request.form.get("scope") or "").strip()[:800]
    if not digest:
        return jsonify(ok=False, hide=True), 400
    try:
        row = load_chart_read(current_user.id, symbol, scope, digest)
    except Exception:
        app.logger.exception("chart read load failed for %s", symbol)
        return jsonify(ok=False, hide=True, lead="", body="")
    if not row:
        return jsonify(ok=False, hide=True), 404
    body = (row.get("body") or "").strip()
    if not body:
        try:
            facts = json.loads(row.get("brief") or "{}")
        except json.JSONDecodeError:
            facts = {}
        # The model call sits between two queries. Drop the request
        # socket first so a slow vendor response cannot leave the later
        # UPDATE blocked on a dead connection.
        release_request_connection()
        try:
            body = chart_body_within(facts) or ""
        except Exception:
            app.logger.exception("chart read generation failed for %s", symbol)
            body = ""
        if body:
            try:
                execute(
                    """
                    UPDATE position_chart_reads
                    SET body = %s, generated_at = NOW()
                    WHERE user_id = %s AND symbol = %s AND scope = %s AND brief_hash = %s
                    """,
                    (body, current_user.id, symbol.upper(), scope, digest),
                )
            except Exception:
                app.logger.exception("chart read cache write failed for %s", symbol)
    try:
        unlocked = user_can_use_paid_llm(current_user.id)
    except Exception:
        app.logger.exception("chart read unlock check failed for %s", symbol)
        unlocked = False
    lead, visible_body = visible_chart_read(body, unlocked=unlocked)
    # An empty lead is a missing key, a rejected draft, or a timeout.
    # The page hides the section instead of leaving "Reading this chart…".
    if not lead:
        return jsonify(
            ok=True,
            hide=True,
            lead="",
            body="",
            locked=not unlocked,
        )
    return jsonify(
        ok=True,
        hide=False,
        lead=lead,
        body=visible_body,
        locked=not unlocked,
    )


def _peek_num(val):
    if val is None:
        return None
    try:
        if pd.isna(val):
            return None
    except (TypeError, ValueError):
        pass
    try:
        f = float(val)
    except (TypeError, ValueError):
        return None
    if f != f or f in (float("inf"), float("-inf")):
        return None
    return f


def _peek_date(val):
    if val is None:
        return None
    try:
        if pd.isna(val):
            return None
    except (TypeError, ValueError):
        pass
    if isinstance(val, datetime):
        return val.date().isoformat()
    if isinstance(val, date):
        return val.isoformat()
    text = str(val).strip()
    return text[:10] if len(text) >= 10 else None


def compose_position_peek(symbol, summary_df, current_df, label_map=None,
                          today=None):
    """JSON-ready snapshot for the right-side position peek drawer.

    Rolls ``positions_summary`` (lifetime) together with live
    ``int_enriched_current`` lots so Today / Overview can show the
    position without navigating to the full page. ``label_map`` is
    tenant_id → display nickname.
    """
    from app.option_formatting import format_option_symbol
    from app.privacy import shown_account

    symbol = str(symbol or "").strip().upper()
    label_map = label_map or {}
    today = today or date.today()
    empty = {
        "symbol": symbol,
        "company_name": None,
        "status": None,
        "strategies": [],
        "total_pnl": 0.0,
        "realized_pnl": 0.0,
        "unrealized_pnl": 0.0,
        "dividends": 0.0,
        "fills": 0,
        "winners": 0,
        "losers": 0,
        "win_rate": None,
        "first_trade": None,
        "last_trade": None,
        "accounts": [],
        "holdings": [],
        "position_url": url_for("position_detail", symbol=symbol),
    }
    summary = summary_df if summary_df is not None else pd.DataFrame()
    current = current_df if current_df is not None else pd.DataFrame()

    strategies = []
    seen_strat = set()
    statuses = set()
    total_pnl = realized = unrealized = dividends = 0.0
    fills = winners = losers = 0
    first_trade = last_trade = None
    company_name = None
    per_account = {}

    if not summary.empty:
        for _, r in summary.iterrows():
            strat = str(r.get("strategy") or "").strip()
            if strat and strat not in seen_strat:
                seen_strat.add(strat)
                strategies.append(strat)
            st = str(r.get("status") or "").strip()
            if st:
                statuses.add(st)
            total_pnl += _peek_num(r.get("total_pnl")) or 0.0
            realized += _peek_num(r.get("realized_pnl")) or 0.0
            unrealized += _peek_num(r.get("unrealized_pnl")) or 0.0
            dividends += _peek_num(r.get("total_dividend_income")) or 0.0
            fills += int(_peek_num(r.get("num_individual_trades")) or 0)
            winners += int(_peek_num(r.get("num_winners")) or 0)
            losers += int(_peek_num(r.get("num_losers")) or 0)
            fd = _peek_date(r.get("first_trade_date"))
            ld = _peek_date(r.get("last_trade_date"))
            if fd and (first_trade is None or fd < first_trade):
                first_trade = fd
            if ld and (last_trade is None or ld > last_trade):
                last_trade = ld
            if company_name is None:
                cn = r.get("company_name")
                if cn is not None and not (isinstance(cn, float) and pd.isna(cn)):
                    text = str(cn).strip()
                    if text and text.lower() != "nan":
                        company_name = text
            tid = str(r.get("tenant_id") or "").strip()
            bucket = per_account.setdefault(tid, {
                "tenant_id": tid,
                "account": shown_account(
                    label_map.get(tid, str(r.get("account") or "")), tid,
                ),
                "total_pnl": 0.0,
                "status": st,
            })
            bucket["total_pnl"] += _peek_num(r.get("total_pnl")) or 0.0
            if st == "Open":
                bucket["status"] = "Open"

    if "Open" in statuses and ("Closed" in statuses or "Mixed" in statuses):
        status = "Mixed"
    elif "Open" in statuses:
        status = "Open"
    elif "Mixed" in statuses:
        status = "Mixed"
    elif statuses:
        status = "Closed"
    else:
        status = None

    closed = winners + losers
    win_rate = (winners / closed) if closed else None

    from app.sector_labels import display_company_name, strategies_are_crypto
    if strategies_are_crypto(strategies):
        company_name = display_company_name(symbol, company_name, strategy="Crypto") or None

    holdings = []
    if current is not None and not current.empty:
        current = _dedupe_enriched_current_positions(current)
        for _, r in current.iterrows():
            qty = _peek_num(r.get("quantity")) or 0.0
            if abs(qty) < 1e-9:
                continue
            itype = str(r.get("instrument_type") or "")
            is_opt = itype.lower() in ("call", "put") or itype.lower().startswith("option")
            expiry = _peek_date(r.get("option_expiry"))
            if is_opt and expiry and expiry < today.isoformat():
                continue
            tid = str(r.get("tenant_id") or "").strip()
            trade_symbol = str(r.get("trade_symbol") or "").strip()
            if is_opt:
                label = format_option_symbol(trade_symbol or symbol, with_ticker=False)
                qty_label = f"{abs(qty):.0f} ct"
            else:
                label = "Shares"
                if abs(qty - round(qty)) < 1e-6:
                    qty_label = f"{abs(round(qty)):,.0f} sh"
                else:
                    # rstrip runs on the number only. Appending " sh" first
                    # left the unit in the string, so a fractional lot
                    # rendered as "10.5000 sh sh".
                    qty_text = f"{abs(qty):,.4f}".rstrip("0").rstrip(".")
                    qty_label = qty_text + " sh"
            holdings.append({
                "kind": "option" if is_opt else "equity",
                "label": label,
                "qty_label": qty_label,
                "quantity": qty,
                "price": _peek_num(r.get("current_price")),
                "market_value": _peek_num(r.get("market_value")),
                "cost_basis": _peek_num(r.get("cost_basis")),
                "unrealized_pnl": _peek_num(r.get("unrealized_pnl")),
                "account": shown_account(
                    label_map.get(tid, str(r.get("account") or "")), tid,
                ),
                "tenant_id": tid,
            })
        holdings.sort(key=lambda h: (0 if h["kind"] == "equity" else 1, h["label"]))

    accounts = sorted(
        ({**b, "total_pnl": round(b["total_pnl"], 2)} for b in per_account.values()),
        key=lambda a: abs(a["total_pnl"]),
        reverse=True,
    )
    return {
        "symbol": symbol,
        "company_name": company_name,
        "status": status,
        "strategies": strategies,
        "total_pnl": round(total_pnl, 2),
        "realized_pnl": round(realized, 2),
        "unrealized_pnl": round(unrealized, 2),
        "dividends": round(dividends, 2),
        "fills": fills,
        "winners": winners,
        "losers": losers,
        "win_rate": round(win_rate, 4) if win_rate is not None else None,
        "first_trade": first_trade,
        "last_trade": last_trade,
        "accounts": accounts,
        "holdings": holdings,
        "position_url": url_for("position_detail", symbol=symbol),
    }


@app.route("/api/position/<symbol>/peek")
@login_required
@limiter.limit("120 per minute; 2000 per hour")
def position_peek(symbol):
    """Lightweight JSON for the right-side position drawer on Today / Overview.

    Reuses Position Detail's summary + current queries (same tenant scope
    and cache keys) so a click does not pay for the full page build.
    """
    bounce = _redirect_if_no_accounts()
    if bounce:
        return jsonify({"error": "no_accounts"}), 403
    canon = canonical_symbol(symbol)
    if canon is None:
        return jsonify({"error": "not_found"}), 404
    symbol = canon
    safe_symbol = symbol
    selected_account = request.args.get("account", "").strip()
    tenant_ids = _tenants_for_scope(selected_account)
    tenant_filter = _tenant_sql_and(tenant_ids)
    client = get_bigquery_client()
    try:
        batch = _bq_parallel(client, {
            "summary": _position_sql(
                POSITION_SUMMARY_QUERY, safe_symbol, tenant_filter=tenant_filter),
            "current": _position_sql(
                POSITION_CURRENT_QUERY, safe_symbol, tenant_filter=tenant_filter),
            "execution": _position_sql(
                POSITION_EXECUTION_QUERY, safe_symbol, tenant_filter=tenant_filter),
        })
    except Exception as exc:
        _log.warning("position peek query failed for %s: %s", symbol, exc)
        return jsonify({"error": "unavailable"}), 503

    summary_df = _filter_df_by_tenant_ids(batch.get("summary"), tenant_ids)
    current_df = _filter_df_by_tenant_ids(batch.get("current"), tenant_ids)
    if (summary_df is None or summary_df.empty) and (
            current_df is None or current_df.empty):
        return jsonify({"error": "not_found"}), 404

    label_map = _tenant_label_map_for_user(current_user.id)
    payload = compose_position_peek(
        symbol, summary_df, current_df, label_map=label_map)
    # Closed-option if-held sparkline. Open contracts aren't in the
    # exit-quality grain, so a still-open position leaves this empty.
    # Underlying closes are public market data — not tenant-filtered.
    try:
        # Separate from the peek batch: a marks or price failure must
        # not 503 the drawer. fetch_held_series already returns empty
        # frames instead of raising; the except is the second guard.
        closes_df, marks_df = fetch_held_series(
            client, safe_symbol, tenant_filter)
        exec_df = _filter_df_by_tenant_ids(batch.get("execution"), tenant_ids)
        marks_df = _filter_df_by_tenant_ids(marks_df, tenant_ids)

        def _peek_label(tid, acct):
            from app.privacy import shown_account
            raw = label_map.get(str(tid or "").strip(), acct or "")
            return shown_account(raw, tid)

        held_charts = build_held_charts(
            exec_df,
            closes_df,
            marks_df,
            label_for=_peek_label,
        )
        payload["held"] = peek_held_summary(held_charts)
    except Exception as exc:
        _log.warning("position peek held chart failed for %s: %s", symbol, exc)
        payload["held"] = None
    qs = []
    for key in ("account", "tenant", "tenants", "groups"):
        val = request.args.get(key)
        if val:
            qs.append(f"{key}={quote_plus(val)}")
    if qs:
        payload["position_url"] = payload["position_url"] + "?" + "&".join(qs)
    if payload.get("held"):
        payload["held"]["chart_url"] = payload["position_url"] + "#if-held"
    return jsonify(payload)


def _position_redirect_back(symbol):
    """Bounce back to the position page after a tag write, preserving the leg /
    account / tenant query string the user was looking at."""
    nxt = (request.form.get("next") or "").strip()
    # Only honor same-origin relative paths (avoid open-redirect).
    if nxt.startswith("/") and not nxt.startswith("//"):
        return redirect(nxt)
    ref = request.referrer or ""
    if ref:
        return redirect(ref)
    return redirect(url_for("position_detail", symbol=symbol))


def _tag_request_wants_json():
    """True when the tag write came from the inline (fetch) UI rather than a
    plain <form> submit — so we answer with JSON and skip the page reload."""
    if (request.headers.get("X-Requested-With") or "") == "XMLHttpRequest":
        return True
    accept = request.headers.get("Accept") or ""
    return "application/json" in accept


@app.route("/position/<symbol>/tags", methods=["POST"])
@login_required
@limiter.limit("60 per minute; 600 per hour")
def add_position_tag(symbol):
    """Attach one or more user-defined tags to one leg of a position.

    The ``tag`` field may carry several comma- (or newline-) separated tags so
    the inline UI can add a batch in one round-trip. XHR callers get JSON back
    (the normalized tags actually added + the user's full tag vocabulary for
    autocomplete); plain form posts fall back to a flash + redirect.

    Isolation: the write is rejected unless ``tenant_id`` is owned by the
    current user (``get_tenant_ids_for_user``). Tags are user metadata in
    Postgres, keyed on user_id — they never enter the warehouse.
    """
    from app.models import add_position_leg_tag, get_distinct_tags_for_user

    tenant_id = (request.form.get("tenant_id") or "").strip()
    leg_open_date = (request.form.get("leg_open_date") or "").strip()
    raw = (request.form.get("tag") or "").strip()
    # Split on commas / newlines so "earningsfollower, swing" adds both.
    candidates = [t.strip() for t in re.split(r"[,\n]+", raw) if t.strip()]
    wants_json = _tag_request_wants_json()

    owned = set(get_tenant_ids_for_user(current_user.id) or [])
    if not tenant_id or tenant_id not in owned:
        if wants_json:
            return jsonify(ok=False,
                           error="You can only tag your own positions."), 403
        flash("You can only tag your own positions.", "warning")
        return _position_redirect_back(symbol)
    if not leg_open_date or not candidates:
        if wants_json:
            return jsonify(ok=False, error="Pick a tag to add."), 400
        flash("Pick a tag to add.", "warning")
        return _position_redirect_back(symbol)

    added = []
    for cand in candidates:
        result = add_position_leg_tag(
            current_user.id, tenant_id, symbol, leg_open_date, cand
        )
        if result and result not in added:
            added.append(result)

    if wants_json:
        return jsonify(
            ok=bool(added),
            tags=added,
            all_tags=get_distinct_tags_for_user(current_user.id),
        )
    if added:
        flash("Tagged this leg “{}”.".format(", ".join(added)), "success")
    else:
        flash("We couldn't save that tag just now.", "danger")
    return _position_redirect_back(symbol)


@app.route("/position/<symbol>/tags/delete", methods=["POST"])
@login_required
@limiter.limit("60 per minute; 600 per hour")
def remove_position_tag(symbol):
    """Remove a user-defined tag from one leg of a position."""
    from app.models import remove_position_leg_tag

    tenant_id = (request.form.get("tenant_id") or "").strip()
    leg_open_date = (request.form.get("leg_open_date") or "").strip()
    tag = (request.form.get("tag") or "").strip()
    wants_json = _tag_request_wants_json()

    owned = set(get_tenant_ids_for_user(current_user.id) or [])
    if not tenant_id or tenant_id not in owned:
        # Silent no-op on an unowned tenant — nothing to remove anyway.
        if wants_json:
            return jsonify(ok=False), 403
        return _position_redirect_back(symbol)

    remove_position_leg_tag(current_user.id, tenant_id, symbol, leg_open_date, tag)
    if wants_json:
        return jsonify(ok=True, tag=tag)
    return _position_redirect_back(symbol)

