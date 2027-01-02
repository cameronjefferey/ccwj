"""Accounts page (/accounts, /accounts/breakdown) — account performance.

Extracted verbatim from app/routes.py (routes.py refactor, Aug 2026).
Endpoint names unchanged (`accounts`, `accounts_breakdown_fragment`).
ACCOUNT_LEGS_QUERY is also consumed by the positions page tag scoping
(re-exported through app.routes).
"""

from datetime import datetime, date, timedelta  # noqa: F401

import json
import pandas as pd
from flask import render_template, request
from flask_login import login_required, current_user
from urllib.parse import quote_plus

from app import app
from app.bigquery_client import get_bigquery_client
from app.query_cache import cached_query_df, cached_payload, frame_fingerprint, timed
from app.skeleton import skeleton_page
from app.tenant_scope import (
    filter_df_by_tenant_ids as _filter_df_by_tenant_ids,
    tenant_sql_and as _tenant_sql_and,
)
from app.pnl_charts import CHART_DATA_ALL_QUERY, _build_account_chart_from_daily_pnl
from app.symbols_page import CURRENT_POSITIONS_QUERY, TRADES_QUERY
from app.routes import (
    _bq_parallel,
    _parse_date,
    _tags_for_leg_range,
    _tenant_ids_for_queries,
    _tenant_label_map_for_user,
    _tenants_for_scope,
    _user_account_list,
)


# ======================================================================
# Account Performance  (/accounts)
# ======================================================================

ACCOUNT_BALANCES_QUERY = """
    SELECT account, tenant_id, row_type, market_value, cost_basis,
           unrealized_pnl, unrealized_pnl_pct, percent_of_account
    FROM `ccwj-dbt.analytics.stg_account_balances`
    WHERE 1=1 {tenant_filter}
"""

STRATEGY_CLASSIFICATION_QUERY = """
    SELECT account, tenant_id, symbol, strategy, status, open_date, close_date,
           total_pnl, num_trades
    FROM `ccwj-dbt.analytics.int_strategy_classification`
    WHERE 1=1 {tenant_filter}
"""

ACCOUNT_POSITIONS_SUMMARY_QUERY = """
    SELECT account, tenant_id, symbol, strategy,
           SUM(total_pnl) AS total_pnl,
           SUM(realized_pnl) AS realized_pnl,
           SUM(unrealized_pnl) AS unrealized_pnl,
           SUM(total_premium_received) AS premium_received,
           SUM(total_premium_paid) AS premium_paid,
           SUM(num_individual_trades) AS num_trades,
           SUM(num_winners) AS num_winners,
           SUM(num_losers) AS num_losers,
           SUM(total_dividend_income) AS dividend_income,
           SUM(total_return) AS total_return
    FROM `ccwj-dbt.analytics.positions_summary`
    WHERE 1=1 {tenant_filter}
    GROUP BY account, tenant_id, symbol, strategy
    ORDER BY account, strategy
"""

# Payment-dated cash for the strategy time chart. Attributed in Python to
# the positions_summary strategy that already owns the dividends (rank-1,
# including Buy and Hold → Dividend). tenant_id is projected so the
# DataFrame filter can run.
ACCOUNT_DIVIDEND_EVENTS_QUERY = """
    SELECT tenant_id, account, symbol, trade_date, amount
    FROM `ccwj-dbt.analytics.int_dividend_events`
    WHERE 1=1 {tenant_filter}
"""

# Per-day external cash flow (deposits +, withdrawals −) for the /accounts
# "Net deposits" card. net_deposit_today already carries the signed amount.
# Fetched in the same _bq_parallel wave as everything else; if the mart
# predates transfer capture the query fails, the frame comes back
# column-less, and the card simply hides itself.
NET_DEPOSITS_QUERY = """
    SELECT tenant_id, account, user_id, date,
           account_value, cash_value, equity_value, option_value,
           net_deposit_today, fees_today
    FROM `ccwj-dbt.analytics.mart_wealth_daily`
    WHERE 1=1 {tenant_filter}
    ORDER BY date
"""

# Per-leg rollup powering the /accounts Tag Breakdown. Leg grain (chapter of a
# (tenant_id, symbol)) so mixed tagged/untagged legs of one symbol don't
# overstate — the breakdown sums combined_pnl of ONLY the tagged legs, matched
# to stored tags by date-containment in Python (_build_tag_breakdown).
ACCOUNT_LEGS_QUERY = """
    SELECT tenant_id, symbol, open_date, last_activity_date,
           equity_pnl, closed_options_pnl, open_options_pnl,
           combined_pnl, status
    FROM `ccwj-dbt.analytics.int_position_legs`
    WHERE 1=1 {tenant_filter}
"""


def _build_tag_breakdown(legs_df, tags_rows):
    """Roll up leg-level P&L by user-defined tag for the /accounts page.

    Leg grain: each ``int_position_legs`` row is matched to stored tags by
    (tenant_id) + date-containment (``_tags_for_leg_range``). A leg carrying N
    tags contributes to N buckets; net_pnl sums ONLY the tagged legs'
    ``combined_pnl`` so mixed tagged/untagged legs of one symbol don't
    overstate. Returns rows sorted by net_pnl desc.
    """
    if legs_df is None or legs_df.empty or not tags_rows:
        return []

    df = legs_df.copy()
    for col in ("equity_pnl", "closed_options_pnl", "open_options_pnl", "combined_pnl"):
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)
        else:
            df[col] = 0.0

    buckets = {}
    for _, r in df.iterrows():
        tenant_id = str(r.get("tenant_id") or "")
        symbol = str(r.get("symbol") or "").upper()
        matched = _tags_for_leg_range(
            tags_rows, tenant_id, r.get("open_date"), r.get("last_activity_date"),
            symbol=symbol,
        )
        if not matched:
            continue
        equity = float(r.get("equity_pnl") or 0)
        option = float(r.get("closed_options_pnl") or 0) + float(r.get("open_options_pnl") or 0)
        combined = float(r.get("combined_pnl") or (equity + option))
        for tag in matched:
            b = buckets.setdefault(tag, {
                "tag": tag, "num_legs": 0, "symbols": set(),
                "equity_pnl": 0.0, "option_pnl": 0.0, "net_pnl": 0.0,
                "wins": 0, "losses": 0,
            })
            b["num_legs"] += 1
            if symbol:
                b["symbols"].add(symbol)
            b["equity_pnl"] += equity
            b["option_pnl"] += option
            b["net_pnl"] += combined
            if combined > 0:
                b["wins"] += 1
            elif combined < 0:
                b["losses"] += 1

    out = []
    for b in buckets.values():
        decided = b["wins"] + b["losses"]
        out.append({
            "tag": b["tag"],
            "num_legs": b["num_legs"],
            "num_symbols": len(b["symbols"]),
            "equity_pnl": round(b["equity_pnl"], 2),
            "option_pnl": round(b["option_pnl"], 2),
            "net_pnl": round(b["net_pnl"], 2),
            "wins": b["wins"],
            "losses": b["losses"],
            "win_rate": round(100.0 * b["wins"] / decided, 1) if decided else 0.0,
        })
    out.sort(key=lambda x: x["net_pnl"], reverse=True)
    return out



def _dividend_relabel_keys(summary_df):
    """(tenant_id, symbol) pairs whose positions_summary label is Dividend.

    Classification never emits that label — it's a yield reclass of Buy
    and Hold in positions_summary. The strategy chart and windowed
    breakdowns have to apply the same rename or SCHD-class positions
    stay fused into the Buy and Hold line.
    """
    keys = set()
    if summary_df is None or summary_df.empty:
        return keys
    if "strategy" not in summary_df.columns or "symbol" not in summary_df.columns:
        return keys
    for _, r in summary_df.iterrows():
        if str(r.get("strategy") or "") != "Dividend":
            continue
        keys.add((str(r.get("tenant_id") or ""), str(r.get("symbol") or "").upper()))
    return keys


def _apply_dividend_strategy_labels(strat_df, summary_df):
    """Rename Buy and Hold classification rows to Dividend when the mart did."""
    keys = _dividend_relabel_keys(summary_df)
    if not keys or strat_df is None or strat_df.empty:
        return strat_df
    df = strat_df.copy()

    def _label(row):
        if str(row.get("strategy") or "") != "Buy and Hold":
            return row.get("strategy")
        key = (str(row.get("tenant_id") or ""), str(row.get("symbol") or "").upper())
        return "Dividend" if key in keys else row.get("strategy")

    df["strategy"] = df.apply(_label, axis=1)
    return df


def _dividend_strategy_map(summary_df):
    """(tenant_id, symbol) → strategy that already owns attributed dividends."""
    out = {}
    if summary_df is None or summary_df.empty:
        return out
    if "symbol" not in summary_df.columns:
        return out
    if "dividend_income" not in summary_df.columns:
        return out
    for _, r in summary_df.iterrows():
        try:
            amount = float(r.get("dividend_income") or 0)
        except (TypeError, ValueError):
            amount = 0.0
        if abs(amount) < 0.005:
            continue
        key = (str(r.get("tenant_id") or ""), str(r.get("symbol") or "").upper())
        out[key] = r.get("strategy")
    return out


def _primary_strategy_map(summary_df, class_df):
    """(tenant_id, symbol) → primary strategy for the daily strategy chart.

    Prefer ``positions_summary`` so Buy and Hold → Dividend reclass is
    honored. When a symbol has several strategy rows, pick the largest
    abs total_pnl — same primary-strategy rule as the windowed breakdowns.
    Classification fills keys the summary doesn't have.
    """
    def _from_df(df):
        buckets = {}
        if df is None or df.empty:
            return {}
        if "symbol" not in df.columns or "strategy" not in df.columns:
            return {}
        for _, r in df.iterrows():
            tid = str(r.get("tenant_id") or "")
            sym = str(r.get("symbol") or "").upper()
            if not sym:
                continue
            try:
                pnl = float(r.get("total_pnl") or 0)
            except (TypeError, ValueError):
                pnl = 0.0
            buckets.setdefault((tid, sym), []).append(
                {"strategy": r.get("strategy"), "total_pnl": pnl}
            )
        out = {}
        for key, rows in buckets.items():
            top = max(rows, key=lambda r: abs(float(r.get("total_pnl") or 0)))
            out[key] = top.get("strategy") or "Buy and Hold"
        return out

    out = _from_df(class_df)
    out.update(_from_df(summary_df))
    return out


def _build_strategy_time_chart(strat_df, dividend_events_df=None, dividend_strategy_map=None):
    """
    Fallback strategy chart: closed groups on close_date, open groups on
    today. Prefer the daily-MTM ``series`` from
    ``_build_account_chart_from_daily_pnl(..., strategy_of=)`` — this
    close/today dump draws a vertical cliff on any still-open book
    (buy-and-hold especially).
    """
    if strat_df is None or strat_df.empty:
        return {"dates": [], "series": {}}

    today = date.today()
    rows = []
    for _, r in strat_df.iterrows():
        pnl_date = r["close_date"] if r["status"] == "Closed" and pd.notna(r["close_date"]) else today
        rows.append({"strategy": r["strategy"], "pnl_date": pnl_date, "pnl": float(r["total_pnl"])})

    if (
        dividend_events_df is not None
        and not dividend_events_df.empty
        and dividend_strategy_map
    ):
        for _, r in dividend_events_df.iterrows():
            key = (str(r.get("tenant_id") or ""), str(r.get("symbol") or "").upper())
            strat = dividend_strategy_map.get(key)
            if not strat:
                continue
            try:
                amount = float(r.get("amount") or 0)
            except (TypeError, ValueError):
                continue
            if abs(amount) < 0.005:
                continue
            pay_date = r.get("trade_date")
            if pd.isna(pay_date):
                continue
            if hasattr(pay_date, "date"):
                pay_date = pay_date.date()
            rows.append({"strategy": strat, "pnl_date": pay_date, "pnl": amount})

    events = pd.DataFrame(rows)
    events["pnl_date"] = pd.to_datetime(events["pnl_date"]).dt.date

    # Sum P&L per (strategy, date)
    grouped = events.groupby(["strategy", "pnl_date"])["pnl"].sum().reset_index()
    strategies = sorted(grouped["strategy"].unique())
    all_dates = sorted(grouped["pnl_date"].unique())

    series = {}
    for strat in strategies:
        strat_data = grouped[grouped["strategy"] == strat].set_index("pnl_date")["pnl"]
        cum = 0.0
        vals = []
        for d in all_dates:
            cum += float(strat_data.get(d, 0))
            vals.append(round(cum, 2))
        series[strat] = vals

    dates_out = [str(d) for d in all_dates]

    # Anchor every strategy line at $0 the day before the first event so the
    # un-rebased All-time view starts at zero (mirrors the summary chart's
    # anchor in _build_account_chart_from_daily_pnl). Terminals are untouched.
    if dates_out:
        anchor = (all_dates[0] - timedelta(days=1)).isoformat()
        dates_out.insert(0, anchor)
        for strat in series:
            series[strat].insert(0, 0.0)

    return {
        "dates": dates_out,
        "series": series,
    }



def _validate_accounts_financial_frames(dfs, *, needs_trade_accounts=False):
    """Reject failed /accounts query frames before they become plausible $0s.

    BigQuery preserves the selected columns for a legitimate zero-row result.
    ``_bq_parallel`` returns a column-less frame only when that query failed.
    The balances and summary frames drive the headline financial KPIs, so
    treating their failures as real zero balances silently misstates the
    account. Admins also need the trades frame's account column for the picker.
    """
    required = {
        "balances": {"row_type", "market_value", "cost_basis"},
        "strat_summary": {
            "realized_pnl",
            "unrealized_pnl",
            "dividend_income",
            "total_return",
            "num_winners",
            "num_losers",
        },
    }
    if needs_trade_accounts:
        required["trades"] = {"account"}

    failures = []
    for name, expected in required.items():
        frame = dfs.get(name)
        columns = set(frame.columns) if isinstance(frame, pd.DataFrame) else set()
        missing = sorted(expected - columns)
        if missing:
            failures.append(f"{name} ({', '.join(missing)})")

    if failures:
        raise RuntimeError(
            "Required account data unavailable: " + "; ".join(failures)
        )


ACCOUNTS_RANGE_DAYS = {"1M": 30, "3M": 90, "6M": 180, "1Y": 365}
ACCOUNTS_VALID_RANGES = {"1M", "3M", "6M", "YTD", "1Y", "ALL"}


def _build_account_breakdowns(attribution_df, strat_class_df, range_start):
    """Build breakdowns for positions active in the selected window.

    The attribution frame contains coherent lifetime P&L, dividend, and capital
    totals. ``range_start`` controls only which symbols are included (currently
    open or closed in-window); it must not change the financial fields to the
    Daily Review's mixed "open + recently closed groups" lens.
    """
    from app.weekly_review import (
        _build_position_breakdown,
        _aggregate_breakdown_by,
        _build_breakdown_totals,
        _strategy_for_symbol,
    )
    out = {
        "position_breakdown": [],
        "position_breakdown_totals": None,
        "strategy_breakdown": [],
        "strategy_breakdown_totals": None,
        "sector_breakdown": [],
        "subsector_breakdown": [],
    }
    try:
        # strategy_by_symbol: largest abs-P&L strategy label per symbol
        # (matches the "primary strategy" lens on /positions).
        strategy_by_symbol = {}
        if strat_class_df is not None and not strat_class_df.empty:
            sb = (
                strat_class_df.groupby(["symbol", "strategy"], dropna=False)["total_pnl"]
                .sum()
                .reset_index()
            )
            lookup = {}
            for _, r in sb.iterrows():
                sym = str(r.get("symbol") or "")
                lookup.setdefault(sym, []).append(
                    {"strategy": r.get("strategy"), "total_pnl": r.get("total_pnl")}
                )
            for sym, classes in lookup.items():
                strategy_by_symbol[sym] = _strategy_for_symbol(sym, {sym: classes})

        pb = _build_position_breakdown(
            attribution_df, strategy_by_symbol, week_start=range_start,
        )
        out["position_breakdown"] = pb
        out["position_breakdown_totals"] = _build_breakdown_totals(pb)
        out["strategy_breakdown"] = _aggregate_breakdown_by(
            pb, "strategy", label_name="strategy"
        )
        out["strategy_breakdown_totals"] = _build_breakdown_totals(
            out["strategy_breakdown"]
        )
        out["sector_breakdown"] = _aggregate_breakdown_by(
            pb, "sector", label_name="sector"
        )
        out["subsector_breakdown"] = _aggregate_breakdown_by(
            pb, "subsector", label_name="subsector"
        )
    except Exception as exc:
        app.logger.warning("Account breakdown tables failed: %s", exc)
    return out


def _accounts_range_start(range_key, today=None):
    """Cutoff date for the /accounts time filter (None for ALL). Mirrors the
    client-side ``RANGE_DAYS`` / YTD logic in accounts.html so the server-side
    windowed KPIs + breakdown tables agree with the client-sliced charts."""
    today = today or date.today()
    rk = (range_key or "ALL").upper()
    if rk == "YTD":
        return date(today.year, 1, 1)
    days = ACCOUNTS_RANGE_DAYS.get(rk)
    return (today - timedelta(days=days)) if days else None


def _accounts_attribution_query(tenant_filter):
    """Build the accounts breakdown query with coherent lifetime amounts.

    ``POSITION_ATTRIBUTION_QUERY`` was designed for Daily Review: with a real
    ``week_start`` it includes full-to-date P&L for every open trade group plus
    full P&L for groups closed after the cutoff, while dividends and capital
    remain lifetime. That mixed grain is not period P&L. The accounts page uses
    the selected range only to choose active symbols, so all displayed dollar
    fields must come from the query's lifetime mode.
    """
    from app.weekly_review import (
        POSITION_ATTRIBUTION_QUERY,
        ATTRIBUTION_LIFETIME_SENTINEL,
    )

    return POSITION_ATTRIBUTION_QUERY.format(
        tenant_filter=tenant_filter,
        week_start=ATTRIBUTION_LIFETIME_SENTINEL,
    )


def _accounts_scope_query(args):
    """Encode the effective /accounts scope for range-switch URLs.

    Keep the same precedence as ``_tenants_for_scope``.  In particular, a
    direct ``?tenant=`` deep-link identifies one physical account even when
    several accounts share the same display label. Group ids ride along
    so a range click doesn't drop the label filter.
    """
    from app.routes import _requested_group_ids

    parts = []
    for key in ("tenant", "tenants", "account"):
        value = (args.get(key) or "").strip()
        if value:
            parts.append(f"{key}={quote_plus(value)}")
            break
    group_ids = _requested_group_ids(args)
    if group_ids:
        parts.append("groups=" + quote_plus(",".join(str(g) for g in group_ids)))
    return "&".join(parts)


def _account_created_label(tenant_rows):
    """Format the earliest broker-tenant created_at as 'Mon D, YYYY'.

    That's when the account was created in HappyTrader (connected), not
    the first warehouse snapshot and not the brokerage open date.
    """
    from app.wealth import _fmt_as_of

    dates = []
    for row in tenant_rows or []:
        val = row.get("created_at") if isinstance(row, dict) else None
        if val is not None:
            dates.append(val)
    if not dates:
        return None
    return _fmt_as_of(min(dates))


def _scoped_broker_tenant_rows(tenant_ids):
    """Broker-tenant rows in the current scope. None when the scope is unusable."""
    from app.models import get_broker_tenant, get_broker_tenants_for_user

    if tenant_ids is None or tenant_ids == []:
        return None
    try:
        rows = get_broker_tenants_for_user(current_user.id) or []
    except Exception:
        rows = []
    wanted = set(tenant_ids)
    scoped = [r for r in rows if r.get("tenant_id") in wanted]
    have = {r.get("tenant_id") for r in scoped}
    for tid in tenant_ids:
        if tid in have:
            continue
        try:
            extra = get_broker_tenant(tid)
        except Exception:
            extra = None
        if extra:
            scoped.append(extra)
    return scoped


def _account_created_for_scope(tenant_ids):
    """Connect date for the current scope (broker_tenants.created_at).

    This is when the account was linked here, not the brokerage open
    date — the history note must say "connected".
    """
    rows = _scoped_broker_tenant_rows(tenant_ids)
    if rows is None:
        return None
    return _account_created_label(rows)


def _account_connected_on(tenant_ids):
    """Earliest connect date in the scope, as a ``date``. None when unknown."""
    rows = _scoped_broker_tenant_rows(tenant_ids)
    if not rows:
        return None
    dates = []
    for row in rows:
        val = row.get("created_at") if isinstance(row, dict) else None
        if isinstance(val, datetime):
            dates.append(val.date())
        elif isinstance(val, date):
            dates.append(val)
    if not dates:
        return None
    return min(dates)


@app.route("/accounts")
@login_required
@skeleton_page
def accounts():
    # One "Accounts" surface, two views (Aug 2026 surface audit):
    # Performance (this function, default) and Value & composition (the
    # former /wealth page — daily balance, cash/equity/options split,
    # income, deposits toggle). Deferred import: wealth.py imports from
    # app.routes at module load.
    if (request.args.get("view") or "").strip().lower() == "value":
        from app.wealth import render_wealth_view
        return render_wealth_view()

    # Scope first so a private-from-admin ?tenant= URL 404s before BigQuery.
    selected_account = request.args.get("account", "")
    display_ids = _tenants_for_scope(selected_account)
    client = get_bigquery_client()
    user_accounts = _user_account_list()
    account_scope_query = _accounts_scope_query(request.args)
    # Full owned set in SQL so /accounts and /accounts?tenants=<one> share
    # one warehouse cache entry. Pandas slices to the URL below — filtering
    # must not change one account's P&L.
    query_ids = _tenant_ids_for_queries(display_ids)
    tenant_ids = display_ids
    tenant_filter = _tenant_sql_and(query_ids)

    # Time frame filter. P&L-earned KPI cards are period deltas; breakdown
    # tables use the range to choose active positions but show coherent
    # lifetime financial totals. Account value / cash / invested use the
    # same settled close as Value & composition. ALL is the default.
    selected_range = (request.args.get("range", "ALL") or "ALL").upper()
    if selected_range not in ACCOUNTS_VALID_RANGES:
        selected_range = "ALL"
    range_start = _accounts_range_start(selected_range)

    try:
        include_trades = not bool(user_accounts)
        dfs = _bq_parallel(client, accounts_query_batch(
            tenant_filter, include_trades=include_trades))
        if not include_trades:
            dfs["trades"] = pd.DataFrame()
        _validate_accounts_financial_frames(
            dfs, needs_trade_accounts=include_trades
        )
        balances_df = dfs["balances"]
        trades_df = dfs["trades"]
        current_df = dfs["current"]
        strat_class_df = dfs["strat_class"]
        strat_summary_df = dfs["strat_summary"]
        attribution_df = dfs["attribution"]
        legs_df = dfs["legs"]
        net_deposits_df = dfs.get("net_deposits")
        div_events_df = dfs.get("div_events")
    except Exception as exc:
        return render_template(
            "accounts.html",
            title="Accounts — Performance",
            error=str(exc),
            kpis={},
            summary_chart_json="{}",
            strategy_chart_json="{}",
            realized_events_json="[]",
            net_deposit_events_json="[]",
            strategy_rows=[],
            position_breakdown=[],
            position_breakdown_totals=None,
            strategy_breakdown=[],
            strategy_breakdown_totals=None,
            sector_breakdown=[],
            subsector_breakdown=[],
            tag_breakdown=[],
            accounts=[],
            selected_account="",
            account_scope_query=account_scope_query,
            selected_range="ALL",
            period_kpis=None,
            history_since=None,
        )

    # ------------------------------------------------------------------
    # Clean types
    # ------------------------------------------------------------------
    for col in ["market_value", "cost_basis", "unrealized_pnl", "unrealized_pnl_pct", "percent_of_account"]:
        if col in balances_df.columns:
            balances_df[col] = pd.to_numeric(balances_df[col], errors="coerce").fillna(0)

    for col in ["amount", "quantity", "price", "fees"]:
        if col in trades_df.columns:
            trades_df[col] = pd.to_numeric(trades_df[col], errors="coerce").fillna(0)
    if "trade_date" in trades_df.columns:
        trades_df["trade_date"] = pd.to_datetime(trades_df["trade_date"]).dt.date

    for col in ["unrealized_pnl", "market_value", "quantity", "current_price", "cost_basis"]:
        if col in current_df.columns:
            current_df[col] = pd.to_numeric(current_df[col], errors="coerce").fillna(0)

    for col in ["total_pnl", "num_trades"]:
        if col in strat_class_df.columns:
            strat_class_df[col] = pd.to_numeric(strat_class_df[col], errors="coerce").fillna(0)
    for col in ["open_date", "close_date"]:
        if col in strat_class_df.columns:
            strat_class_df[col] = pd.to_datetime(strat_class_df[col], errors="coerce").dt.date

    num_cols = ["total_pnl", "realized_pnl", "unrealized_pnl", "premium_received",
                "premium_paid", "num_trades", "num_winners", "num_losers",
                "dividend_income", "total_return"]
    for col in num_cols:
        if col in strat_summary_df.columns:
            strat_summary_df[col] = pd.to_numeric(strat_summary_df[col], errors="coerce").fillna(0)

    # ------------------------------------------------------------------
    # Safety-belt: re-filter in Python (SQL already filtered by account)
    # ------------------------------------------------------------------
    balances_df = _filter_df_by_tenant_ids(balances_df, tenant_ids)
    trades_df = _filter_df_by_tenant_ids(trades_df, tenant_ids)
    current_df = _filter_df_by_tenant_ids(current_df, tenant_ids)
    strat_class_df = _filter_df_by_tenant_ids(strat_class_df, tenant_ids)
    strat_summary_df = _filter_df_by_tenant_ids(strat_summary_df, tenant_ids)
    attribution_df = _filter_df_by_tenant_ids(attribution_df, tenant_ids)
    legs_df = _filter_df_by_tenant_ids(legs_df, tenant_ids)
    if isinstance(div_events_df, pd.DataFrame) and "tenant_id" in div_events_df.columns:
        div_events_df = _filter_df_by_tenant_ids(div_events_df, tenant_ids)
    else:
        div_events_df = pd.DataFrame()
    strat_class_df = _apply_dividend_strategy_labels(strat_class_df, strat_summary_df)

    # Picker lists the full disambiguated account set (non-admin) so every
    # physical account is selectable after tenant scope narrows the data.
    all_accounts = (
        sorted(user_accounts)
        if user_accounts
        else sorted(trades_df["account"].dropna().unique())
    )
    selected_account = request.args.get("account", "")
    # tenant scope (resolved from selected_account → tenant_ids above) already
    # narrowed every frame; no secondary label-equality narrowing needed
    # (which would break for disambiguated colliding labels).

    # ------------------------------------------------------------------
    # KPIs from balances
    # ------------------------------------------------------------------
    # Query failures were rejected above. A zero-row frame that still has the
    # selected schema is legitimate (for example, an account with no balance
    # snapshots yet) and should render as zero.
    if not balances_df.empty and "row_type" in balances_df.columns:
        cash_rows = balances_df[balances_df["row_type"] == "cash"]
        total_rows = balances_df[balances_df["row_type"] == "account_total"]
        cash_balance = (
            float(cash_rows["market_value"].sum())
            if "market_value" in cash_rows.columns else 0.0
        )
        account_value = (
            float(total_rows["market_value"].sum())
            if "market_value" in total_rows.columns else 0.0
        )
        acct_cost_basis = (
            float(total_rows["cost_basis"].sum())
            if "cost_basis" in total_rows.columns else 0.0
        )
    else:
        cash_balance = account_value = acct_cost_basis = 0.0
    invested_value = account_value - cash_balance

    # Realized + unrealized + total_return all come from the same source
    # (positions_summary) so the three KPIs reconcile: total_return =
    # realized + unrealized + dividends. Mixing the snapshot's unrealized
    # with positions_summary's realized has shipped a $300+ discrepancy.
    def _sum_col(df, col):
        return float(df[col].sum()) if col in df.columns else 0.0

    realized_pnl = _sum_col(strat_summary_df, "realized_pnl")
    acct_unrealized = _sum_col(strat_summary_df, "unrealized_pnl")
    total_return = _sum_col(strat_summary_df, "total_return")
    # Surfacing dividends as its own KPI so the math reconciles for the
    # reader: realized + unrealized + dividends = total return. Without
    # this card the row silently failed by ~$200-300 (the missing piece
    # was always dividends), and investors / power users noticed.
    dividend_income = (
        float(strat_summary_df["dividend_income"].sum())
        if "dividend_income" in strat_summary_df.columns else 0.0
    )

    # ------------------------------------------------------------------
    # Net deposits / withdrawals (external cash the trader moved in/out).
    # The P&L cards + chart are already deposit-free (they read realized /
    # unrealized trading P&L, not balance), but Account Value on its own
    # can't tell "I'm up" from "I added money". Surfacing net deposits next
    # to it — and shipping per-day events so the card re-windows client-side
    # on a time-frame switch (mirrors REALIZED_EVENTS) — closes that gap.
    # Defensive: mart_wealth_daily may predate transfer capture, so a
    # missing column just yields 0 / [] and the card hides itself.
    # ------------------------------------------------------------------
    net_deposits_lifetime = 0.0
    net_deposit_events = []
    # Fees — commissions, options contract/regulatory fees, ADR management
    # (Sep 2026, same mart_wealth_daily.fees_today fix as Value &
    # composition's income panel: previously ``fees_today`` only summed the
    # standalone ``adr_fee`` action, which is $0 for almost everyone even
    # though real per-trade fees on options contracts often run into the
    # thousands). Same day-events pattern as net deposits so the card
    # re-windows client-side without a round trip.
    fees_lifetime = 0.0
    fee_events = []
    nd_df = None
    try:
        nd_df = _filter_df_by_tenant_ids(net_deposits_df, tenant_ids)
        if nd_df is not None and not nd_df.empty and "net_deposit_today" in nd_df.columns:
            nd_df = nd_df.copy()
            nd_df["net_deposit_today"] = pd.to_numeric(
                nd_df["net_deposit_today"], errors="coerce"
            ).fillna(0)
            by_day = (
                nd_df.groupby("date", as_index=False)["net_deposit_today"].sum()
                .sort_values("date")
            )
            net_deposits_lifetime = float(by_day["net_deposit_today"].sum())
            for d_, a_ in zip(by_day["date"], by_day["net_deposit_today"]):
                amt = float(a_ or 0)
                if abs(amt) < 0.005:
                    continue
                d_iso = d_.isoformat() if hasattr(d_, "isoformat") else str(d_)
                net_deposit_events.append([d_iso, round(amt, 2)])
            if "fees_today" in nd_df.columns:
                nd_df["fees_today"] = pd.to_numeric(
                    nd_df["fees_today"], errors="coerce"
                ).fillna(0)
                fee_by_day = (
                    nd_df.groupby("date", as_index=False)["fees_today"].sum()
                    .sort_values("date")
                )
                fees_lifetime = float(fee_by_day["fees_today"].sum())
                for d_, a_ in zip(fee_by_day["date"], fee_by_day["fees_today"]):
                    amt = float(a_ or 0)
                    if abs(amt) < 0.005:
                        continue
                    d_iso = d_.isoformat() if hasattr(d_, "isoformat") else str(d_)
                    fee_events.append([d_iso, round(amt, 2)])
    except Exception as exc:
        app.logger.warning("Account net-deposits rollup failed: %s", exc)

    history_since = _account_created_for_scope(tenant_ids)

    # Account value, cash, and invested come from the same settled
    # mart_wealth_daily row Value & composition publishes. The live
    # broker snapshot (stg_account_balances) is only the fallback when
    # that mart has no account_value column yet.
    value_as_of_label = "As of now"
    try:
        from app.wealth import _fmt_as_of, _value_as_of_cutoff, settled_book_value
        book = settled_book_value(nd_df, _value_as_of_cutoff())
        if book is not None:
            account_value = float(book["account_value"])
            cash_balance = float(book["cash"])
            invested_value = account_value - cash_balance
            value_as_of_label = "As of " + _fmt_as_of(book["as_of"])
    except Exception as exc:
        app.logger.warning(
            "Settled account value unavailable, using broker balances: %s", exc,
        )

    kpis = {
        "account_value": account_value,
        "cash_balance": cash_balance,
        "invested_value": invested_value,
        "realized_pnl": realized_pnl,
        "unrealized_pnl": acct_unrealized,
        "dividend_income": dividend_income,
        "total_return": total_return,
        "net_deposits": round(net_deposits_lifetime, 2),
        "has_transfers": abs(net_deposits_lifetime) > 0.005,
        "fees": round(fees_lifetime, 2),
        "has_fees": abs(fees_lifetime) > 0.005,
        "as_of_label": value_as_of_label,
    }

    # ------------------------------------------------------------------
    # Chart 1: Cumulative P&L over time (summary) — from mart_daily_pnl
    # Chart 2: P&L by strategy, same daily marks, bucketed by primary
    # strategy per (tenant, symbol). Dumping open-group total_pnl on
    # today (the old _build_strategy_time_chart path) drew a vertical
    # cliff on any still-open book — a buy-and-hold account looked
    # nothing like the cumulative chart.
    # ------------------------------------------------------------------
    strategy_map = _primary_strategy_map(strat_summary_df, strat_class_df)
    strategy_from_daily = {}
    try:
        built = accounts_chart_payload(
            client, query_ids, current_df, strategy_map,
            display_tenant_ids=display_ids,
        )
        summary_chart = {
            k: built.get(k, [])
            for k in ("dates", "equity", "options", "dividends", "total")
        }
        strategy_from_daily = built.get("series") or {}
    except Exception as exc:
        app.logger.exception(
            "accounts chart query or build failed for account=%r: %s",
            selected_account, exc,
        )
        summary_chart = {"dates": [], "equity": [], "options": [], "dividends": [], "total": []}

    # ------------------------------------------------------------------
    # Windowed P&L cards (only when a time frame other than ALL is active).
    # These REPLACE the lifetime Realized / Dividends / Total Return cards
    # with their "this period" equivalents so the KPI row agrees with the
    # windowed charts + breakdown tables. The point-in-time cards
    # (Account Value / Cash / Invested / current Unrealized) always stay
    # "as of now". Net P&L this period and Dividends this period are the
    # windowed deltas of the cumulative chart series (so the top-line card
    # equals the chart's terminal for the same window); Realized this period
    # is summed straight from groups CLOSED within the window.
    # ------------------------------------------------------------------
    period_kpis = None
    breakdown_range_start = range_start
    if range_start is not None and summary_chart.get("dates"):
        dts = summary_chart["dates"]
        # Anchor the window on the LAST chart date (not today) so the card
        # deltas match the client-side chart rebase exactly — accounts.html
        # computes its cutoff from ``dates[dates.length-1]``. On a weekend
        # this differs from a today-anchored cutoff by a couple of days.
        card_cutoff = _accounts_range_start(
            selected_range, date.fromisoformat(dts[-1])
        ) or range_start
        # Use the same chart-date anchor for active-position inclusion. Using
        # date.today() here made the cards/charts and tables select different
        # windows whenever the mart lagged or the market was closed.
        breakdown_range_start = card_cutoff
        cutoff_iso = card_cutoff.isoformat()
        start_idx = next((i for i, d in enumerate(dts) if d >= cutoff_iso),
                         max(0, len(dts) - 1))
        tot = summary_chart.get("total") or []
        divs = summary_chart.get("dividends") or []
        net_period = round(tot[-1] - tot[start_idx], 2) if tot else 0.0
        div_period = round(divs[-1] - divs[start_idx], 2) if divs else 0.0
        realized_period = 0.0
        if (not strat_class_df.empty and "close_date" in strat_class_df.columns
                and "total_pnl" in strat_class_df.columns):
            cd = pd.to_datetime(strat_class_df["close_date"], errors="coerce").dt.date
            mask = (
                (strat_class_df.get("status") == "Closed")
                & cd.notna()
                & (cd >= card_cutoff)
            )
            realized_period = float(strat_class_df.loc[mask, "total_pnl"].sum())
        fees_period = sum(
            amt for d_iso, amt in fee_events if d_iso >= card_cutoff.isoformat()
        )
        period_kpis = {
            "net": net_period,
            "dividends": div_period,
            "realized": round(realized_period, 2),
            "fees": round(fees_period, 2),
            "start": dts[start_idx] if dts else None,
        }

    # ------------------------------------------------------------------
    # Chart 2: Strategy P&L over time
    # ------------------------------------------------------------------
    if strategy_from_daily and summary_chart.get("dates"):
        strategy_chart = {
            "dates": summary_chart["dates"],
            "series": strategy_from_daily,
        }
    else:
        strategy_chart = _build_strategy_time_chart(
            strat_class_df,
            dividend_events_df=div_events_df,
            dividend_strategy_map=_dividend_strategy_map(strat_summary_df),
        )

    # ------------------------------------------------------------------
    # Strategy summary table
    # ------------------------------------------------------------------
    # SQL is tenant-grained. Keep tenant_id through the display collapse
    # so colliding "Schwab Account" labels stay separate and drill links
    # can use ?tenant= instead of the shared display name.
    if not strat_summary_df.empty:
        _sum_cols = [c for c in num_cols if c in strat_summary_df.columns]
        _group_cols = [
            c for c in ("tenant_id", "account", "strategy")
            if c in strat_summary_df.columns
        ]
        strat_summary_df = (
            strat_summary_df.groupby(_group_cols, as_index=False)[_sum_cols]
            .sum()
        )
        strat_summary_df["win_rate"] = strat_summary_df.apply(
            lambda r: r["num_winners"] / (r["num_winners"] + r["num_losers"])
            if (r["num_winners"] + r["num_losers"]) > 0 else 0,
            axis=1,
        )
        strategy_rows = strat_summary_df.to_dict(orient="records")
        try:
            _tlabels = _tenant_label_map_for_user(getattr(current_user, "id", None))
        except Exception:
            _tlabels = {}
        if _tlabels:
            for _row in strategy_rows:
                _tid = _row.get("tenant_id")
                if _tid and _tid in _tlabels:
                    _row["account"] = _tlabels[_tid]
    else:
        strategy_rows = []

    # ------------------------------------------------------------------
    # Detailed breakdown tables (the per-symbol / strategy / sector /
    # subsector "CC Trading Summary" the Daily Review account scorecard
    # drills into). Same Stock | Options | Dividend | Net | % | Annualized
    # shape. The selected range controls which positions are listed; financial
    # amounts are coherent lifetime totals for those positions. All four pull
    # from POSITION_ATTRIBUTION_QUERY's lifetime mode. On a time-frame switch
    # the browser re-fetches these four tables from /accounts/breakdown
    # (accounts_breakdown_fragment) via the same _build_account_breakdowns
    # helper — no full page reload.
    # ------------------------------------------------------------------
    tag_breakdown = []
    # Tag Breakdown (leg-grained): match the user's Postgres leg tags to the
    # scoped legs by date-containment. Scoped to in-scope tenant_ids so a
    # narrowed account view only rolls up that account's tagged legs.
    # (Lifetime — not narrowed to active positions by the time filter; it stays
    # fixed while the four active-position breakdowns swap via the fragment.)
    try:
        from app.models import get_all_leg_tags_for_user as _get_all_leg_tags_for_user
        _tag_rows = _get_all_leg_tags_for_user(current_user.id, tenant_ids)
        tag_breakdown = _build_tag_breakdown(legs_df, _tag_rows)
    except Exception as exc:
        app.logger.warning("Account tag breakdown failed: %s", exc)

    breakdowns = _build_account_breakdowns(
        attribution_df, strat_class_df, breakdown_range_start
    )

    # Closed-group (close_date, total_pnl) pairs so the browser can recompute
    # "Realized (period)" instantly on a time-frame switch without a round trip
    # (see accounts.html realizedInWindow()).
    realized_events = []
    if (not strat_class_df.empty and "close_date" in strat_class_df.columns
            and "total_pnl" in strat_class_df.columns):
        _cd = pd.to_datetime(strat_class_df["close_date"], errors="coerce").dt.date
        _closed = strat_class_df[(strat_class_df.get("status") == "Closed") & _cd.notna()]
        _cd2 = pd.to_datetime(_closed["close_date"], errors="coerce").dt.date
        for d_, p_ in zip(_cd2, _closed["total_pnl"]):
            realized_events.append([d_.isoformat(), float(p_ or 0)])

    paper_only = False
    paper_aside = None
    try:
        from app.weekly_review import _paper_book_aside
        paper_only, paper_aside = _paper_book_aside(current_user.id, tenant_ids)
    except Exception as exc:
        app.logger.warning("Accounts paper aside failed: %s", exc)

    return render_template(
        "accounts.html",
        title="Accounts — Performance",
        kpis=kpis,
        paper_only=paper_only,
        paper_aside=paper_aside,
        summary_chart_json=json.dumps(summary_chart),
        strategy_chart_json=json.dumps(strategy_chart),
        realized_events_json=json.dumps(realized_events),
        net_deposit_events_json=json.dumps(net_deposit_events),
        fee_events_json=json.dumps(fee_events),
        strategy_rows=strategy_rows,
        position_breakdown=breakdowns["position_breakdown"],
        position_breakdown_totals=breakdowns["position_breakdown_totals"],
        strategy_breakdown=breakdowns["strategy_breakdown"],
        strategy_breakdown_totals=breakdowns["strategy_breakdown_totals"],
        sector_breakdown=breakdowns["sector_breakdown"],
        subsector_breakdown=breakdowns["subsector_breakdown"],
        tag_breakdown=tag_breakdown,
        accounts=all_accounts,
        selected_account=selected_account,
        account_scope_query=account_scope_query,
        selected_range=selected_range,
        period_kpis=period_kpis,
        history_since=history_since,
    )


# ----------------------------------------------------------------------
# /accounts/breakdown — HTML fragment for the 4 active-position breakdowns.
# Powers the INSTANT client-side time-frame switch on /accounts: the buttons
# slice the charts + recompute the KPI cards in the browser (no round trip)
# and fetch just this fragment to refresh the tables, instead of reloading the
# whole page (which re-ran the full BQ wave + re-initialized both charts).
def accounts_query_batch(tenant_filter, *, include_trades=False):
    """The tenant-scoped /accounts parallel batch.

    Shared by the view and the post-rebuild cache warmer. ``include_trades``
    is only needed when the account picker has no Postgres list (admin
    fallback); the full ``stg_history`` scan is skipped otherwise.
    """
    queries = {
        "balances": ACCOUNT_BALANCES_QUERY.format(tenant_filter=tenant_filter),
        "current": CURRENT_POSITIONS_QUERY.format(tenant_filter=tenant_filter),
        "strat_class": STRATEGY_CLASSIFICATION_QUERY.format(tenant_filter=tenant_filter),
        "strat_summary": ACCOUNT_POSITIONS_SUMMARY_QUERY.format(tenant_filter=tenant_filter),
        "div_events": ACCOUNT_DIVIDEND_EVENTS_QUERY.format(tenant_filter=tenant_filter),
        "attribution": _accounts_attribution_query(tenant_filter),
        "legs": ACCOUNT_LEGS_QUERY.format(tenant_filter=tenant_filter),
        "net_deposits": NET_DEPOSITS_QUERY.format(tenant_filter=tenant_filter),
    }
    if include_trades:
        queries["trades"] = TRADES_QUERY.format(tenant_filter=tenant_filter)
    return queries


def accounts_chart_payload(
    client, tenant_ids, current_df, strategy_map, display_tenant_ids=None,
):
    """Build (or cache-hit) the Accounts P&L chart payload.

    ``tenant_ids`` is the SQL scope (the full owned set for a non-admin).
    ``display_tenant_ids`` is the URL slice. The warehouse read stays on
    one cache key; the chart series is the accounts on the page.
    Same ``cached_payload`` key the view uses so a warmer run is a hit on
    the next /accounts load when the visible set is the query set.
    """
    chart_tenant_filter = _tenant_sql_and(tenant_ids)
    chart_df = cached_query_df(
        client,
        CHART_DATA_ALL_QUERY.format(tenant_filter=chart_tenant_filter),
        label="acct_chart_df",
    )
    visible = tenant_ids if display_tenant_ids is None else display_tenant_ids
    chart_df = _filter_df_by_tenant_ids(chart_df, visible)
    with timed("acct_chart"):
        return cached_payload(
            (
                "acct_chart",
                str(date.today()),
                frame_fingerprint(chart_df, current_df),
                tuple(sorted((f"{k[0]}|{k[1]}", str(v)) for k, v in strategy_map.items())),
            ),
            lambda: _build_account_chart_from_daily_pnl(
                chart_df, current_df, strategy_of=strategy_map,
            ),
        )


# Tenant-scoped exactly like /accounts; renders only the tables partial.
# ----------------------------------------------------------------------
@app.route("/accounts/breakdown")
@login_required
def accounts_breakdown_fragment():
    client = get_bigquery_client()
    selected_account = request.args.get("account", "")
    display_ids = _tenants_for_scope(selected_account)
    query_ids = _tenant_ids_for_queries(display_ids)
    tenant_ids = display_ids
    tenant_filter = _tenant_sql_and(query_ids)

    selected_range = (request.args.get("range", "ALL") or "ALL").upper()
    if selected_range not in ACCOUNTS_VALID_RANGES:
        selected_range = "ALL"
    anchor = _parse_date(request.args.get("anchor", ""))
    if anchor is None or anchor > date.today():
        anchor = date.today()
    range_start = _accounts_range_start(selected_range, anchor)

    try:
        dfs = _bq_parallel(client, {
            "attribution": _accounts_attribution_query(tenant_filter),
            "strat_class": STRATEGY_CLASSIFICATION_QUERY.format(tenant_filter=tenant_filter),
            "strat_summary": ACCOUNT_POSITIONS_SUMMARY_QUERY.format(tenant_filter=tenant_filter),
        })
        attribution_df = _filter_df_by_tenant_ids(dfs["attribution"], tenant_ids)
        strat_class_df = _filter_df_by_tenant_ids(dfs["strat_class"], tenant_ids)
        strat_summary_df = _filter_df_by_tenant_ids(dfs["strat_summary"], tenant_ids)
        strat_class_df = _apply_dividend_strategy_labels(strat_class_df, strat_summary_df)
    except Exception as exc:
        app.logger.warning("Account breakdown fragment query failed: %s", exc)
        # Empty frames render an empty (but valid) fragment.
        import pandas as _pd
        attribution_df = _pd.DataFrame()
        strat_class_df = _pd.DataFrame()

    breakdowns = _build_account_breakdowns(attribution_df, strat_class_df, range_start)
    return render_template(
        "_accounts_breakdowns.html",
        position_breakdown=breakdowns["position_breakdown"],
        position_breakdown_totals=breakdowns["position_breakdown_totals"],
        strategy_breakdown=breakdowns["strategy_breakdown"],
        strategy_breakdown_totals=breakdowns["strategy_breakdown_totals"],
        sector_breakdown=breakdowns["sector_breakdown"],
        subsector_breakdown=breakdowns["subsector_breakdown"],
        # So row-click drill-downs in the fragment carry the account scope
        # (the inline include on /accounts inherits this from the page).
        selected_account=selected_account,
    )



