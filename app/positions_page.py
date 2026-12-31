"""Positions list page (/positions).

Extracted verbatim from app/routes.py (routes.py refactor, Aug 2026).
Endpoint name is unchanged (`positions`); shared tenancy/label helpers
still live in app.routes.

DATE_FILTERED_QUERY duplicates the dividend-attribution semantics of
dbt/macros/attribute_dividends_to_strategy.sql on purpose (runtime date
params can't flow into a dbt macro) — see the ATTRIBUTION_INVARIANT
comments in both files.
"""

from datetime import datetime, date, timedelta  # noqa: F401

import pandas as pd
from flask import render_template, request
from flask_login import login_required, current_user
from google.cloud import bigquery

from app import app
from app.bigquery_client import get_bigquery_client
from app.extensions import limiter
from app.query_cache import cached_query_df
from app.skeleton import skeleton_page
# is_admin is not called directly here, but the positions fixtures
# patch.object(positions_page, "is_admin") — keep it importable.
from app.models import is_admin  # noqa: F401
from app.tenant_scope import (
    filter_df_by_tenant_ids as _filter_df_by_tenant_ids,
    tenant_sql_and as _tenant_sql_and,
)
from app.routes import (
    ACCOUNT_LEGS_QUERY,
    _norm_account_label,
    _norm_tag_date,
    _parse_date,
    _redirect_if_no_accounts,
    _tags_for_leg_range,
    _tenant_label_map_for_user,
    _tenants_for_scope,
    _user_account_list,
)


# Strategy Detail is paginated. Client-side table sort only reorders the
# current page, so the worst total on page 2 never reaches page 1.
# Sort the full aggregate here, then slice.
_STRATEGY_SORTS = {
    "account": "str",
    "strategy": "str",
    "status": "str",
    "total_return": "num",
    "realized": "num",
    "unrealized": "num",
    "dividends": "num",
    "win_rate": "num",
    "trades": "num",
    "wl": "num",
    "avg_pnl": "num",
    "avg_days": "num",
    "premium": "num",
}
_STRATEGY_SORT_FIELDS = {
    "total_return": "total_pnl",
    "realized": "realized_pnl",
    "unrealized": "unrealized_pnl",
    "dividends": "total_dividend_income",
    "win_rate": "win_rate",
    "trades": "num_individual_trades",
    "wl": "num_winners",
    "avg_pnl": "avg_pnl_per_trade",
    "avg_days": "avg_days_in_trade",
    "premium": "total_premium_received",
}


def _sort_number(value):
    if value is None:
        return 0.0
    try:
        if pd.isna(value):
            return 0.0
        number = float(value)
    except (TypeError, ValueError):
        return 0.0
    if number != number:
        return 0.0
    return number


def sort_strategy_detail_rows(rows, sort_key, sort_dir):
    """Sort the full Strategy Detail set. Unknown keys fall back to total return desc."""
    key = sort_key if sort_key in _STRATEGY_SORTS else "total_return"
    direction = sort_dir if sort_dir in ("asc", "desc") else "desc"

    def _value(row):
        if key == "account":
            primary = str(row.get("account_display") or row.get("account") or "").lower()
        elif key == "strategy":
            primary = str(row.get("strategy") or "").lower()
        elif key == "status":
            primary = str(row.get("status") or "").lower()
        else:
            primary = _sort_number(row.get(_STRATEGY_SORT_FIELDS[key]))
        return (
            primary,
            str(row.get("account_display") or row.get("account") or "").lower(),
            str(row.get("strategy") or "").lower(),
        )

    ordered = sorted(rows or [], key=_value, reverse=(direction == "desc"))
    return ordered, key, direction


def strategy_sort_next_dirs(active_key, active_dir):
    """Direction a column header should request. First click on a number is descending."""
    out = {}
    for key, kind in _STRATEGY_SORTS.items():
        if key == active_key:
            out[key] = "asc" if active_dir == "desc" else "desc"
        else:
            out[key] = "asc" if kind == "str" else "desc"
    return out


def _blank_missing_win_rates(rows):
    """0/0 closed groups are not a 0% win rate."""
    for row in rows or []:
        closed = _sort_number(row.get("num_winners")) + _sort_number(row.get("num_losers"))
        rate = row.get("win_rate")
        missing = rate is None or (isinstance(rate, float) and rate != rate)
        try:
            missing = missing or pd.isna(rate)
        except (TypeError, ValueError):
            pass
        if closed <= 0 or missing:
            row["win_rate"] = None
    return rows


# ------------------------------------------------------------------
# SQL: date-filtered re-aggregation of positions_summary
# This CANNOT be a dbt model because it requires runtime date parameters
# from the user's filter selection. It re-aggregates int_strategy_classification
# with a WHERE clause on dates — essentially positions_summary with a date window.
# ------------------------------------------------------------------
DATE_FILTERED_QUERY = """
-- Date-filtered re-aggregation that mirrors positions_summary so the date
-- picker on /positions stays consistent with the un-filtered mart. Mirrors
-- the dividends-as-first-class semantics:
--   * total_pnl folds in attributed dividend income
--   * Buy-and-Hold reclassified to "Dividend" only when the cash is a
--     real yield (≥ 2.5% of invested and ≥ 15% of the P&L story) or
--     dividends are ≥ 40% of (|price P&L| + dividends) — not merely
--     because a losing stock paid a coupon
--   * total_return preserved as alias of total_pnl for back-compat
--
-- ATTRIBUTION_INVARIANT: The dividend ranking + attribution + Buy-and-Hold
-- reclassification logic below MUST stay in sync with the canonical
-- definition in dbt/macros/attribute_dividends_to_strategy.sql (which is
-- imported by dbt/models/marts/positions_summary.sql). This runtime SQL
-- can't call the dbt macro directly because dbt macros compile at
-- `dbt build` time, not at request time, and we need the start_date /
-- end_date URL params to flow into the source filter. The duplication is
-- intentional and documented; if you change the macro, mirror the change
-- here AND verify with the integration test
-- tests/test_positions_filter_discipline.py::test_date_filtered_at_full_window_matches_mart.
WITH classified AS (
    SELECT *
    FROM `ccwj-dbt.analytics.int_strategy_classification`
    WHERE open_date <= @end_date
      AND COALESCE(close_date, CURRENT_DATE()) >= @start_date
      {tenant_filter}
),

-- Same outcome grain as positions_summary. A vertical is one result
-- when each short pairs with a mutually nearest long. Unequal counts,
-- or a nearest strike that is not mutual, stay one result for that day.
-- A straddle, strangle, or iron condor is one result for that open date
-- and expiry. $0 is neither. ATTRIBUTION_INVARIANT with the mart's
-- outcome_units / unit_counts CTEs.
vertical_legs AS (
    SELECT *
    FROM classified
    WHERE strategy IN (
        'Call Spread', 'Put Spread',
        'Diagonal Call Spread', 'Diagonal Put Spread'
    )
),

vertical_balance AS (
    SELECT
        tenant_id, account, user_id, symbol, strategy, open_date, option_expiry,
        COUNTIF(direction = 'Sold') AS n_short,
        COUNTIF(direction = 'Bought') AS n_long
    FROM vertical_legs
    GROUP BY 1, 2, 3, 4, 5, 6, 7
),

vertical_pairs AS (
    SELECT
        s.tenant_id, s.account, s.user_id, s.symbol, s.strategy,
        s.open_date, s.option_expiry,
        s.trade_symbol AS short_symbol,
        l.trade_symbol AS long_symbol,
        ABS(s.option_strike - l.option_strike) AS dist,
        CASE
            WHEN UPPER(LEFT(COALESCE(s.option_type, ''), 1)) = 'P'
                THEN IF(l.option_strike < s.option_strike, 0, 1)
            ELSE IF(l.option_strike > s.option_strike, 0, 1)
        END AS wing_penalty
    FROM vertical_legs s
    JOIN vertical_legs l
        ON s.account = l.account
        AND (s.user_id IS NOT DISTINCT FROM l.user_id)
        AND (s.tenant_id IS NOT DISTINCT FROM l.tenant_id)
        AND s.symbol = l.symbol
        AND s.strategy = l.strategy
        AND (s.open_date IS NOT DISTINCT FROM l.open_date)
        AND (s.option_expiry IS NOT DISTINCT FROM l.option_expiry)
        AND s.direction = 'Sold'
        AND l.direction = 'Bought'
),

vertical_ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY tenant_id, account, user_id, symbol, strategy,
                open_date, option_expiry, short_symbol
            ORDER BY dist, wing_penalty, long_symbol
        ) AS rn_short,
        ROW_NUMBER() OVER (
            PARTITION BY tenant_id, account, user_id, symbol, strategy,
                open_date, option_expiry, long_symbol
            ORDER BY dist, wing_penalty, short_symbol
        ) AS rn_long
    FROM vertical_pairs
),

vertical_mutual AS (
    SELECT *
    FROM vertical_ranked
    WHERE rn_short = 1 AND rn_long = 1
),

vertical_mutual_n AS (
    SELECT
        tenant_id, account, user_id, symbol, strategy, open_date, option_expiry,
        COUNT(*) AS n_mutual
    FROM vertical_mutual
    GROUP BY 1, 2, 3, 4, 5, 6, 7
),

vertical_pair_key AS (
    SELECT
        m.tenant_id, m.account, m.user_id, m.trade_symbol, m.pair_key
    FROM (
        SELECT tenant_id, account, user_id, short_symbol AS trade_symbol,
            short_symbol AS pair_key,
            symbol, strategy, open_date, option_expiry
        FROM vertical_mutual
        UNION ALL
        SELECT tenant_id, account, user_id, long_symbol,
            short_symbol,
            symbol, strategy, open_date, option_expiry
        FROM vertical_mutual
    ) m
    JOIN vertical_balance b
        ON m.account = b.account
        AND (m.user_id IS NOT DISTINCT FROM b.user_id)
        AND (m.tenant_id IS NOT DISTINCT FROM b.tenant_id)
        AND m.symbol = b.symbol
        AND m.strategy = b.strategy
        AND (m.open_date IS NOT DISTINCT FROM b.open_date)
        AND (m.option_expiry IS NOT DISTINCT FROM b.option_expiry)
    JOIN vertical_mutual_n n
        ON m.account = n.account
        AND (m.user_id IS NOT DISTINCT FROM n.user_id)
        AND (m.tenant_id IS NOT DISTINCT FROM n.tenant_id)
        AND m.symbol = n.symbol
        AND m.strategy = n.strategy
        AND (m.open_date IS NOT DISTINCT FROM n.open_date)
        AND (m.option_expiry IS NOT DISTINCT FROM n.option_expiry)
    WHERE b.n_short = b.n_long
      AND b.n_short > 0
      AND n.n_mutual = b.n_short
),

leg_units AS (
    SELECT
        c.*,
        CASE
            WHEN c.strategy IN (
                'Call Spread', 'Put Spread',
                'Diagonal Call Spread', 'Diagonal Put Spread'
            )
            THEN COALESCE(
                vk.pair_key,
                CONCAT(
                    COALESCE(CAST(c.open_date AS STRING), ''),
                    '|',
                    COALESCE(CAST(c.option_expiry AS STRING), ''),
                    '|day'
                )
            )
            WHEN c.strategy IN ('Straddle', 'Strangle', 'Iron Condor')
            THEN CONCAT(
                COALESCE(CAST(c.open_date AS STRING), ''),
                '|',
                COALESCE(CAST(c.option_expiry AS STRING), ''),
                '|day'
            )
            ELSE c.trade_symbol
        END AS unit_key
    FROM classified c
    LEFT JOIN vertical_pair_key vk
        ON c.account = vk.account
        AND (c.user_id IS NOT DISTINCT FROM vk.user_id)
        AND (c.tenant_id IS NOT DISTINCT FROM vk.tenant_id)
        AND c.trade_symbol = vk.trade_symbol
),

outcome_units AS (
    SELECT
        tenant_id,
        account,
        user_id,
        symbol,
        strategy,
        unit_key,
        LOGICAL_AND(status = 'Closed') AS unit_closed,
        SUM(total_pnl) AS unit_pnl
    FROM leg_units
    GROUP BY 1, 2, 3, 4, 5, 6
),

unit_counts AS (
    SELECT
        tenant_id,
        account,
        user_id,
        symbol,
        strategy,
        COUNTIF(unit_closed AND ROUND(unit_pnl, 2) > 0) AS num_winners,
        COUNTIF(unit_closed AND ROUND(unit_pnl, 2) < 0) AS num_losers,
        COUNTIF(unit_closed AND ROUND(unit_pnl, 2) != 0) AS num_decided,
        COUNTIF(unit_closed) AS num_closed_units,
        SUM(IF(unit_closed, unit_pnl, 0)) AS closed_unit_pnl
    FROM outcome_units
    GROUP BY 1, 2, 3, 4, 5
),

-- Read dividends from int_dividend_events (per-event). int_dividend_events
-- UNIONs CSV-reported dividends (from stg_history.action='dividend') with
-- yfinance-synthesized ex-div × holdings events. Reading stg_history
-- directly here was broken for ~99% of users: Schwab Connect drops
-- DIVIDEND_OR_INTEREST transactions and most users have never run a manual
-- CSV upload, so JEPI / JEPQ / SCHD positions reported $0 dividend income
-- on /position even when the user clearly owned thousands of shares for
-- years. Going through int_dividend_events instead respects the date
-- range filter while picking up synthetic dividends.
dividends AS (
    SELECT
        tenant_id,
        account,
        user_id,
        symbol,
        SUM(amount) AS total_dividend_income,
        COUNT(*) AS dividend_count
    FROM `ccwj-dbt.analytics.int_dividend_events`
    WHERE trade_date >= @start_date
      AND trade_date <= @end_date
      {tenant_filter}
    GROUP BY 1, 2, 3, 4
),

strategy_summary AS (
    SELECT
        c.tenant_id,
        c.account,
        c.user_id,
        c.symbol,
        c.strategy,

        -- Match positions_summary's 2-state status. The mart deliberately
        -- folds "both open and closed positions for this (account, symbol,
        -- strategy)" into 'Open' rather than emitting a 3rd 'Mixed' state,
        -- per its inline comment "to keep the UX simple". This runtime
        -- query used to emit 'Mixed' too, so the same page showed
        -- different status counts in the all-time view (mart, no Mixed)
        -- vs the date-filtered view (runtime, with Mixed). Folding here
        -- restores ATTRIBUTION_INVARIANT and stops users from seeing
        -- chips that vanish when they clear the date filter.
        CASE
            WHEN COUNTIF(c.status = 'Open') > 0 THEN 'Open'
            ELSE 'Closed'
        END AS status,

        SUM(c.total_pnl) AS total_pnl,
        -- Use pre-split realized_pnl / unrealized_pnl from
        -- int_strategy_classification rather than deriving from total_pnl
        -- by status. The pre-split version correctly attributes the
        -- already-realized portion of a still-open equity session (one
        -- with interim sells) to realized_pnl. The old "CASE WHEN
        -- status='Closed' THEN total_pnl" derivation lumped 100% of an
        -- Open session's P&L into unrealized — even after the trader
        -- had banked $X selling half the position. positions_summary has
        -- always done it this way; this restores ATTRIBUTION_INVARIANT.
        SUM(c.realized_pnl)   AS realized_pnl,
        SUM(c.unrealized_pnl) AS unrealized_pnl,

        SUM(c.premium_received) AS total_premium_received,
        SUM(ABS(c.premium_paid)) AS total_premium_paid,

        COUNT(*) AS num_trade_groups,
        SUM(c.num_trades) AS num_individual_trades,  -- DRIPs excluded in int_equity_sessions
        MAX(COALESCE(uc.num_winners, 0)) AS num_winners,
        MAX(COALESCE(uc.num_losers, 0)) AS num_losers,
        MAX(COALESCE(uc.num_closed_units, 0)) AS num_closed_units,

        SAFE_DIVIDE(
            MAX(COALESCE(uc.num_winners, 0)),
            NULLIF(MAX(COALESCE(uc.num_decided, 0)), 0)
        ) AS win_rate,

        -- Same closed-trade average as positions_summary. A spread is
        -- one trade. $0 stays in the denominator. Open trades are out.
        SAFE_DIVIDE(
            MAX(COALESCE(uc.closed_unit_pnl, 0)),
            NULLIF(MAX(COALESCE(uc.num_closed_units, 0)), 0)
        ) AS avg_pnl_per_trade,

        ROUND(AVG(c.days_in_trade), 1) AS avg_days_in_trade,
        MIN(c.open_date) AS first_trade_date,
        MAX(COALESCE(c.close_date, CURRENT_DATE())) AS last_trade_date

    FROM classified c
    LEFT JOIN unit_counts uc
        ON (c.tenant_id IS NOT DISTINCT FROM uc.tenant_id)
        AND c.account = uc.account
        AND (c.user_id IS NOT DISTINCT FROM uc.user_id)
        AND c.symbol = uc.symbol
        AND c.strategy = uc.strategy
    GROUP BY 1, 2, 3, 4, 5
),

with_dividend_rank AS (
    SELECT
        ss.*,
        ROW_NUMBER() OVER (
            PARTITION BY ss.tenant_id, ss.account, ss.user_id, ss.symbol
            ORDER BY
                CASE ss.strategy
                    WHEN 'Wheel'        THEN 1
                    WHEN 'Covered Call'  THEN 2
                    WHEN 'Buy and Hold'  THEN 3
                    ELSE 99
                END
        ) AS dividend_rank
    FROM strategy_summary ss
),

with_attributed AS (
    SELECT
        wdr.*,
        CASE WHEN wdr.dividend_rank = 1
            THEN COALESCE(d.total_dividend_income, 0)
            ELSE 0
        END AS attributed_dividend_income,
        CASE WHEN wdr.dividend_rank = 1
            THEN COALESCE(d.dividend_count, 0)
            ELSE 0
        END AS attributed_dividend_count
    FROM with_dividend_rank wdr
    LEFT JOIN dividends d
        ON (wdr.tenant_id IS NOT DISTINCT FROM d.tenant_id)
        AND wdr.account = d.account
        AND (wdr.user_id IS NOT DISTINCT FROM d.user_id)
        AND wdr.symbol = d.symbol
),

-- Lifetime capital (NOT windowed) so a full-history date filter matches
-- positions_summary. Same two sources as the mart. ATTRIBUTION_INVARIANT.
invested AS (
    SELECT
        tenant_id,
        account,
        user_id,
        symbol,
        SUM(ABS(amount)) AS fill_capital
    FROM `ccwj-dbt.analytics.int_equity_fills`
    WHERE action = 'equity_buy'
      {tenant_filter}
    GROUP BY 1, 2, 3, 4
),

current_basis AS (
    SELECT
        tenant_id,
        account,
        user_id,
        underlying_symbol AS symbol,
        SUM(ABS(COALESCE(cost_basis, 0))) AS cost_basis
    FROM `ccwj-dbt.analytics.stg_current`
    WHERE instrument_type = 'Equity'
      {tenant_filter}
    GROUP BY 1, 2, 3, 4
),

final AS (
    SELECT
        wa.tenant_id,
        wa.account,
        wa.user_id,
        wa.symbol,
        CASE
            WHEN wa.dividend_rank = 1
                 AND wa.strategy = 'Buy and Hold'
                 AND wa.attributed_dividend_income > 0
                 AND (
                     (
                         GREATEST(COALESCE(inv.fill_capital, 0), COALESCE(cb.cost_basis, 0)) >= 200
                         AND SAFE_DIVIDE(
                                 wa.attributed_dividend_income,
                                 GREATEST(COALESCE(inv.fill_capital, 0), COALESCE(cb.cost_basis, 0))
                             ) >= 0.025
                         AND SAFE_DIVIDE(
                                 wa.attributed_dividend_income,
                                 ABS(wa.total_pnl) + wa.attributed_dividend_income
                             ) >= 0.15
                     )
                     OR SAFE_DIVIDE(
                            wa.attributed_dividend_income,
                            ABS(wa.total_pnl) + wa.attributed_dividend_income
                        ) >= 0.40
                 )
                THEN 'Dividend'
            ELSE wa.strategy
        END AS strategy,
        wa.status,
        ROUND(wa.total_pnl + wa.attributed_dividend_income, 2) AS total_pnl,
        ROUND(wa.total_pnl, 2)        AS trade_only_pnl,
        ROUND(wa.realized_pnl, 2)     AS realized_pnl,
        ROUND(wa.unrealized_pnl, 2)   AS unrealized_pnl,
        ROUND(wa.total_premium_received, 2) AS total_premium_received,
        ROUND(wa.total_premium_paid, 2) AS total_premium_paid,
        wa.num_trade_groups,
        wa.num_individual_trades,
        wa.num_winners,
        wa.num_losers,
        wa.num_closed_units,
        ROUND(wa.win_rate, 4) AS win_rate,
        ROUND(wa.avg_pnl_per_trade, 2) AS avg_pnl_per_trade,
        wa.avg_days_in_trade,
        wa.first_trade_date,
        wa.last_trade_date,
        ROUND(wa.attributed_dividend_income, 2) AS total_dividend_income,
        wa.attributed_dividend_count            AS dividend_count,
        ROUND(wa.total_pnl + wa.attributed_dividend_income, 2) AS total_return
    FROM with_attributed wa
    LEFT JOIN invested inv
        ON (wa.tenant_id IS NOT DISTINCT FROM inv.tenant_id)
        AND wa.account = inv.account
        AND (wa.user_id IS NOT DISTINCT FROM inv.user_id)
        AND wa.symbol = inv.symbol
    LEFT JOIN current_basis cb
        ON (wa.tenant_id IS NOT DISTINCT FROM cb.tenant_id)
        AND wa.account = cb.account
        AND (wa.user_id IS NOT DISTINCT FROM cb.user_id)
        AND wa.symbol = cb.symbol
)

SELECT * FROM final
ORDER BY tenant_id, account, user_id, symbol, strategy
"""

# ------------------------------------------------------------------
# Default (no date filter): use the pre-built mart
# ------------------------------------------------------------------
DEFAULT_QUERY = """
    SELECT *
    FROM `ccwj-dbt.analytics.positions_summary`
    WHERE 1=1 {tenant_filter}
    ORDER BY account, symbol, strategy
"""

ERROR_DEFAULTS = dict(
    title="Positions",
    error="",
    rows=[],
    symbol_rows=[],
    kpis={},
    strategy_chart=[],
    accounts=[],
    strategies=[],
    symbols=[],
    subsectors=[],
    sectors=[],
    tags=[],
    user_accounts=[],
    status_counts={"Open": 0, "Closed": 0, "Mixed": 0},
    open_symbol_count=0,
    selected_account="",
    selected_strategy="",
    selected_statuses=[],
    selected_symbol="",
    selected_subsector="",
    selected_sector="",
    selected_tag="",
    selected_start_date="",
    selected_end_date="",
    date_filtered=False,
    page=1,
    sort_key="total_return",
    sort_dir="desc",
    sort_next=strategy_sort_next_dirs("total_return", "desc"),
    total_pages=1,
    total_rows=0,
    per_page=25,
    today=date.today(),
    timedelta=timedelta,
    view_accounts=[],
    paper_fills=[],
)


def _accounts_in_view(
    filtered, *, selected_account, user_accounts, tenant_labels, scoped_labels=None,
):
    """Display labels for accounts represented in the current positions view.

    Headline KPIs / chips read ``filtered``. The hero subtitle must list
    the same accounts — ``user_accounts`` is the auth list (every linked
    account) and is the wrong source once a filter is on. Fallback to the
    auth list only when the view is empty and unfiltered, so connected-but-
    empty copy still has names.
    """
    selected_account = (selected_account or "").strip()
    if selected_account:
        return [selected_account]
    user_accounts = list(user_accounts or [])
    if filtered is None or getattr(filtered, "empty", True):
        # An explicit tenant scope (including paper-only) must not fall
        # back to every linked account. That fallback said "Across 8
        # accounts" on a paper book that had not synced yet.
        if scoped_labels:
            return list(scoped_labels)
        return user_accounts
    tenant_labels = tenant_labels or {}
    cols = [c for c in ("tenant_id", "account") if c in filtered.columns]
    if not cols:
        return user_accounts
    labels = []
    seen = set()
    for rec in filtered[cols].drop_duplicates().to_dict(orient="records"):
        tid = rec.get("tenant_id")
        acct = rec.get("account")
        label = (tenant_labels.get(tid) if tid else None) or _norm_account_label(acct)
        # Count physical accounts (tenant_id), not colliding broker labels
        # like five "Schwab Account" rows. Display still prefers the
        # disambiguated nickname from tenant_labels.
        key = tid if tid not in (None, "") else label
        if not label or key in seen:
            continue
        seen.add(key)
        labels.append(label)
    labels.sort(key=lambda s: str(s).lower())
    return labels


def _joined_strategy_names(values) -> str:
    """Comma-separated strategy labels for one symbol.

    A null strategy is a real warehouse row (an open lot the classifier
    has not named). Sorting that None next to a string raises, and the
    symbol table never renders.
    """
    names = []
    seen = set()
    series = values.dropna() if hasattr(values, "dropna") else values
    unique = series.unique() if hasattr(series, "unique") else series
    for value in unique:
        text = str(value).strip()
        if not text or text.lower() in {"nan", "none", "<na>"}:
            continue
        if text not in seen:
            seen.add(text)
            names.append(text)
    return ", ".join(sorted(names))


def _requested_page() -> int:
    """1-based page from ``?page=``. A missing or non-integer value is page 1."""
    raw = request.args.get("page", "1")
    try:
        page = int(str(raw).strip() or "1")
    except (TypeError, ValueError):
        return 1
    return page if page >= 1 else 1


def _strategy_chart_rows(filtered):
    """Per-strategy stacked bars: realized (incl. dividends) vs unrealized.

    ``positions_summary.total_pnl`` folds attributed dividends into the
    headline number while ``realized_pnl`` / ``unrealized_pnl`` stay
    trade-only. Folding dividends into the realized series keeps the
    stacked total equal to that headline without a third color.
    """
    if filtered is None or getattr(filtered, "empty", True):
        return []
    if "strategy" not in filtered.columns:
        return []
    cols = [c for c in ("realized_pnl", "unrealized_pnl", "total_dividend_income")
            if c in filtered.columns]
    if "realized_pnl" not in cols or "unrealized_pnl" not in cols:
        return []
    g = filtered.groupby("strategy", dropna=False)[cols].sum()
    div = g["total_dividend_income"] if "total_dividend_income" in g.columns else 0
    g = g.assign(
        realized=g["realized_pnl"] + div,
        unrealized=g["unrealized_pnl"],
    )
    g["total"] = g["realized"] + g["unrealized"]
    g = g.sort_values("total", ascending=False)
    return [
        {
            "strategy": (idx if idx is not None else "Unknown"),
            "realized": float(row["realized"]),
            "unrealized": float(row["unrealized"]),
        }
        for idx, row in g.iterrows()
    ]


# Trade-group grain (one row per equity session / option contract) used to
# rebuild the positions frame scoped to ONLY a tagged leg. Mirrors the columns
# positions_summary aggregates so the tag-scoped rollup lands on the same grain.
POSITIONS_TAG_STRAT_QUERY = """
    SELECT
        s.tenant_id, s.account, s.user_id, s.symbol, s.strategy, s.status,
        s.open_date, s.close_date, s.option_expiry, s.trade_symbol, s.days_in_trade,
        s.direction, s.option_strike, s.option_type,
        s.total_pnl, s.realized_pnl, s.unrealized_pnl,
        s.num_trades, s.premium_received, s.premium_paid, s.is_winner,
        CASE
            WHEN s.trade_group_type = 'option_contract' THEN (
                SELECT MAX(GREATEST(
                    COALESCE(c.contracts_sold_to_open, 0),
                    COALESCE(c.contracts_bought_to_open, 0)
                ))
                FROM `ccwj-dbt.analytics.int_option_contracts` c
                WHERE c.tenant_id IS NOT DISTINCT FROM s.tenant_id
                  AND c.account = s.account
                  AND c.user_id IS NOT DISTINCT FROM s.user_id
                  AND c.trade_symbol = s.trade_symbol
            )
        END AS quantity
    FROM `ccwj-dbt.analytics.int_strategy_classification` s
    WHERE 1=1 {tenant_filter}
"""


def reconcile_position_rows(symbol_rows, strategy_rows, kpis) -> None:
    """Make symbol and strategy rows add to the whole-dollar hero.

    Realized, unrealized, and dividends each sum to the hero component.
    A row's shown total is those three figures, so it still adds across
    and the column total matches the headline.
    """
    from app.book_totals import reconcile_component_rows

    components = ("realized_pnl", "unrealized_pnl", "total_dividend_income")
    targets = {
        "realized_pnl": (kpis or {}).get("realized_pnl") or 0,
        "unrealized_pnl": (kpis or {}).get("unrealized_pnl") or 0,
        "total_dividend_income": (kpis or {}).get("dividend_income") or 0,
    }
    reconcile_component_rows(symbol_rows or [], components, targets)
    reconcile_component_rows(strategy_rows or [], components, targets)


def strategy_rollup_frame(filtered):
    """Account × strategy rows for the Positions strategy table.

    Average P&L weights by ``num_closed_units`` when the warehouse has
    rebuilt that column, so a two-leg spread counts once. Before that
    column exists, each symbol row is one unweighted average. Average
    days weight by ``num_trade_groups`` when that column is present.
    """
    if filtered is None or getattr(filtered, "empty", True):
        return filtered.iloc[0:0].copy() if filtered is not None else pd.DataFrame()
    work = filtered.copy()
    avg_vals = (
        pd.to_numeric(work["avg_pnl_per_trade"], errors="coerce")
        if "avg_pnl_per_trade" in work.columns
        else pd.Series(pd.NA, index=work.index, dtype="Float64")
    )
    if "num_closed_units" in work.columns:
        avg_w = pd.to_numeric(work["num_closed_units"], errors="coerce").fillna(0)
    else:
        avg_w = avg_vals.notna().astype(float)
    avg_w = avg_w.where(avg_vals.notna(), 0).fillna(0)
    days_vals = (
        pd.to_numeric(work["avg_days_in_trade"], errors="coerce")
        if "avg_days_in_trade" in work.columns
        else pd.Series(pd.NA, index=work.index, dtype="Float64")
    )
    if "num_trade_groups" in work.columns:
        days_w = pd.to_numeric(work["num_trade_groups"], errors="coerce").fillna(0)
    else:
        days_w = days_vals.notna().astype(float)
    days_w = days_w.where(days_vals.notna(), 0).fillna(0)
    work["_avg_mass"] = avg_vals.fillna(0) * avg_w
    work["_avg_w"] = avg_w
    work["_days_mass"] = days_vals.fillna(0) * days_w
    work["_days_w"] = days_w
    grain = (
        (["tenant_id"] if "tenant_id" in work.columns else [])
        + ["account", "strategy"]
    )
    strat_agg = (
        work.groupby(grain, dropna=False)
        .agg(
            status=("status", lambda xs: "Open" if (xs == "Open").any() else "Closed"),
            total_pnl=("total_pnl", "sum"),
            realized_pnl=("realized_pnl", "sum"),
            unrealized_pnl=("unrealized_pnl", "sum"),
            total_premium_received=("total_premium_received", "sum"),
            total_dividend_income=("total_dividend_income", "sum"),
            total_return=("total_return", "sum"),
            num_individual_trades=("num_individual_trades", "sum"),
            num_winners=("num_winners", "sum"),
            num_losers=("num_losers", "sum"),
            _avg_mass=("_avg_mass", "sum"),
            _avg_w=("_avg_w", "sum"),
            _days_mass=("_days_mass", "sum"),
            _days_w=("_days_w", "sum"),
        )
        .reset_index()
    )
    strat_agg["avg_pnl_per_trade"] = strat_agg["_avg_mass"] / strat_agg["_avg_w"].replace(0, pd.NA)
    strat_agg["avg_days_in_trade"] = strat_agg["_days_mass"] / strat_agg["_days_w"].replace(0, pd.NA)
    return strat_agg.drop(columns=["_avg_mass", "_avg_w", "_days_mass", "_days_w"])


def _rollup_classification_rows(sc):
    """Roll classification rows to the positions grain.

    Winners, losers, and average P&L use one outcome per spread. A
    closed $0 stays in the average and out of the win rate.
    """
    from app.outcome_units import closed_outcome_units

    grain = ["tenant_id", "account", "user_id", "symbol", "strategy"]
    for col in grain:
        if col not in sc.columns:
            sc = sc.copy()
            sc[col] = None
    def _grain_key(row):
        parts = []
        for col in grain:
            value = row.get(col) if hasattr(row, "get") else None
            try:
                if value is None or pd.isna(value):
                    parts.append("")
                    continue
            except (TypeError, ValueError):
                pass
            parts.append(str(value))
        return tuple(parts)

    records = sc.to_dict("records")
    buckets = {}
    order = []
    for row in records:
        key = _grain_key(row)
        if key not in buckets:
            buckets[key] = []
            order.append(key)
        buckets[key].append(row)
    outcome = {}
    for key in order:
        units = closed_outcome_units(buckets[key])
        closed_n = len(units)
        outcome[key] = {
            "num_winners": sum(1 for unit in units if unit["pnl"] > 0),
            "num_losers": sum(1 for unit in units if unit["pnl"] < 0),
            "num_closed_units": closed_n,
            "avg_pnl_per_trade": round(sum(unit["pnl"] for unit in units) / closed_n, 2) if closed_n else 0.0,
        }

    for c in ["total_pnl", "realized_pnl", "unrealized_pnl",
              "premium_received", "premium_paid", "num_trades", "days_in_trade"]:
        if c in sc.columns:
            sc[c] = pd.to_numeric(sc[c], errors="coerce").fillna(0)
    _closed = sc["status"].astype(str).eq("Closed")
    sc["_open_cnt"] = (~_closed).astype(int)
    sc["_premium_paid_abs"] = sc["premium_paid"].abs()
    grouped = (
        sc.groupby(grain, dropna=False)
        .agg(
            total_pnl=("total_pnl", "sum"),
            realized_pnl=("realized_pnl", "sum"),
            unrealized_pnl=("unrealized_pnl", "sum"),
            total_premium_received=("premium_received", "sum"),
            total_premium_paid=("_premium_paid_abs", "sum"),
            num_trade_groups=("total_pnl", "size"),
            num_individual_trades=("num_trades", "sum"),
            _open_cnt=("_open_cnt", "sum"),
            avg_days_in_trade=("days_in_trade", "mean"),
        )
        .reset_index()
    )
    grouped["status"] = grouped["_open_cnt"].gt(0).map({True: "Open", False: "Closed"})
    extras = []
    for _, row in grouped.iterrows():
        key = _grain_key(row)
        extras.append(outcome.get(key, {
            "num_winners": 0, "num_losers": 0,
            "num_closed_units": 0, "avg_pnl_per_trade": 0.0,
        }))
    extra_df = pd.DataFrame(extras)
    for col in extra_df.columns:
        grouped[col] = extra_df[col].to_numpy()
    _n_closed = grouped["num_winners"] + grouped["num_losers"]
    _denom = _n_closed.where(_n_closed > 0, 1)
    grouped["win_rate"] = (grouped["num_winners"] / _denom).where(_n_closed > 0, pd.NA)
    grouped["total_dividend_income"] = 0.0
    grouped["dividend_count"] = 0
    grouped["total_return"] = grouped["total_pnl"].round(2)
    for c in ["total_pnl", "realized_pnl", "unrealized_pnl",
              "total_premium_received", "total_premium_paid", "avg_days_in_trade"]:
        grouped[c] = grouped[c].round(2)
    return grouped.drop(columns=["_open_cnt"])


def _tag_scoped_positions_df(client, tenant_ids, tenant_filter, tag_rows,
                             selected_tag, base_df,
                             start_date=None, end_date=None):
    """Rebuild the positions_summary-shaped frame scoped to ONLY the legs that
    carry ``selected_tag``.

    A user tag anchors a single LEG (one chapter of a (tenant, symbol)), but
    ``positions_summary`` is per (tenant, account, symbol, strategy) — it rolls
    up EVERY leg of the symbol. Filtering the mart by "this symbol has a tagged
    leg" therefore reported the WHOLE symbol's P&L (all 8 ASTS legs) when only
    one leg (Leg 8) was tagged — realized $5,624 shown for an earningsfollower
    tag that only owns the +$905 open leg. This re-aggregates
    ``int_strategy_classification`` trade groups, keeping only those whose
    ``open_date`` falls inside a tagged leg's ``[open_date, last_activity_date]``
    window (the same date-containment ``_tags_for_leg_range`` and the Position
    Detail leg scoping use), then rolls them up to the mart's grain so the KPI
    hero and both tables read the tagged-leg P&L only.

    Dividends / premium-collected are attributed per symbol in the mart and
    can't be leg-scoped, so ``total_dividend_income`` is 0 here and
    ``total_return`` == trade P&L — consistent with the /accounts Tag Breakdown,
    which also sums combined leg P&L without dividends.
    """
    empty = base_df.iloc[0:0].copy()
    if not selected_tag or not tag_rows:
        return empty

    # 1) Tagged leg date windows per (tenant, symbol).
    try:
        legs_df = cached_query_df(
            client, ACCOUNT_LEGS_QUERY.format(tenant_filter=tenant_filter)
        )
    except Exception:
        return empty
    legs_df = _filter_df_by_tenant_ids(legs_df, tenant_ids)
    ranges_by_key = {}  # (tenant_id, symbol_upper) -> [(lo_date, hi_date), ...]
    if not legs_df.empty:
        for _, lr in legs_df.iterrows():
            matched = _tags_for_leg_range(
                tag_rows, lr.get("tenant_id"),
                lr.get("open_date"), lr.get("last_activity_date"),
                symbol=lr.get("symbol"),
            )
            if selected_tag not in matched:
                continue
            tid = str(lr.get("tenant_id") or "")
            sym = str(lr.get("symbol") or "").upper()
            lo = _norm_tag_date(lr.get("open_date"))
            hi = _norm_tag_date(lr.get("last_activity_date")) or lo
            ranges_by_key.setdefault((tid, sym), []).append((lo, hi))
    if not ranges_by_key:
        return empty

    # 2) Trade groups for the in-scope tenants.
    try:
        sc = cached_query_df(
            client, POSITIONS_TAG_STRAT_QUERY.format(tenant_filter=tenant_filter)
        )
    except Exception:
        return empty
    sc = _filter_df_by_tenant_ids(sc, tenant_ids)
    if sc.empty:
        return empty

    # 3) Keep trade groups whose open_date lands inside a tagged leg window for
    #    the SAME (tenant, symbol). An optional date-filter window narrows
    #    further so tag + time-range combine sanely.
    def _in_tag(row):
        key = (str(row.get("tenant_id") or ""),
               str(row.get("symbol") or "").upper())
        wins = ranges_by_key.get(key)
        if not wins:
            return False
        od = _norm_tag_date(row.get("open_date"))
        if od is None:
            return False
        if start_date is not None and od < start_date:
            return False
        if end_date is not None and od > end_date:
            return False
        for lo, hi in wins:
            if (lo is None or od >= lo) and (hi is None or od <= hi):
                return True
        return False

    sc = sc[sc.apply(_in_tag, axis=1)]
    if sc.empty:
        return empty

    # 4) Coerce + roll up to the positions_summary grain
    #    (tenant, account, user_id, symbol, strategy). A spread is one
    #    outcome, matching the mart.
    grouped = _rollup_classification_rows(sc)

    # 5) Attach sector/subsector from the mart frame (per tenant + symbol).
    meta_cols = [c for c in ["sector", "subsector"]
                 if not base_df.empty and c in base_df.columns]
    if meta_cols and {"tenant_id", "symbol"}.issubset(base_df.columns):
        meta = (
            base_df[["tenant_id", "symbol"] + meta_cols]
            .drop_duplicates(["tenant_id", "symbol"])
        )
        grouped = grouped.merge(meta, on=["tenant_id", "symbol"], how="left")
    for c in ["sector", "subsector"]:
        if c in grouped.columns:
            grouped[c] = grouped[c].fillna("Unknown")
    from app.sector_labels import apply_sector_labels
    grouped = apply_sector_labels(grouped)

    return grouped


def _blank_positions_frame():
    """Zero-row positions_summary shape.

    A successful empty BigQuery result already has these columns. An
    unparameterized ``pd.DataFrame()`` (no columns) is what a hard query
    failure looks like when it does not raise. Reading ``df["account"]``
    on that frame is a 500. A Vanguard book with no holdings should show
    the empty-state copy instead.
    """
    return pd.DataFrame(columns=[
        "tenant_id", "account", "user_id", "symbol", "strategy", "status",
        "total_pnl", "trade_only_pnl", "realized_pnl", "unrealized_pnl",
        "total_premium_received", "total_premium_paid",
        "num_trade_groups", "num_individual_trades",
        "num_winners", "num_losers", "win_rate",
        "avg_pnl_per_trade", "avg_days_in_trade",
        "first_trade_date", "last_trade_date",
        "total_dividend_income", "dividend_count", "total_return",
        "sector", "subsector",
    ])


def _positions_frame_or_blank(df):
    """Keep a real result. Replace None or an empty frame missing columns.

    A successful empty BigQuery result has the full ``SELECT`` schema.
    A failed read that does not raise, and an empty frame that only
    kept ``account``, do not. Reading ``strategy`` or ``num_winners``
    on that frame is a 500. An empty or unconnected book should show
    the empty-state copy instead.
    """
    required = (
        "account", "strategy", "symbol", "status",
        "num_winners", "num_losers", "num_individual_trades",
        "total_premium_received",
    )
    if df is None or not hasattr(df, "columns"):
        return _blank_positions_frame()
    if getattr(df, "empty", True) and any(col not in df.columns for col in required):
        return _blank_positions_frame()
    if "account" not in df.columns:
        out = df.copy()
        out["account"] = pd.NA
        for col in (
            "strategy", "symbol", "num_winners", "num_losers",
            "total_premium_received", "num_individual_trades",
        ):
            if col not in out.columns:
                out[col] = pd.NA
        return out
    return df


@app.route("/positions")
@login_required
@limiter.limit("120 per minute; 2000 per hour")
@skeleton_page
def positions():
    bounce = _redirect_if_no_accounts()
    if bounce:
        return bounce
    # Scope first so a private-from-admin ?tenant= URL 404s before BigQuery.
    selected_account = request.args.get("account", "")
    tenant_ids = _tenants_for_scope(selected_account)
    user_accounts = _user_account_list()
    # No linked account (and the onboarding redirect was skipped). The
    # page is the connect-your-broker empty state. Do not construct a
    # BigQuery client or run ``AND 1 = 0`` — a credential or query
    # failure there is a styled 500 on a page that has nothing to load.
    no_linked_book = (
        not is_admin(getattr(current_user, "username", None))
        and not tenant_ids
        and not user_accounts
    )

    # ------------------------------------------------------------------
    # 1. Read filter params
    # ------------------------------------------------------------------
    tenant_filter = _tenant_sql_and(tenant_ids)
    selected_strategy = request.args.get("strategy", "")
    # Multi-select status; default is all (current + history) so users see their
    # full book unless they explicitly narrow it.
    selected_statuses = request.args.getlist("status")
    selected_symbol = request.args.get("symbol", "")
    # 'subsector' is the new param; 'industry' is the pre-rename alias and is
    # still accepted so any old bookmarks / external links keep working.
    selected_subsector = (
        request.args.get("subsector", "") or request.args.get("industry", "")
    )
    from app.sector_labels import canonical_sector_param
    selected_sector = canonical_sector_param(request.args.get("sector", ""))
    selected_start_date = request.args.get("start_date", "")
    selected_end_date = request.args.get("end_date", "")
    # User-defined leg tag filter (Postgres). Normalized to match stored tags.
    selected_tag = (request.args.get("tag", "") or "").strip().lower()
    page = _requested_page()
    sort_key = (request.args.get("sort") or "total_return").strip()
    sort_dir = (request.args.get("dir") or "desc").strip().lower()

    start_date = _parse_date(selected_start_date)
    end_date = _parse_date(selected_end_date)
    date_filtered = start_date is not None or end_date is not None

    # ------------------------------------------------------------------
    # 2. Query BigQuery
    # ------------------------------------------------------------------
    client = None
    if no_linked_book:
        df = _blank_positions_frame()
    else:
        try:
            client = get_bigquery_client()
            if date_filtered:
                # Fill open boundaries with wide defaults
                effective_start = start_date or date(2000, 1, 1)
                effective_end = end_date or date.today()
                job_config = bigquery.QueryJobConfig(
                    query_parameters=[
                        bigquery.ScalarQueryParameter("start_date", "DATE", effective_start),
                        bigquery.ScalarQueryParameter("end_date", "DATE", effective_end),
                    ]
                )
                df = cached_query_df(client, DATE_FILTERED_QUERY.format(tenant_filter=tenant_filter), job_config=job_config)
            else:
                df = cached_query_df(client, DEFAULT_QUERY.format(tenant_filter=tenant_filter))
        except Exception as exc:
            ctx = dict(ERROR_DEFAULTS)
            ctx["error"] = str(exc)
            # Even on error, pass the auth account list so the hero can render
            # the right "you have N accounts but couldn't load data" message
            # rather than the generic "no accounts linked" copy.
            ctx["user_accounts"] = user_accounts
            ctx["view_accounts"] = list(user_accounts) if user_accounts else []
            ctx["title"] = "Positions"
            return render_template("positions.html", **ctx)

    # ------------------------------------------------------------------
    # 3. Tenant-scope BEFORE any aggregation or coercion
    #
    # IMPORTANT tenancy rule (keep): the hero, KPIs, chart, and every table
    # below MUST read off DataFrames that have already been scoped to the
    # logged-in user's accounts. The SQL is already account-scoped via
    # _account_sql_and, but the BQ-tenant rule requires a Python re-filter
    # before any re-aggregation (which includes the numeric coercion below
    # — fillna/to_numeric are arguably re-aggregation work). Do not move
    # this back below the coercion. See
    # .cursor/rules/bigquery-tenant-isolation.mdc.
    # ------------------------------------------------------------------
    df = _positions_frame_or_blank(_filter_df_by_tenant_ids(df, tenant_ids))

    # ------------------------------------------------------------------
    # 4. Clean up types (now safe — frame is tenant-scoped)
    # ------------------------------------------------------------------
    numeric_cols = [
        "total_pnl", "realized_pnl", "unrealized_pnl",
        "total_premium_received", "total_premium_paid",
        "num_trade_groups", "num_individual_trades",
        "num_winners", "num_losers", "win_rate",
        "avg_pnl_per_trade", "avg_days_in_trade",
        "total_dividend_income", "dividend_count", "total_return",
    ]
    for col in numeric_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)

    for col in ["first_trade_date", "last_trade_date"]:
        if col in df.columns:
            df[col] = df[col].astype(str).replace("NaT", "")

    from app.sector_labels import apply_sector_labels, canonical_sector_param, sort_unclassified_last
    from app.outcome_units import apply_spread_collected
    df = apply_spread_collected(df)
    df = apply_sector_labels(df)
    if selected_subsector:
        selected_subsector = canonical_sector_param(selected_subsector) or selected_subsector

    accounts = sorted(df["account"].dropna().unique())
    strategies = sorted(df["strategy"].dropna().unique())
    symbols = sorted(df["symbol"].dropna().unique())
    subsectors = (
        sort_unclassified_last(sorted(df["subsector"].dropna().unique()))
        if "subsector" in df.columns else []
    )
    sectors = (
        sort_unclassified_last(sorted(df["sector"].dropna().unique()))
        if "sector" in df.columns else []
    )
    # User-defined leg tags (Postgres) for the filter dropdown.
    from app.models import (
        get_distinct_tags_for_user as _get_distinct_tags_for_user,
        get_all_leg_tags_for_user as _get_all_leg_tags_for_user,
    )
    tags = _get_distinct_tags_for_user(current_user.id)

    filtered = df.copy()
    # NOTE: no secondary ``account == selected_account`` narrowing here.
    # ``_tenants_for_scope(selected_account)`` already resolved the
    # selected display label (incl. disambiguated colliding labels like
    # "Schwab Account (\u2022\u20226342)") to specific tenant_ids, and the
    # SQL ``tenant_filter`` + ``_filter_df_by_tenant_ids`` already scoped
    # the frame to them. A label-equality filter here would wrongly empty
    # the frame for disambiguated labels (the mart's raw ``account`` is
    # still "Schwab Account").
    if selected_strategy:
        filtered = filtered[filtered["strategy"] == selected_strategy]
    if selected_statuses:
        filtered = filtered[filtered["status"].isin(selected_statuses)]
    if selected_symbol:
        filtered = filtered[filtered["symbol"] == selected_symbol]
    if selected_subsector and "subsector" in filtered.columns:
        filtered = filtered[filtered["subsector"] == selected_subsector]
    if selected_sector and "sector" in filtered.columns:
        filtered = filtered[filtered["sector"] == selected_sector]
    if selected_tag:
        # Tags anchor a single LEG, but positions_summary is per symbol/strategy
        # (it rolls up EVERY leg). Filtering the mart by "symbol has a tagged
        # leg" reported the whole symbol's P&L — all 8 ASTS legs / $5,624
        # realized — for a tag that only owns one +$905 open leg. Rebuild the
        # frame scoped to ONLY the tagged legs' trade groups so the hero + both
        # tables read the tagged-leg P&L. This REPLACES `filtered` wholesale, so
        # the other active filters (applied above) are re-applied below.
        _tag_rows = _get_all_leg_tags_for_user(current_user.id, tenant_ids)
        filtered = _tag_scoped_positions_df(
            client, tenant_ids, tenant_filter, _tag_rows, selected_tag, df,
            start_date=start_date, end_date=end_date,
        )
        if selected_strategy and "strategy" in filtered.columns:
            filtered = filtered[filtered["strategy"] == selected_strategy]
        if selected_statuses and "status" in filtered.columns:
            filtered = filtered[filtered["status"].isin(selected_statuses)]
        if selected_symbol and "symbol" in filtered.columns:
            filtered = filtered[filtered["symbol"] == selected_symbol]
        if selected_subsector and "subsector" in filtered.columns:
            filtered = filtered[filtered["subsector"] == selected_subsector]
        if selected_sector and "sector" in filtered.columns:
            filtered = filtered[filtered["sector"] == selected_sector]

    # Accounts in THIS view (post every filter) so the hero subtitle
    # matches the headline KPIs. Distinct from user_accounts (auth /
    # onboarding) and from `accounts` (dropdown options from the
    # tenant-scoped but pre-strategy frame).
    _tenant_labels = _tenant_label_map_for_user(getattr(current_user, "id", None))
    scoped_labels = []
    if tenant_ids:
        scoped_labels = [
            _tenant_labels.get(tid) for tid in tenant_ids if _tenant_labels.get(tid)
        ]
    view_accounts = _accounts_in_view(
        filtered,
        selected_account=selected_account,
        user_accounts=user_accounts,
        tenant_labels=_tenant_labels,
        scoped_labels=scoped_labels,
    )
    paper_only = False
    try:
        from app.paper_accounts import paper_scope_note
        paper_only = bool(paper_scope_note(getattr(current_user, "id", None), tenant_ids)["paper_only"])
    except Exception:
        paper_only = False

    # Status counts for hero chips. Must read from `filtered`, NOT `df`,
    # so the chips agree with the body. Reading from `df` was a long-
    # standing UI lie: the chip said "12 open" even when the user had
    # filtered to one symbol with 1 open position. Hero / body
    # disagreement on the same page is exactly the same bug class as
    # Position Detail's "Strategy Breakdown didn't update" — a
    # sub-aggregation reading from the wrong source.
    status_counts = {"Open": 0, "Closed": 0, "Mixed": 0}
    open_symbol_count = 0
    if "status" in filtered.columns and not filtered.empty:
        vc = filtered["status"].fillna("").value_counts()
        for k in list(status_counts.keys()):
            status_counts[k] = int(vc.get(k, 0))
        if "symbol" in filtered.columns:
            open_mask = filtered["status"].astype(str).eq("Open")
            open_symbol_count = int(
                filtered.loc[open_mask, "symbol"].astype(str).str.upper().nunique()
            )

    # ------------------------------------------------------------------
    # 5. KPIs
    # ------------------------------------------------------------------
    total_winners = int(filtered["num_winners"].sum())
    total_losers = int(filtered["num_losers"].sum())
    total_closed = total_winners + total_losers

    # Same identity Strategies uses (app.book_totals.hero_book): total =
    # realized + unrealized + dividends, including rows with no strategy
    # label. Whole-dollar figures are reconciled so they add up on screen.
    from app.book_totals import hero_book
    _book = hero_book(filtered)
    kpis = {
        "total_return": _book["total"],
        "realized_pnl": _book["realized"],
        "unrealized_pnl": _book["unrealized"],
        "dividend_income": _book["dividends"],
        "premium_collected": float(filtered["total_premium_received"].sum()),
        "win_rate": (total_winners / total_closed) if total_closed else None,
        "num_positions": len(filtered),
        "total_trades": int(filtered["num_individual_trades"].sum()),
        # Closed-trade-group counts. Distinct from total_trades, which sums
        # num_individual_trades (each open + close + roll fill counts). The
        # template's Quick Stats card used to derive winners as
        # total_trades * win_rate, which is wrong: win_rate is the
        # winner-share of *closed groups*, so multiplying by per-fill trade
        # count over-reports winners by 2-3x. Pass the raw counts through
        # and let the template render them directly.
        "num_winners": total_winners,
        "num_losers": total_losers,
        "num_closed_groups": total_closed,
    }

    # ------------------------------------------------------------------
    # 6. Chart data: realized vs unrealized by strategy
    # ------------------------------------------------------------------
    strategy_chart = _strategy_chart_rows(filtered)

    # ------------------------------------------------------------------
    # 7. Symbol-level summary (grouped by account + symbol)
    # ------------------------------------------------------------------
    if not filtered.empty:
        # Carry sector / subsector through the symbol-level rollup. Each
        # (account, symbol) maps to a single sector/subsector, so 'first' is
        # safe and fast.
        agg_kwargs = dict(
            total_pnl=("total_pnl", "sum"),
            realized_pnl=("realized_pnl", "sum"),
            unrealized_pnl=("unrealized_pnl", "sum"),
            total_premium_received=("total_premium_received", "sum"),
            total_dividend_income=("total_dividend_income", "sum"),
            total_return=("total_return", "sum"),
            num_individual_trades=("num_individual_trades", "sum"),
            num_winners=("num_winners", "sum"),
            num_losers=("num_losers", "sum"),
            num_strategies=("strategy", "nunique"),
            strategies=("strategy", _joined_strategy_names),
        )
        if "sector" in filtered.columns:
            agg_kwargs["sector"] = ("sector", "first")
        if "subsector" in filtered.columns:
            agg_kwargs["subsector"] = ("subsector", "first")
        # Grain on tenant_id (not the broker `account` string) so a symbol
        # held in several physical accounts that share one display label
        # (e.g. 5 "Schwab Account" tenants holding QTUM) shows one row per
        # account instead of collapsing into a single misleading nickname.
        # `account` rides along for display/fallback. Falls back to the
        # account string only if the frame predates the tenant_id grain.
        _sym_grain = (
            (["tenant_id"] if "tenant_id" in filtered.columns else [])
            + ["account", "symbol"]
        )
        symbol_agg = (
            filtered.groupby(_sym_grain)
            .agg(**agg_kwargs)
            .reset_index()
        )
        closed = symbol_agg["num_winners"] + symbol_agg["num_losers"]
        symbol_agg["win_rate"] = symbol_agg["num_winners"] / closed.replace(0, pd.NA)
        symbol_agg = symbol_agg.sort_values("total_return", ascending=False)
        symbol_rows = symbol_agg.to_dict(orient="records")
    else:
        symbol_rows = []

    # ------------------------------------------------------------------
    # 8. Strategy detail rows (aggregated by account × strategy, paginated)
    # ------------------------------------------------------------------
    if not filtered.empty:
        # Same tenant_id grain as the symbol rollup above so each physical
        # account's strategy line is distinct (see _sym_grain comment).
        strat_agg = strategy_rollup_frame(filtered)
        closed_ct = strat_agg["num_winners"] + strat_agg["num_losers"]
        strat_agg["win_rate"] = strat_agg["num_winners"] / closed_ct.replace(0, pd.NA)
        all_rows = strat_agg.to_dict(orient="records")
    else:
        all_rows = []

    per_page = 25
    total_rows = len(all_rows)
    total_pages = max(1, (total_rows + per_page - 1) // per_page)
    page = min(page, total_pages)

    # Resolve a per-row display label off the broker-stable tenant_id so the
    # Account column shows each account's own nickname (Emmory / Sara 401k /
    # ...) rather than the colliding broker `account` string. Falls back to
    # the raw account label when a row carries no tenant_id (admin browsing
    # or pre-grain frames).
    def _label_rows(_rows):
        for _r in _rows:
            _tid = _r.get("tenant_id")
            _raw_label = (
                (_tenant_labels.get(_tid) if _tid else None)
                or _norm_account_label(_r.get("account"))
            )
            from app.privacy import shown_account
            _r["account_display"] = shown_account(_raw_label, _tid)
        return _rows

    _label_rows(all_rows)
    _label_rows(symbol_rows)
    all_in_open_note = ""
    try:
        from app.all_in_cost import attach_positions_all_in
        all_in_open_note = attach_positions_all_in(
            symbol_rows, client, tenant_ids, tenant_filter,
        )
    except Exception:
        app.logger.exception("positions all-in cost failed")
        all_in_open_note = ""
    _blank_missing_win_rates(all_rows)
    _blank_missing_win_rates(symbol_rows)
    # Whole-dollar columns that add down to the hero and across each row.
    # The symbol table lists every row; the strategy table is the same
    # book paginated, so both sets are reconciled to the hero, not to
    # the page on screen.
    reconcile_position_rows(symbol_rows, all_rows, kpis)
    all_rows, sort_key, sort_dir = sort_strategy_detail_rows(all_rows, sort_key, sort_dir)
    sort_next = strategy_sort_next_dirs(sort_key, sort_dir)
    start_idx = (page - 1) * per_page
    rows = all_rows[start_idx : start_idx + per_page]

    beginner_trades = []
    try:
        from app.paper_practice import beginner_readouts
        beginner_trades = beginner_readouts(tenant_ids)
    except Exception as exc:
        app.logger.warning("beginner readout on positions failed: %s", exc)
        beginner_trades = []

    paper_fills = []
    try:
        from app.paper_practice import paper_fill_notices
        known_symbols = []
        if "symbol" in df.columns:
            known_symbols = [str(symbol) for symbol in df["symbol"].dropna().unique()]
        paper_fills = paper_fill_notices(
            current_user.id, known_symbols, scope_ids=tenant_ids,
        )
    except Exception as exc:
        app.logger.warning("paper fill notices failed: %s", exc)
        paper_fills = []

    return render_template(
        "positions.html",
        title="Positions",
        beginner_trades=beginner_trades,
        paper_fills=paper_fills,
        rows=rows,
        symbol_rows=symbol_rows,
        all_in_open_note=all_in_open_note,
        kpis=kpis,
        strategy_chart=strategy_chart,
        accounts=accounts,
        strategies=strategies,
        symbols=symbols,
        subsectors=subsectors,
        sectors=sectors,
        tags=tags,
        # `user_accounts` is the auth list (every linked account) — onboarding
        # and the Account dropdown. `view_accounts` is the accounts in the
        # current filtered view and drives the hero subtitle so it matches
        # the headline KPIs. `accounts` is the data-derived unique labels
        # from the tenant-scoped (pre-strategy) frame.
        user_accounts=user_accounts,
        view_accounts=view_accounts,
        paper_only=paper_only,
        status_counts=status_counts,
        open_symbol_count=open_symbol_count,
        selected_account=selected_account,
        selected_strategy=selected_strategy,
        selected_statuses=selected_statuses,
        selected_symbol=selected_symbol,
        selected_subsector=selected_subsector,
        selected_sector=selected_sector,
        selected_tag=selected_tag,
        selected_start_date=selected_start_date,
        selected_end_date=selected_end_date,
        date_filtered=date_filtered,
        page=page,
        sort_key=sort_key,
        sort_dir=sort_dir,
        sort_next=sort_next,
        total_pages=total_pages,
        total_rows=total_rows,
        per_page=per_page,
        today=date.today(),
        timedelta=timedelta,
    )

