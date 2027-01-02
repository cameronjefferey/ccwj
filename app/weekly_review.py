"""
Overview (close-based last-session recap) and Today (live last-trade).

The page used to fork into Friday Review / Monday Check / Mid-Week Check,
then collapsed to one "Daily Review" that mixed last-close numbers with
the word "today". Those are now two routes:

    /overview  (endpoint weekly_review) — last completed session only.
    /today     (endpoint today_view)    — in-session last-trade, delay banner.

The Overview hero labels the last completed session's move "Today".
Live fills, in-session movers, after-hours drift, and open-contract
marks stay on /today.

Tenancy: every BQ read passes through `_tenant_sql_and` (SQL-level) and
every DataFrame is filtered via `_filter_df_by_tenant_ids` BEFORE any
merge / re-aggregation. See `.cursor/rules/bigquery-tenant-isolation.mdc`.
"""
import logging
import math
import sys
from datetime import date, datetime, time, timedelta
from functools import wraps
from zoneinfo import ZoneInfo
from flask import abort, redirect, render_template, request, session, url_for
from flask_login import login_required, current_user
from app import app
from app.bigquery_client import get_bigquery_client
from app.extensions import limiter
from app.query_cache import bind_user_query_epoch, cached_query_df
from app.skeleton import skeleton_page
from app.privacy import shown_account as _privacy_account_label
from app.review_format import (
    allocate_rounded as _allocate_rounded,
    display_parts as _display_parts,
    session_date as _session_date_label,
    signed_whole as _signed_whole,
    stamp_snapshot as _stamp_snapshot,
    sum_ints as _sum_ints,
    whole_dollars as _whole_dollars,
)
from app.models import (
    get_user_profile,
    bump_review_visit,
)
from google.cloud import bigquery
from concurrent.futures import ThreadPoolExecutor
import pandas as pd
import re


def _with_overview_cache_epoch(view):
    """Bind this user's Overview cache generation for the view and its workers."""
    @wraps(view)
    def _wrapped(*args, **kwargs):
        uid = None
        try:
            if getattr(current_user, "is_authenticated", False):
                uid = current_user.id
        except Exception:
            uid = None
        with bind_user_query_epoch(uid):
            return view(*args, **kwargs)
    return _wrapped


def _paper_known_symbols(batch):
    """Symbols already on the Overview positions frame.

    Same grain Positions uses for the paper-fill notice: a filled order
    whose underlying is already in the book does not get the syncing line.
    """
    pos = (batch or {}).get("positions")
    if pos is None or getattr(pos, "empty", True):
        return []
    columns = getattr(pos, "columns", [])
    if "symbol" not in columns:
        return []
    return [str(symbol) for symbol in pos["symbol"].dropna().unique()]


def _bq_parallel(client, queries):
    """Run multiple BigQuery queries in parallel. Returns dict of {name: DataFrame}.

    Resilience contract: a failure in ONE query must not blank the entire
    page. Pre-fix, a SQL typo in the "attribution" query crashed the
    whole batch — the caller's outer `except` swallowed it, set
    ``batch = {}``, and EVERY downstream section (snapshots, positions,
    movers, breakdowns) rendered em-dashes. Per-key isolation means one
    bad query produces one empty DataFrame, logged loudly, while the
    other eight sections still render real data. Mirrors the contract
    on ``app.routes._bq_parallel``.
    """
    from app.query_cache import cached_query_df, propagate_context

    results = {}

    def _run(name, spec):
        try:
            if isinstance(spec, tuple):
                sql, cfg = spec
                return name, cached_query_df(client, sql, job_config=cfg, label=name), None
            return name, cached_query_df(client, spec, label=name), None
        except Exception as exc:
            return name, pd.DataFrame(), exc

    # Cap at 16 (was 8): Daily Review fans out to ~16 tiny queries, each
    # dominated by BigQuery's fixed per-job latency; one wave beats two.
    with ThreadPoolExecutor(max_workers=min(len(queries), 20)) as pool:
        # Copy the request context per task so the query-cache stats
        # ContextVar reaches the worker thread (per-query timing).
        futures = [
            pool.submit(propagate_context().run, _run, n, s)
            for n, s in queries.items()
        ]
        for f in futures:
            name, df, exc = f.result()
            results[name] = df
            if exc is not None:
                try:
                    app.logger.error(
                        "_bq_parallel: query %r failed: %s", name, exc,
                    )
                except Exception:
                    import logging
                    logging.getLogger(__name__).error(
                        "_bq_parallel: query %r failed: %s", name, exc,
                    )

    return results


def _user_account_list():
    from app.routes import _user_account_list as _routes_user_account_list
    return _routes_user_account_list()


# Tenant-scoped query helpers live in app.routes (v2 tenant_id cutover).
from app.routes import (
    _tenants_for_scope,
    _tenant_sql_and,  # noqa: E402,F401
    _filter_df_by_tenant_ids,  # noqa: E402,F401
    _tenant_label_map_for_user,  # noqa: E402,F401
)
from app.execution_quality import (  # noqa: E402
    EXECUTION_REVIEW_QUERY as _EXECUTION_REVIEW_QUERY,
    OPEN_OPTION_RECORD_QUERY as _OPEN_OPTION_RECORD_QUERY,
    open_option_record as _open_option_record,
    overview_graded_verdicts as _overview_graded_verdicts,
    verdicts_pending as _verdicts_pending,
)


def _classify_expiring_moneyness(*, instrument_type, option_type, stock_price, strike):
    """Return (itm: bool|None, distance: float|None) for an option vs the
    current stock price.

    Conventions:
        - Call ITM when stock >= strike (right to BUY at strike < market).
        - Put  ITM when stock <= strike (right to SELL at strike > market).
        - `distance` is signed so the magnitude reads as "$X away from the
          ITM/OTM boundary"; the template renders abs(distance).

    Robust against either input string for the option side because the
    pipeline carries two columns: the canonical full label
    (`instrument_type` = 'Call' / 'Put', from stg_current's case statement)
    and the OSI single-char (`option_type` = 'C' / 'P'). The original
    implementation only checked one against the wrong literal and
    silently inverted ITM/OTM for every call expiring soon — exactly
    the bug a user spotted on a PLTR 141 Call with stock @ $137.92
    showing as "ITM $3.08" instead of "OTM $3.08".
    """
    try:
        sp = float(stock_price or 0)
        k = float(strike or 0)
    except (TypeError, ValueError):
        return None, None
    if sp <= 0 or k <= 0:
        return None, None

    instr = str(instrument_type or "").strip()
    osi = str(option_type or "").strip().upper()
    is_call = (instr == "Call") or osi.startswith("C")
    is_put = (instr == "Put") or osi.startswith("P")
    if not (is_call or is_put):
        return None, None

    if is_call:
        return sp >= k, round(sp - k, 2)
    return sp <= k, round(k - sp, 2)


MARKET_PERF_QUERY = """
WITH prices AS (
    SELECT symbol, date, close_price
    FROM `ccwj-dbt.analytics.stg_daily_prices`
    WHERE symbol IN ('SPY', 'QQQ')
      AND date >= @ytd_start
      AND date <= @as_of
      AND close_price IS NOT NULL AND close_price > 0
),
week_prior AS (
    -- Last close BEFORE the window. MIN(close) inside the window is the
    -- same print as the latest close when the window is a single Monday
    -- session, which renders SPY +0.0% on a page whose 1-week column is
    -- the trailing seven days.
    SELECT symbol,
           ARRAY_AGG(close_price ORDER BY date DESC LIMIT 1)[SAFE_OFFSET(0)] AS prior_close
    FROM prices
    WHERE date < @week_start
    GROUP BY symbol
),
week_bounds AS (
    SELECT p.symbol,
           COALESCE(wp.prior_close, MIN(p.close_price)) AS week_open,
           MAX(p.date) AS week_last_date
    FROM prices p
    LEFT JOIN week_prior wp USING (symbol)
    WHERE p.date >= @week_start
    GROUP BY p.symbol, wp.prior_close
),
ytd_bounds AS (
    SELECT symbol,
           MIN(CASE WHEN date = (SELECT MIN(date) FROM prices p2 WHERE p2.symbol = p.symbol) THEN close_price END) AS ytd_open,
           MAX(date) AS ytd_last_date
    FROM prices p
    GROUP BY symbol
),
latest AS (
    SELECT p.symbol, p.close_price AS latest_close
    FROM prices p
    INNER JOIN (
        SELECT symbol, MAX(date) AS max_date FROM prices GROUP BY symbol
    ) m ON p.symbol = m.symbol AND p.date = m.max_date
)
SELECT
    w.symbol,
    ROUND(SAFE_DIVIDE(l.latest_close - w.week_open, w.week_open) * 100, 2) AS week_pct,
    ROUND(SAFE_DIVIDE(l.latest_close - y.ytd_open, y.ytd_open) * 100, 2) AS ytd_pct
FROM week_bounds w
JOIN ytd_bounds y USING (symbol)
JOIN latest l USING (symbol)
"""


def _get_market_performance(week_start, today, prefetched_df=None):
    """SPY/QQQ returns from pre-loaded daily prices in BigQuery.

    ``prefetched_df`` lets the daily-review view pass the result it already
    fetched in the parallel batch so we don't pay a second serial round
    trip. When absent (other callers / tests) we fetch it here — cached and
    shared across users, since it's public SPY/QQQ data that changes once a
    day and carries no tenant rows to leak.
    """
    out = {"spy_week_pct": None, "qqq_week_pct": None, "spy_ytd_pct": None, "qqq_ytd_pct": None}
    try:
        if prefetched_df is not None:
            df = prefetched_df
        else:
            client = get_bigquery_client()
            ytd_start = date(today.year, 1, 1)
            cfg = bigquery.QueryJobConfig(query_parameters=[
                bigquery.ScalarQueryParameter("week_start", "DATE", week_start),
                bigquery.ScalarQueryParameter("ytd_start", "DATE", ytd_start),
                bigquery.ScalarQueryParameter("as_of", "DATE", today),
            ])
            df = cached_query_df(client, MARKET_PERF_QUERY, job_config=cfg, label="market_perf")
        for _, row in df.iterrows():
            sym = str(row["symbol"]).upper()
            if sym == "SPY":
                out["spy_week_pct"] = float(row["week_pct"]) if row["week_pct"] is not None else None
                out["spy_ytd_pct"] = float(row["ytd_pct"]) if row["ytd_pct"] is not None else None
            elif sym == "QQQ":
                out["qqq_week_pct"] = float(row["week_pct"]) if row["week_pct"] is not None else None
                out["qqq_ytd_pct"] = float(row["ytd_pct"]) if row["ytd_pct"] is not None else None
    except Exception as e:
        app.logger.warning("Market performance query failed: %s", e)
        return None
    return out


# Index total return between a start date and the latest available close.
# Powers the "would you have beaten the index?" benchmark rows under the
# Performance-by-Account scorecard. SPY (S&P 500) / QQQ (Nasdaq 100) daily
# closes are pre-loaded into stg_daily_prices (no tenant data — public
# market prices, nothing to leak).
BENCHMARK_RETURN_QUERY = """
WITH prices AS (
    SELECT symbol, date, close_price
    FROM `ccwj-dbt.analytics.stg_daily_prices`
    WHERE symbol IN ('SPY', 'QQQ')
      AND date >= @start_date
      AND close_price IS NOT NULL AND close_price > 0
),
start_close AS (
    SELECT p.symbol, p.close_price AS start_price
    FROM prices p
    INNER JOIN (SELECT symbol, MIN(date) AS d FROM prices GROUP BY symbol) m
        ON p.symbol = m.symbol AND p.date = m.d
),
latest_close AS (
    SELECT p.symbol, p.close_price AS latest_price
    FROM prices p
    INNER JOIN (SELECT symbol, MAX(date) AS d FROM prices GROUP BY symbol) m
        ON p.symbol = m.symbol AND p.date = m.d
)
SELECT s.symbol,
       ROUND(SAFE_DIVIDE(l.latest_price - s.start_price, s.start_price) * 100, 2) AS return_pct
FROM start_close s
JOIN latest_close l USING (symbol)
"""

# (warehouse symbol, display label) for the benchmark comparison rows.
BENCHMARK_INDEXES = [("SPY", "S&P 500"), ("QQQ", "Nasdaq 100")]


def _get_benchmark_returns(start_date):
    """Total % return of each benchmark index from ``start_date`` to the
    latest available close. Returns ``{"SPY": pct, "QQQ": pct}`` (percent,
    not fraction); empty dict on failure (caller renders no benchmark)."""
    out = {}
    try:
        client = get_bigquery_client()
        cfg = bigquery.QueryJobConfig(query_parameters=[
            bigquery.ScalarQueryParameter("start_date", "DATE", start_date),
        ])
        # SPY/QQQ public market data — cacheable and shared across users
        # (keyed by start_date param); no tenant data to leak.
        df = cached_query_df(client, BENCHMARK_RETURN_QUERY, job_config=cfg, label="benchmark_returns")
        for _, row in df.iterrows():
            sym = str(row["symbol"]).upper()
            out[sym] = float(row["return_pct"]) if row["return_pct"] is not None else None
    except Exception as e:
        app.logger.warning("Benchmark return query failed: %s", e)
        return {}
    return out


def _build_benchmark_rows(basis, returns):
    """"If your capital had been in the index instead" rows for the
    scorecard. Uses the totals-line capital + holding window so the $,
    G/L %, and annualized columns line up directly under the user's
    Total row.

    ``basis`` = {"capital_at_risk": float, "days": int} (from
    ``_build_account_breakdown``). ``returns`` = output of
    ``_get_benchmark_returns``. Annualized mirrors the portfolio math
    (× 365 / max(days, 30)) so it's apples-to-apples with the user's
    Annualized column.
    """
    if not basis or not returns:
        return []
    cap = float(basis.get("capital_at_risk") or 0)
    days = int(basis.get("days") or 0)
    rows = []
    for sym, label in BENCHMARK_INDEXES:
        pct = returns.get(sym)
        if pct is None:
            continue
        dollar = round(cap * pct / 100.0, 2)
        ann = (
            round(pct * 365.0 / max(days, ANNUALIZED_MIN_DAYS), 1)
            if days > 0 else None
        )
        rows.append({
            "symbol": sym,
            "label": label,
            "total_pnl": dollar,
            "pct_return": round(pct, 1),
            "annualized_pct": ann,
        })
    return rows


# Index % change over the account-snapshot periods (1 day / 1 week /
# 1 month) so a benchmark row can sit under the snapshot table's Total.
# Each window's base is the most recent close on/before (latest_date −
# window) — mirrors how the account snapshot picks the prior trading-day /
# week / month base. Pure market data (no tenant scope).
BENCHMARK_SNAPSHOT_QUERY = """
WITH prices AS (
    SELECT symbol, date, close_price
    FROM `ccwj-dbt.analytics.stg_daily_prices`
    WHERE symbol IN ('SPY', 'QQQ')
      AND close_price IS NOT NULL AND close_price > 0
      AND date BETWEEN DATE_SUB(@as_of, INTERVAL 70 DAY) AND @as_of
),
latest AS (
    SELECT symbol, MAX(date) AS latest_date FROM prices GROUP BY symbol
),
px AS (
    SELECT p.symbol, p.date, p.close_price, l.latest_date
    FROM prices p JOIN latest l USING (symbol)
)
SELECT
    symbol,
    ANY_VALUE(IF(date = latest_date, close_price, NULL)) AS latest_close,
    ARRAY_AGG(IF(date < latest_date, close_price, NULL)
              IGNORE NULLS ORDER BY date DESC LIMIT 1)[SAFE_OFFSET(0)] AS day_close,
    ARRAY_AGG(IF(date <= DATE_SUB(latest_date, INTERVAL 7 DAY), close_price, NULL)
              IGNORE NULLS ORDER BY date DESC LIMIT 1)[SAFE_OFFSET(0)] AS week_close,
    ARRAY_AGG(IF(date <= DATE_SUB(latest_date, INTERVAL 30 DAY), close_price, NULL)
              IGNORE NULLS ORDER BY date DESC LIMIT 1)[SAFE_OFFSET(0)] AS month_close
FROM px
GROUP BY symbol
"""


def _market_context_query_specs(as_of):
    """Benchmark queries capped to the close displayed by Overview."""
    market_cfg = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter(
            "week_start", "DATE", _iso_week_start(as_of)),
        bigquery.ScalarQueryParameter(
            "ytd_start", "DATE", date(as_of.year, 1, 1)),
        bigquery.ScalarQueryParameter("as_of", "DATE", as_of),
    ])
    benchmark_cfg = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("as_of", "DATE", as_of),
    ])
    return {
        "benchmark_snapshot": (BENCHMARK_SNAPSHOT_QUERY, benchmark_cfg),
        "market_perf": (MARKET_PERF_QUERY, market_cfg),
    }

# Compact labels for the snapshot benchmark rows.
BENCHMARK_SHORT_LABELS = {"SPY": "S&P 500", "QQQ": "Nasdaq 100"}


def _build_benchmark_snapshot(bench_df):
    """Index % change over the snapshot periods (1d / 1w / 1m), one entry
    per benchmark index, ordered SPY then QQQ. Renders as a benchmark row
    beneath the account-snapshot Total so the trader can compare each
    period's account move to the market. Returns [] on missing data.
    """
    if bench_df is None or bench_df.empty:
        return []

    def _pct(latest, base):
        try:
            lt = float(latest)
            bs = float(base)
        except (TypeError, ValueError):
            return None
        if bs <= 0:
            return None
        return round((lt - bs) / bs * 100.0, 2)

    by_symbol = {}
    for _, r in bench_df.iterrows():
        sym = str(r.get("symbol") or "").upper()
        latest = r.get("latest_close")
        by_symbol[sym] = {
            "symbol": sym,
            "label": BENCHMARK_SHORT_LABELS.get(sym, sym),
            "day_pct": _pct(latest, r.get("day_close")),
            "week_pct": _pct(latest, r.get("week_close")),
            "month_pct": _pct(latest, r.get("month_close")),
        }
    return [by_symbol[s] for s, _ in BENCHMARK_INDEXES if s in by_symbol]





# Live account value per tenant (from the latest balances snapshot) for
# context, return % vs account, AND a fallback for the Daily Review
# "Account Value" hero when the daily-snapshot mart hasn't captured a
# brand-new account yet (mart_account_snapshots_enriched lags a build
# behind a just-connected account's first balance row). Per-tenant grain
# so Flask can both SUM for the aggregate equity_snapshot and map each
# account's live total onto its placeholder snapshot row.
def _paper_book_aside(user_id, tenant_ids):
    """Paper value kept off the real total, plus whether this scope is paper-only."""
    from app.paper_accounts import paper_scope_note
    from app.routes import _filter_df_by_tenant_ids, _tenant_sql_and

    note = paper_scope_note(user_id, tenant_ids)
    aside_ids = note.get("aside_ids") or []
    if not aside_ids:
        return bool(note.get("paper_only")), None
    aside = {
        "value": None,
        "n": len(aside_ids),
        "tenants": ",".join(aside_ids),
        "label": "Paper",
    }
    try:
        sql = ACCOUNT_VALUE_QUERY.format(
            tenant_filter=_tenant_sql_and(aside_ids),
        )
        frame = cached_query_df(get_bigquery_client(), sql, label="paper_aside")
        frame = _filter_df_by_tenant_ids(frame, aside_ids)
        if frame is not None and not getattr(frame, "empty", True):
            if "account_value" in frame.columns:
                aside["value"] = float(frame["account_value"].fillna(0).sum())
    except Exception as exc:
        app.logger.warning("paper aside value failed: %s", exc)
    return bool(note.get("paper_only")), aside


ACCOUNT_VALUE_QUERY = """
SELECT
  tenant_id,
  ANY_VALUE(account) AS account,
  COALESCE(SUM(CASE WHEN row_type = 'account_total' THEN market_value ELSE 0 END), 0) AS account_value,
  COALESCE(SUM(CASE WHEN row_type = 'cash' THEN market_value ELSE 0 END), 0) AS cash_balance
FROM `ccwj-dbt.analytics.stg_account_balances`
WHERE 1=1 {tenant_filter}
GROUP BY tenant_id
"""

# Close-dated cash for the hero's invested %. Live ``stg_account_balances``
# cash sits next to a settled account value during the session and after
# the bell. This aggregate is the same date as the snapshot hero.
# SQL-only scope: no tenant_id in the SELECT. Do NOT pass the frame
# through ``_filter_df_by_tenant_ids`` — a missing tenant column
# fail-closes the sum to empty for every non-admin.
CLOSE_SLEEVE_QUERY = """
SELECT
  COALESCE(SUM(cash_value), 0) AS cash_value,
  COALESCE(SUM(account_value), 0) AS account_value
FROM `ccwj-dbt.analytics.mart_account_equity_daily`
WHERE date = @as_of {tenant_filter}
"""

# Weekly account return from dbt mart (replaces inline WEEKLY_ACCOUNT_CHANGE_QUERY)



# Today's snapshot: per-account enriched rows; Flask aggregates by date for user's accounts.
# The hero uses the latest row on or before the settled close. The first-week
# banner only needs to tell "< 5 distinct dates" from an established book.
# Twelve rows per tenant cover both, plus a few days of rewind, without
# shipping every historical snapshot to the app.
TODAY_SNAPSHOT_ENRICHED_QUERY = """
SELECT account, tenant_id, date, account_value,
  base_1d_date, base_1d_value, delta_1d, delta_1d_pct,
  base_1w_date, base_1w_value, delta_1w, delta_1w_pct,
  base_1m_date, base_1m_value, delta_1m, delta_1m_pct
FROM `ccwj-dbt.analytics.mart_account_snapshots_enriched`
WHERE 1=1 {tenant_filter}
QUALIFY ROW_NUMBER() OVER (PARTITION BY tenant_id ORDER BY date DESC) <= 12
"""

# Trades this week from dbt mart (replaces TRADES_THIS_WEEK_QUERY + Python cost/value calc)
WEEKLY_TRADES_MART_QUERY = """
SELECT
  account,
  tenant_id,
  symbol,
  strategy,
  trade_symbol,
  open_date,
  close_date,
  status,
  trade_cost,
  current_market_value,
  current_unrealized_pnl,
  total_pnl,
  num_trades,
  week_start
FROM `ccwj-dbt.analytics.mart_weekly_trades`
WHERE week_start IN (
      @week_start,
      DATE_SUB(@week_start, INTERVAL 7 DAY))
  {tenant_filter}
ORDER BY close_date DESC NULLS LAST, open_date DESC
"""

# Weekly behavior baseline — compare this week to recent 8-week norm



# Open positions exposure for Monday Risk Check



# Upcoming earnings for currently-held holdings (next 14 days).
#
# Source: stg_earnings_calendar (per-symbol next_earnings_date from
# yfinance, populated by scripts/refresh_earnings_calendar.py). Joined to
# distinct underlyings currently held via int_enriched_current — TENANT
# SCOPE applied inside the holdings CTE via {tenant_filter}, mirroring
# the same predicate used by OPEN_POSITIONS_QUERY below. The resulting
# rows are symbol-grain (no account column); the symbol set is already
# narrowed to the user's holdings, so no Python-side _filter_df_by_accounts
# is needed (and would be a no-op anyway).
#
# Why open holdings (vs everything ever traded): "earnings this week" is
# only useful for positions the trader currently has exposure to. A
# closed-out position from six months ago reporting earnings is noise.
EARNINGS_UPCOMING_QUERY = """
WITH holdings AS (
    SELECT DISTINCT UPPER(TRIM(underlying_symbol)) AS symbol
    FROM `ccwj-dbt.analytics.int_enriched_current`
    WHERE quantity IS NOT NULL AND quantity != 0
      {tenant_filter}
)
-- No DATE_DIFF "days until" column here ON PURPOSE: CURRENT_DATE() is UTC,
-- which rolls to tomorrow at 5pm PT / 8pm ET — a SQL-computed day count is
-- off by one every US evening (and a cached frame can be a day stale on top).
-- The window is padded a day on each side for the same reason; Python
-- computes days_until against the user's profile-timezone "today" and drops
-- anything already past.
SELECT
    e.symbol,
    e.next_earnings_date,
    e.earnings_window_start,
    e.earnings_window_end,
    m.long_name,
    m.sector,
    m.subsector
FROM `ccwj-dbt.analytics.stg_earnings_calendar` e
JOIN holdings h USING (symbol)
LEFT JOIN `ccwj-dbt.analytics.stg_symbol_metadata` m USING (symbol)
WHERE e.next_earnings_date BETWEEN DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
                              AND DATE_ADD(CURRENT_DATE(), INTERVAL 15 DAY)
ORDER BY e.next_earnings_date, e.symbol
"""

# Position-level P&L attribution: one row per (tenant_id, account, user_id,
# symbol) with equity P&L, option P&L, dividend income, capital deployed,
# status, and sector context. The grain leads with ``tenant_id`` (and every
# join keys on it) because the ``account`` display label is NOT unique — a
# user can hold the same symbol in several physical accounts that all surface
# as "Schwab Account". Without the tenant_id join key, the per-tenant CTEs
# (int_dividends, int_strategy_classification, …) fan out the LEFT JOINs and
# multiply equity P&L / capital by the number of tenants (QTUM 5-tenant case:
# rendered 4× the true $68k). The Python layer groups by ``symbol`` to produce
# the combined breakdown, so emitting one clean row per tenant sums correctly.
# Mirrors the per-position spreadsheet the user
# tracks in Excel ("CC Trading Summary": G/L Stock | G/L Option | Dividend
# | Net | Annualized). Powers the position / strategy / sector breakdown
# tables on the Daily Review.
#
# Capital deployed (the denominator of the annualized return) is the sum
# of:
#   • equity buy cash      — abs(amount) on stg_history.action='equity_buy'
#   • option opening cash  — abs(amount) on buy-to-open / sell-to-open rows
#                            (closing cash settles P&L; it is not newly
#                            deployed capital)
#   • current equity cost  — broker snapshot cost_basis on Equity rows
#                            still held (covers transferred-in lots that
#                            don't have a buy row in stg_history)
# It's a PROXY for peak-capital-deployed, not a financial-accountant's
# average-cost-base. Good enough for "what was at risk" annualized math.
# Falls back to abs(net_pnl) when nothing else is available so the
# annualized column doesn't go ±infinity on a free-money dividend lot.
#
# Tenancy: every CTE that hits a user-data table carries {tenant_filter}.
# Sentinel passed as ``week_start`` when a caller wants the LIFETIME view
# (every closed group qualifies, so the scoped sums collapse back to lifetime).
# Used by the /accounts detail page; the Daily Review scorecard passes the real
# Monday so old closed groups drop out of the per-asset-class columns.
ATTRIBUTION_LIFETIME_SENTINEL = "1900-01-01"

POSITION_ATTRIBUTION_QUERY = """
WITH classification AS (
    SELECT tenant_id, account, user_id, symbol, trade_group_type, total_pnl,
           status, open_date, close_date
    FROM `ccwj-dbt.analytics.int_strategy_classification`
    WHERE 1=1 {tenant_filter}
),
per_sym_pnl AS (
    -- equity_pnl / option_pnl are scoped to trade groups that are CURRENTLY
    -- OPEN or were CLOSED on/after {week_start}. This keeps each asset-class
    -- column honest under the Daily Review "open + closed this week" lens: a
    -- symbol that's only in scope because it has an open EQUITY leg must NOT
    -- drag in option P&L from contracts that closed months ago (the "stale
    -- option line" bug — Cameron 401k showed -$3,757 of options that all
    -- closed in Jul/Aug 2025). Callers wanting the LIFETIME view (e.g. the
    -- /accounts detail page) pass a far-past sentinel date so every closed
    -- group qualifies and the sums collapse back to lifetime. The COUNTIF /
    -- first_open / last_activity fields below stay LIFETIME on purpose — they
    -- drive "is this symbol open / when did it last move" row selection.
    SELECT
        tenant_id, account, user_id, symbol,
        SUM(CASE WHEN trade_group_type='equity_session'
                  AND (status='Open' OR close_date >= DATE '{week_start}')
                 THEN total_pnl ELSE 0 END) AS equity_pnl,
        SUM(CASE WHEN trade_group_type='option_contract'
                  AND (status='Open' OR close_date >= DATE '{week_start}')
                 THEN total_pnl ELSE 0 END) AS option_pnl,
        COUNTIF(trade_group_type='equity_session'  AND status='Open') AS num_equity_open,
        COUNTIF(trade_group_type='option_contract' AND status='Open') AS num_option_open,
        COUNTIF(trade_group_type='option_contract' AND status='Closed') AS num_option_closed,
        COUNTIF(trade_group_type='equity_session'  AND status='Closed') AS num_equity_closed,
        MIN(open_date) AS first_open_date,
        MAX(COALESCE(close_date, CURRENT_DATE())) AS last_activity_date
    FROM classification
    GROUP BY 1, 2, 3, 4
),
per_sym_div AS (
    SELECT tenant_id, account, user_id, symbol,
           total_dividend_income AS dividend_income,
           dividend_count, last_dividend_date
    FROM `ccwj-dbt.analytics.int_dividends`
    WHERE 1=1 {tenant_filter}
),
per_sym_capital AS (
    -- stg_history exposes ``trade_symbol`` (raw broker fill symbol) and
    -- ``underlying_symbol`` (canonical per-position label that matches
    -- int_strategy_classification.symbol). We attribute capital to the
    -- underlying so option fills roll up with their equity siblings.
    -- Synthesized opening balances (int_opening_balances) count as equity
    -- capital too — pre-window shares are deployed capital, and without
    -- them the annualized-return column extrapolates from a fraction of
    -- the real capital base.
    SELECT
        tenant_id, account, user_id, UPPER(TRIM(underlying_symbol)) AS symbol,
        SUM(CASE WHEN action='equity_buy' THEN ABS(amount) ELSE 0 END) AS equity_capital,
        SUM(CASE WHEN action = 'option_buy_to_open'
                 THEN ABS(amount) ELSE 0 END) AS option_capital_paid,
        SUM(CASE WHEN action = 'option_sell_to_open'
                 THEN ABS(amount) ELSE 0 END) AS option_premium_collected
    FROM (
        SELECT tenant_id, account, user_id, underlying_symbol, action, amount
        FROM `ccwj-dbt.analytics.stg_history`
        WHERE underlying_symbol IS NOT NULL
          {tenant_filter}
        UNION ALL
        SELECT tenant_id, account, user_id, symbol AS underlying_symbol,
               'equity_buy' AS action, est_amount AS amount
        FROM `ccwj-dbt.analytics.int_opening_balances`
        WHERE price_source != 'unpriced'
          {tenant_filter}
    )
    GROUP BY 1, 2, 3, 4
),
per_sym_holdings AS (
    SELECT
        tenant_id, account, user_id, underlying_symbol AS symbol,
        SUM(CASE WHEN instrument_type='Equity' THEN COALESCE(cost_basis, 0) ELSE 0 END) AS current_equity_cost,
        SUM(CASE WHEN instrument_type='Equity' THEN COALESCE(market_value, 0) ELSE 0 END) AS current_equity_value,
        SUM(CASE WHEN instrument_type IN ('Call','Put')
                 THEN COALESCE(market_value, 0) ELSE 0 END) AS current_option_value,
        SUM(CASE WHEN instrument_type IN ('Call','Put')
                 THEN COALESCE(unrealized_pnl, 0) ELSE 0 END) AS current_option_unrealized,
        SUM(CASE WHEN instrument_type='Equity' THEN COALESCE(unrealized_pnl, 0) ELSE 0 END) AS current_equity_unrealized,
        SUM(CASE WHEN instrument_type='Equity' THEN ABS(COALESCE(quantity, 0)) ELSE 0 END) AS current_equity_shares,
        COUNTIF(instrument_type='Equity') AS num_equity_legs,
        COUNTIF(instrument_type IN ('Call','Put')) AS num_option_legs,
        MAX(current_price) AS current_price
    FROM `ccwj-dbt.analytics.int_enriched_current`
    WHERE quantity IS NOT NULL AND quantity != 0
      {tenant_filter}
    GROUP BY 1, 2, 3, 4
),
sym_meta AS (
    -- stg_symbol_metadata exposes symbol/sector/subsector/long_name/market_cap;
    -- dividend_yield is not (yet) materialized at this layer — see int_dividends
    -- for the historical per-symbol dividend stream consumed by per_sym_div.
    SELECT symbol, sector, subsector, long_name, market_cap
    FROM `ccwj-dbt.analytics.stg_symbol_metadata`
)
SELECT
    p.tenant_id,
    p.account,
    p.user_id,
    p.symbol,
    ROUND(COALESCE(p.equity_pnl, 0), 2) AS equity_pnl,
    ROUND(COALESCE(p.option_pnl, 0), 2) AS option_pnl,
    ROUND(COALESCE(d.dividend_income, 0), 2) AS dividend_income,
    ROUND(COALESCE(p.equity_pnl, 0) + COALESCE(p.option_pnl, 0)
          + COALESCE(d.dividend_income, 0), 2) AS net_pnl,
    ROUND(COALESCE(c.equity_capital, 0), 2)            AS equity_capital,
    ROUND(COALESCE(c.option_capital_paid, 0), 2)       AS option_capital_paid,
    ROUND(COALESCE(c.option_premium_collected, 0), 2)  AS option_premium_collected,
    ROUND(COALESCE(h.current_equity_cost, 0), 2)       AS current_equity_cost,
    ROUND(COALESCE(h.current_equity_value, 0), 2)      AS current_equity_value,
    ROUND(COALESCE(h.current_option_value, 0), 2)      AS current_option_value,
    ROUND(COALESCE(h.current_option_unrealized, 0), 2) AS current_option_unrealized,
    ROUND(COALESCE(h.current_equity_unrealized, 0), 2) AS current_equity_unrealized,
    COALESCE(h.current_equity_shares, 0)               AS current_equity_shares,
    COALESCE(h.num_equity_legs, 0)                     AS num_equity_legs,
    COALESCE(h.num_option_legs, 0)                     AS num_option_legs,
    COALESCE(p.num_equity_open + p.num_option_open, 0) AS num_open_groups,
    COALESCE(p.num_equity_closed + p.num_option_closed, 0) AS num_closed_groups,
    h.current_price,
    p.first_open_date,
    p.last_activity_date,
    DATE_DIFF(p.last_activity_date, p.first_open_date, DAY) AS days_held,
    CASE
        WHEN (COALESCE(p.num_equity_open, 0) + COALESCE(p.num_option_open, 0)
              + COALESCE(h.num_equity_legs, 0) + COALESCE(h.num_option_legs, 0)) > 0
        THEN 'Open'
        ELSE 'Closed'
    END AS status,
    COALESCE(m.sector, 'Unknown')    AS sector,
    COALESCE(m.subsector, 'Unknown') AS subsector,
    m.long_name                      AS company_name,
    d.last_dividend_date,
    COALESCE(d.dividend_count, 0)    AS dividend_count
FROM per_sym_pnl p
LEFT JOIN per_sym_div d
    ON (p.tenant_id IS NOT DISTINCT FROM d.tenant_id)
    AND p.account = d.account
    AND (p.user_id IS NOT DISTINCT FROM d.user_id)
    AND p.symbol = d.symbol
LEFT JOIN per_sym_capital c
    ON (p.tenant_id IS NOT DISTINCT FROM c.tenant_id)
    AND p.account = c.account
    AND (p.user_id IS NOT DISTINCT FROM c.user_id)
    AND p.symbol = c.symbol
LEFT JOIN per_sym_holdings h
    ON (p.tenant_id IS NOT DISTINCT FROM h.tenant_id)
    AND p.account = h.account
    AND (p.user_id IS NOT DISTINCT FROM h.user_id)
    AND p.symbol = h.symbol
LEFT JOIN sym_meta m
    ON UPPER(TRIM(p.symbol)) = m.symbol
"""

# Today's price moves for currently-held symbols. Joins the user's
# current equity holdings to two-day-window daily prices so we can
# render "biggest movers right now" with a $ impact per position.
TODAY_MOVES_QUERY = """
WITH holdings AS (
    SELECT
        underlying_symbol AS symbol,
        SUM(CASE WHEN instrument_type='Equity' THEN ABS(COALESCE(quantity, 0)) ELSE 0 END) AS shares,
        SUM(CASE WHEN instrument_type='Equity' THEN COALESCE(market_value, 0) ELSE 0 END) AS market_value
    FROM `ccwj-dbt.analytics.int_enriched_current`
    WHERE quantity IS NOT NULL AND quantity != 0
      {tenant_filter}
    GROUP BY 1
),
recent_prices AS (
    SELECT
        symbol,
        date,
        close_price,
        ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY date DESC) AS rn
    FROM `ccwj-dbt.analytics.stg_daily_prices`
    WHERE date >= DATE_SUB(CURRENT_DATE(), INTERVAL 10 DAY)
      AND date <= @as_of
      AND close_price IS NOT NULL AND close_price > 0
),
pair AS (
    SELECT
        cur.symbol,
        cur.date AS today_date,
        cur.close_price AS today_close,
        prev.date AS prev_date,
        prev.close_price AS prev_close
    FROM recent_prices cur
    JOIN recent_prices prev
      ON cur.symbol = prev.symbol AND cur.rn = 1 AND prev.rn = 2
)
SELECT
    h.symbol,
    h.shares,
    h.market_value AS current_value,
    p.today_close,
    p.prev_close,
    p.today_date,
    p.prev_date,
    ROUND(p.today_close - p.prev_close, 4) AS price_change,
    ROUND(SAFE_DIVIDE(p.today_close - p.prev_close, p.prev_close) * 100, 2) AS price_change_pct,
    ROUND(h.shares * (p.today_close - p.prev_close), 2) AS dollar_impact
FROM holdings h
JOIN pair p USING (symbol)
WHERE h.shares > 0
"""

# Today's OPTION P&L move per held symbol. Complements TODAY_MOVES_QUERY
# (which is equity-price-impact only — the long-documented gap in "today's
# $ impact"). Per the option-attribution rule the option contribution at
# any date is cumulative_options_pnl + open_options_unrealized_pnl and
# NOTHING else; the day move is that sum's delta between the two most
# recent mart dates per (tenant, account, user, symbol) partition. That
# captures both open-contract MTM drift and P&L realized today (a BTC or
# expiry shows up on its realization day, matching the chart shape).
# The latest mart date can be UTC "tomorrow" after 8pm ET, while equity
# movers remain anchored to the latest published U.S. close.  Cap each
# symbol at that official-close date so the two sleeves always describe
# the same trading day.
# Symbol-grain aggregate (like TODAY_MOVES_QUERY): tenant-scoped in SQL,
# no account column → not DataFrame-filtered (nothing leakable to merge).
def _option_moves_sql(as_of_name, *, on_exact_day=False):
    """Per-contract option day move, capped at ``as_of_name``.

    The dollar is the same attribution as the position chart
    (``int_option_contract_daily_pnl``): open marks while the contract
    is open, and on the close date the full ``realized_pnl``. That
    close date is the warehouse expiry cap (``stg_history`` dated step
    and ``int_option_contracts``), not the seed's posting date, so a
    cash settlement posted the next morning does not move this day.
    The realized figure already includes an expiry estimate, so an ITM
    index spread that expires the day it opens is the net (credit minus
    intrinsic), not the gross credit a zero mark would show.

    A full close has no open row on the close date. Python folds
    yesterday's mark into the closed number, so the row reads as one
    close instead of a mark disappearing plus a lifetime total.
    """
    exact = f"AND cur.date = {as_of_name}" if on_exact_day else ""
    return f"""
WITH legs AS (
    SELECT
        d.tenant_id,
        d.account,
        d.user_id,
        d.symbol,
        d.trade_symbol,
        d.date,
        SUM(IF(d.is_realized_close, COALESCE(d.pnl_today, 0), 0)) AS realized_today,
        SUM(IF(NOT d.is_realized_close, COALESCE(d.pnl_today, 0), 0)) AS open_mtm
    FROM `ccwj-dbt.analytics.int_option_contract_daily_pnl` d
    WHERE d.date >= DATE_SUB({as_of_name}, INTERVAL 10 DAY)
      AND d.date <= {as_of_name}
      {{tenant_filter}}
    GROUP BY 1, 2, 3, 4, 5, 6
),
ranked AS (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY tenant_id, account, user_id, symbol, trade_symbol
            ORDER BY date DESC
        ) AS rn
    FROM legs
),
delta AS (
    SELECT
        cur.tenant_id,
        cur.account,
        cur.user_id,
        cur.symbol,
        cur.trade_symbol,
        cur.date AS today_date,
        cur.realized_today,
        cur.open_mtm,
        COALESCE(prev.open_mtm, 0) AS prev_open_mtm
    FROM ranked cur
    LEFT JOIN ranked prev
        ON (cur.tenant_id IS NOT DISTINCT FROM prev.tenant_id)
        AND cur.account = prev.account
        AND (cur.user_id IS NOT DISTINCT FROM prev.user_id)
        AND cur.symbol = prev.symbol
        AND cur.trade_symbol = prev.trade_symbol
        AND prev.rn = 2
    WHERE cur.rn = 1
      {exact}
      AND (
        ABS(cur.realized_today) >= 0.01
        OR ABS(cur.open_mtm - COALESCE(prev.open_mtm, 0)) >= 0.01
      )
)
SELECT
    d.tenant_id,
    d.account,
    d.symbol,
    d.trade_symbol,
    d.today_date,
    c.option_strike,
    c.option_type,
    c.option_expiry,
    c.direction,
    GREATEST(
        COALESCE(c.contracts_sold_to_open, 0),
        COALESCE(c.contracts_bought_to_open, 0)
    ) AS quantity,
    ROUND(d.realized_today, 2) AS realized_today,
    ROUND(d.open_mtm, 2) AS open_mtm,
    ROUND(d.prev_open_mtm, 2) AS prev_open_mtm
FROM delta d
LEFT JOIN (
    SELECT
        tenant_id,
        account,
        user_id,
        trade_symbol,
        ANY_VALUE(option_strike) AS option_strike,
        ANY_VALUE(option_type) AS option_type,
        ANY_VALUE(option_expiry) AS option_expiry,
        ANY_VALUE(direction) AS direction,
        ANY_VALUE(contracts_sold_to_open) AS contracts_sold_to_open,
        ANY_VALUE(contracts_bought_to_open) AS contracts_bought_to_open
    FROM `ccwj-dbt.analytics.int_option_contracts`
    GROUP BY 1, 2, 3, 4
) c
    ON (d.tenant_id IS NOT DISTINCT FROM c.tenant_id)
    AND d.account = c.account
    AND (d.user_id IS NOT DISTINCT FROM c.user_id)
    AND d.trade_symbol = c.trade_symbol
"""


# Latest contract rows at or before @as_of. Python keeps only the equity
# session's date so a stale option row is not added to a newer close.
TODAY_OPTIONS_MOVES_QUERY = _option_moves_sql("@as_of")

# Dividends actually PAID on the movers' session (cash landing, not the
# projected ex-div watch list). int_dividend_events is per-event. The
# window matches equity/option movers (10 days ending at @as_of) so a
# rewound Overview close still has that day's dividends. Bare
# CURRENT_DATE() is UTC and drops the session after 8pm ET.
TODAY_DIVIDENDS_QUERY = """
SELECT
    symbol,
    trade_date,
    ROUND(SUM(amount), 2) AS amount
FROM `ccwj-dbt.analytics.int_dividend_events`
WHERE trade_date >= DATE_SUB(@as_of, INTERVAL 10 DAY)
  AND trade_date <= @as_of
  {tenant_filter}
GROUP BY symbol, trade_date
-- alias resolves to the aggregate in BigQuery HAVING; SUM(amount) here
-- would be an aggregation-of-aggregations error
HAVING ABS(amount) >= 0.01
"""

# After-hours movers (CLOSE-BASED REPORTING, June 2026).
#
# Core reporting now anchors equities on the official close (see AGENTS.md
# "Pricing Precedence" + int_enriched_current). The broker's after-hours
# mark — captured whenever the connection last synced — is no longer allowed
# to drive any "current value" number, but it is still useful signal, so we
# surface it HERE explicitly, clearly labeled "as of last broker sync".
#
# after-hours move per share = broker mark (stg_current.market_value/quantity,
# the raw broker snapshot) - today's official yfinance close. The join to
# today's close gates this to AFTER the bell (yfinance only publishes the
# close once the regular session ends) — intraday there is no close row, so
# the section is naturally empty until the close lands. Read from stg_current
# directly (NOT int_enriched_current, which is now close-priced and would
# show ~zero after-hours move by construction).
AFTER_HOURS_MOVERS_QUERY = """
WITH holdings AS (
    SELECT
        underlying_symbol AS symbol,
        SUM(ABS(COALESCE(quantity, 0)))   AS shares,
        SUM(COALESCE(market_value, 0))    AS broker_mv,
        MAX(snapshot_date)                AS snapshot_date
    FROM `ccwj-dbt.analytics.stg_current`
    WHERE instrument_type = 'Equity'
      AND quantity IS NOT NULL AND quantity != 0
      AND market_value IS NOT NULL AND market_value != 0
      {tenant_filter}
    GROUP BY 1
),
today_close AS (
    -- stg_daily_prices is keyed (account, symbol, date); the close is
    -- market-wide so collapse to one row per symbol to avoid fanning the
    -- holdings join when a symbol is held in multiple accounts.
    --
    -- Trading day is ET, NOT UTC: BigQuery CURRENT_DATE() defaults to UTC,
    -- which rolls over to "tomorrow" at 8pm ET (midnight UTC). A bare
    -- CURRENT_DATE() therefore looks for tomorrow's (nonexistent) close all
    -- evening ET and returns nothing — exactly when the after-hours section
    -- is most relevant. Anchor on the America/New_York calendar date.
    SELECT symbol, MAX(close_price) AS close_price
    FROM `ccwj-dbt.analytics.stg_daily_prices`
    WHERE date = CURRENT_DATE('America/New_York')
      AND close_price IS NOT NULL AND close_price > 0
    GROUP BY symbol
)
SELECT
    h.symbol,
    h.shares,
    h.snapshot_date,
    ROUND(SAFE_DIVIDE(h.broker_mv, h.shares), 4)            AS broker_mark,
    tc.close_price                                          AS today_close,
    ROUND(SAFE_DIVIDE(h.broker_mv, h.shares) - tc.close_price, 4) AS price_change,
    ROUND(SAFE_DIVIDE(
        SAFE_DIVIDE(h.broker_mv, h.shares) - tc.close_price,
        tc.close_price) * 100, 2)                           AS price_change_pct,
    ROUND(h.shares * (SAFE_DIVIDE(h.broker_mv, h.shares) - tc.close_price), 2) AS dollar_impact
FROM holdings h
JOIN today_close tc USING (symbol)
WHERE h.shares > 0
"""

# Projected next ex-dividend dates for holdings, inferred from yfinance
# historical cadence (stg_daily_prices.dividend > 0). Reads the last 6
# distinct ex-div dates per symbol, computes median spacing in days, and
# projects last_ex_div + median_spacing. This is a HEURISTIC — corporate
# actions can move ex-div dates — but quarterly issuers stay tight to
# pattern and the column is labeled "projected" in the UI.
#
# We need real future ex-div dates (yfinance Calendar) for full
# accuracy; that's a refresher-script TODO. In the meantime this gets
# JEPI / JEPQ / SCHD / VYM / DELL etc. surfaced for the day-before-ex
# dividend reminder.
UPCOMING_DIVIDENDS_QUERY = """
WITH scoped_holdings AS (
    SELECT
        UPPER(TRIM(underlying_symbol)) AS symbol,
        quantity,
        ROW_NUMBER() OVER (
            -- tenant_id is the physical-account grain. The legacy fallback
            -- keeps admin/old NULL-tenant rows separated by account + user.
            PARTITION BY
                COALESCE(
                    tenant_id,
                    FORMAT(
                        '__legacy__:%s:%s',
                        COALESCE(account, ''),
                        COALESCE(CAST(user_id AS STRING), '')
                    )
                ),
                UPPER(TRIM(underlying_symbol)),
                instrument_type,
                UPPER(TRIM(COALESCE(trade_symbol, underlying_symbol, '')))
            ORDER BY snapshot_date DESC, ABS(quantity) DESC
        ) AS position_rn
    FROM `ccwj-dbt.analytics.int_enriched_current`
    WHERE quantity IS NOT NULL AND quantity != 0
      AND instrument_type = 'Equity'
      {tenant_filter}
),
holdings AS (
    -- shares_held sums LONG quantity ACROSS this user's own tenants/accounts
    -- for the symbol (rows are already scoped to the caller's tenants by
    -- {tenant_filter} before the SUM — same "SQL-only aggregate" pattern as
    -- Strategies' pure SUM(...) queries; no per-row tenant_id survives the
    -- GROUP BY to carry through a DataFrame filter, and none is needed).
    -- Deduplicate the canonical position grain before summing: source/staging
    -- regressions have emitted twin current rows, which otherwise multiply
    -- this estimate while the rest of the UI collapses them.
    SELECT symbol,
           -- Keep short symbols in the ex-div watch list (they owe the
           -- distribution), but only long lots can contribute income.
           SUM(CASE WHEN quantity > 0 THEN quantity ELSE 0 END) AS shares_held
    FROM scoped_holdings
    WHERE position_rn = 1
    GROUP BY 1
),
ex_divs AS (
    SELECT
        UPPER(TRIM(symbol)) AS symbol,
        date AS ex_div_date,
        dividend AS amount_per_share,
        ROW_NUMBER() OVER (PARTITION BY UPPER(TRIM(symbol)) ORDER BY date DESC) AS rn
    FROM `ccwj-dbt.analytics.stg_daily_prices`
    WHERE dividend IS NOT NULL AND dividend > 0
),
recent AS (
    SELECT
        symbol,
        ex_div_date,
        amount_per_share,
        LAG(ex_div_date) OVER (PARTITION BY symbol ORDER BY ex_div_date) AS prev_ex_div_date
    FROM ex_divs
    WHERE rn <= 6
),
spacings AS (
    SELECT symbol, DATE_DIFF(ex_div_date, prev_ex_div_date, DAY) AS spacing_days
    FROM recent
    WHERE prev_ex_div_date IS NOT NULL
),
cadence AS (
    SELECT
        symbol,
        APPROX_QUANTILES(spacing_days, 2)[OFFSET(1)] AS median_spacing_days
    FROM spacings
    GROUP BY symbol
),
last_event AS (
    SELECT symbol, ex_div_date AS last_ex_div_date,
           amount_per_share AS last_amount_per_share
    FROM ex_divs
    WHERE rn = 1
),
projected AS (
    SELECT
        le.symbol,
        le.last_ex_div_date,
        le.last_amount_per_share,
        c.median_spacing_days,
        -- Roll the cadence forward until the next date is on/after
        -- today. A single last+median step drops monthly payers (JEPI)
        -- when yfinance missed the latest ex-div: last+30d is already
        -- in the past while the sibling (JEPQ) still projects into the
        -- window. CEIL(days_since / spacing) periods lands the next
        -- expected date; last >= today (ex-div today) is used as-is.
        CASE
          WHEN le.last_ex_div_date >= CURRENT_DATE() THEN le.last_ex_div_date
          ELSE DATE_ADD(
            le.last_ex_div_date,
            INTERVAL CAST(
              GREATEST(
                CEIL(
                  DATE_DIFF(CURRENT_DATE(), le.last_ex_div_date, DAY)
                  / CAST(COALESCE(NULLIF(c.median_spacing_days, 0), 91) AS FLOAT64)
                ),
                1
              ) AS INT64
            ) * COALESCE(NULLIF(c.median_spacing_days, 0), 91)
            DAY)
        END AS projected_next_ex_div_date
    FROM last_event le
    LEFT JOIN cadence c USING (symbol)
)
-- No DATE_DIFF "days until" column ON PURPOSE (UTC CURRENT_DATE() rolls to
-- tomorrow at 5pm PT; cached frames add another day of staleness). Window
-- padded a day each side; Python computes days_until vs the user's local
-- today and drops past dates. See EARNINGS_UPCOMING_QUERY comment.
SELECT
    h.symbol,
    h.shares_held,
    p.last_ex_div_date,
    p.last_amount_per_share,
    p.median_spacing_days,
    p.projected_next_ex_div_date,
    m.sector,
    m.subsector,
    m.long_name
FROM holdings h
JOIN projected p USING (symbol)
LEFT JOIN `ccwj-dbt.analytics.stg_symbol_metadata` m USING (symbol)
WHERE p.projected_next_ex_div_date BETWEEN DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
                                      AND DATE_ADD(CURRENT_DATE(), INTERVAL 31 DAY)
ORDER BY p.projected_next_ex_div_date
"""

# Real future ex-div dates from yfinance Ticker.calendar (same payload
# the earnings loader already fetched). Symbol-grain public market data
# after a tenant-scoped holdings CTE — do NOT run the frame through
# _filter_df_by_tenant_ids (no tenant_id column; fail-closed would empty
# it). Independent batch key so a missing stg_ex_div_calendar (app
# deploy before the warehouse build) cannot blank the heuristic query.
EX_DIV_CALENDAR_QUERY = """
WITH scoped_holdings AS (
    SELECT
        UPPER(TRIM(underlying_symbol)) AS symbol,
        quantity,
        ROW_NUMBER() OVER (
            PARTITION BY
                COALESCE(
                    tenant_id,
                    FORMAT(
                        '__legacy__:%s:%s',
                        COALESCE(account, ''),
                        COALESCE(CAST(user_id AS STRING), '')
                    )
                ),
                UPPER(TRIM(underlying_symbol)),
                instrument_type,
                UPPER(TRIM(COALESCE(trade_symbol, underlying_symbol, '')))
            ORDER BY snapshot_date DESC, ABS(quantity) DESC
        ) AS position_rn
    FROM `ccwj-dbt.analytics.int_enriched_current`
    WHERE quantity IS NOT NULL AND quantity != 0
      AND instrument_type = 'Equity'
      {tenant_filter}
),
holdings AS (
    -- shares_held: see the identical comment in UPCOMING_DIVIDENDS_QUERY.
    SELECT symbol,
           SUM(CASE WHEN quantity > 0 THEN quantity ELSE 0 END) AS shares_held
    FROM scoped_holdings
    WHERE position_rn = 1
    GROUP BY 1
)
SELECT
    h.symbol,
    h.shares_held,
    c.next_ex_div_date,
    c.next_dividend_pay_date
FROM holdings h
JOIN `ccwj-dbt.analytics.stg_ex_div_calendar` c USING (symbol)
WHERE c.next_ex_div_date BETWEEN DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
                             AND DATE_ADD(CURRENT_DATE(), INTERVAL 31 DAY)
"""

OPEN_POSITIONS_QUERY = """
WITH held_symbols AS (
    SELECT DISTINCT UPPER(TRIM(underlying_symbol)) AS symbol
    FROM `ccwj-dbt.analytics.int_enriched_current`
    WHERE quantity IS NOT NULL AND quantity != 0
      AND underlying_symbol IS NOT NULL
      {tenant_filter}
),
latest_prices AS (
    -- Latest close for symbols this scope actually holds. Scanning every
    -- symbol's full price history was the cold Overview wait: the strip
    -- only needs a recent print, and a listed name prints inside 60 days.
    SELECT symbol, close_price
    FROM (
        SELECT p.symbol, p.close_price,
               ROW_NUMBER() OVER (PARTITION BY p.symbol ORDER BY p.date DESC) AS rn
        FROM `ccwj-dbt.analytics.stg_daily_prices` p
        JOIN held_symbols h ON UPPER(TRIM(p.symbol)) = h.symbol
        WHERE p.close_price IS NOT NULL AND p.close_price > 0
          AND p.date >= DATE_SUB(CURRENT_DATE(), INTERVAL 60 DAY)
    )
    WHERE rn = 1
)
SELECT
    e.account,
    e.tenant_id,
    e.underlying_symbol AS symbol,
    e.instrument_type,
    e.trade_symbol,
    e.description,
    e.quantity,
    e.current_price,
    e.market_value,
    e.cost_basis,
    e.unrealized_pnl,
    e.unrealized_pnl_pct,
    e.option_expiry,
    e.option_strike,
    e.option_type,
    lp.close_price AS latest_stock_price
FROM `ccwj-dbt.analytics.int_enriched_current` e
LEFT JOIN latest_prices lp ON e.underlying_symbol = lp.symbol
WHERE e.quantity IS NOT NULL AND e.quantity != 0
  {tenant_filter}
ORDER BY e.underlying_symbol, e.instrument_type
"""


# Lightweight lifetime income-vs-directional signal for the FIRST-WEEK
# "this is you" strip on Overview (building_history). Premium collected
# (sell-to-open fills) vs option capital paid (buy-to-open fills) is the
# same income/directional split trader_story.classify_style uses, but as
# a single cheap tenant-scoped aggregate — no
# per-symbol story loop, so it's safe to run on every Overview load
# (only rendered while building_history is true, i.e. a user's first
# ~4 snapshot days).
OVERVIEW_STYLE_QUERY = """
SELECT
    tenant_id,
    SUM(CASE WHEN action = 'option_sell_to_open' THEN ABS(amount) ELSE 0 END) AS premium_collected,
    SUM(CASE WHEN action = 'option_buy_to_open' THEN ABS(amount) ELSE 0 END) AS option_capital_paid
FROM `ccwj-dbt.analytics.stg_history`
WHERE underlying_symbol IS NOT NULL
  {tenant_filter}
GROUP BY tenant_id
"""





# Daily Account Δ calendar: day-over-day change in BROKERAGE ACCOUNT VALUE.
#
# What this measures: "how much did my account total swing today" — the raw
# end-of-day broker-reported account value, differenced against the prior
# trading day. Not trade-event P&L. Not realized closures. The trader's
# net worth motion as the market sees it.
#
# Source: `mart_account_snapshots_enriched.delta_1d`.
#   account_value comes from snapshot_account_balances_daily account_total
#   rows (Schwab's reported "Account Total" at end-of-day) deduped to the
#   latest snapshot per (account, user_id, date).
#   delta_1d = account_value(d) - account_value(prior_trading_day)
#   The enriched mart restricts its series to weekdays (Mon-Fri), so the
#   "prior" date skips weekends — the first day a new account reports has
#   NULL delta, and Monday's delta is against the previous Friday's close
#   (never against Sat/Sun, which would always read $0).
#
# Multi-account scope: one row per account. The cell is the sum of each
# account's whole-dollar delta, the same total the day review prints.
# Rounding the SQL SUM first can disagree with that total by a dollar
# per account (two +$0.60 moves are +$1 rounded together and +$2 as
# two rounded cells).
#
# Caveats — surface but don't filter out (matches product intent):
#   1) DEPOSITS / WITHDRAWALS land in account_value, so a paycheck transfer
#      shows as a positive delta — that's literally "my account got bigger
#      today" from the trader's perspective. Surface, don't subtract.
#   2) JOURNAL TRANSFERS between two of the trader's own accounts net to
#      zero at the user level but each leg shows on its own account row.
#      Multi-account view nets correctly; single-account filter sees one leg.
#   3) Pre-snapshot history is blank. Account-balance snapshots only
#      accumulate going forward from when broker sync started capturing
#      end-of-day. New users or pre-sync history → empty cells.
#
# Pre-fix history:
#   - First implementation: `int_strategy_classification` realized closures
#     summed on close_date + `int_dividend_events`. Showed cells only on
#     closure / dividend days → calendar was mostly blank for an options
#     trader who opened Mon and closed Fri.
#   - Second iteration: `mart_daily_pnl` book-P&L delta (cumulative_options
#     + open_options_unrealized). Captured option MTM motion on still-open
#     contracts but missed equity daily moves entirely (no running
#     equity-held qty in the mart).
#   - Current: account-value delta — strictly more general than either. The
#     broker already integrates equity MTM, option MTM, dividends,
#     deposits, journal transfers into one number every day. We just
#     report the day-over-day change of that number.
DAILY_CALENDAR_QUERY = """
SELECT
    date,
    tenant_id,
    account,
    user_id,
    ROUND(delta_1d, 2) AS daily_change
FROM `ccwj-dbt.analytics.mart_account_snapshots_enriched`
WHERE date >= @start_date
  AND date <= @end_date
  {tenant_filter}
ORDER BY date
"""

# Trades opened this week for Mid-Week Check
# "Opens" = trade-backed position groups. Snapshot-only rows (stg_current with
# no stg_history yet) have num_trades = 0 and open_date = snapshot day — they
# must not count as new activity or Pace Check will list every open position.



# This week's P&L and counts by strategy (for "What works for you" section)










# ──────────────────────────────────────────────────────────────────
# "Since you last looked" — daily pull hook
# ──────────────────────────────────────────────────────────────────
#
# The card lives on Today. We diff the current world against a snapshot of
# the world at the user's previous Today visit (or yesterday if this is
# their first real visit). Output is ALWAYS in the user's accounts only —
# every query below is tenant-scoped at the SQL level (per BigQuery
# tenant-isolation rules) and any DataFrame is filtered before merge.

# Prior closes (one row per symbol) at the most recent close strictly BEFORE
# the cutoff date. Used to compute "since you last looked" stock moves.
PRIOR_CLOSE_QUERY = """
WITH ranked AS (
    SELECT symbol, date, close_price,
           ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY date DESC) AS rn
    FROM `ccwj-dbt.analytics.stg_daily_prices`
    WHERE symbol IN UNNEST(@symbols)
      AND date <= @cutoff_date
      AND close_price IS NOT NULL AND close_price > 0
)
SELECT symbol, date AS prior_date, close_price AS prior_close
FROM ranked
WHERE rn = 1
"""

# Trades that closed since the prior visit (date-grain — within the user's
# account scope). Small list intended for the "since" strip.
TRADES_CLOSED_SINCE_QUERY = """
SELECT account, symbol, strategy, trade_symbol, close_date, total_pnl
FROM `ccwj-dbt.analytics.int_strategy_classification`
WHERE status = 'Closed'
  AND close_date >= @since_date
  AND close_date <= @today_date
  AND num_trades > 0
  {tenant_filter}
ORDER BY close_date DESC, ABS(total_pnl) DESC
LIMIT 5
"""

# Trades that opened since the prior visit.
TRADES_OPENED_SINCE_QUERY = """
SELECT account, symbol, strategy, open_date
FROM `ccwj-dbt.analytics.int_strategy_classification`
WHERE open_date >= @since_date
  AND open_date <= @today_date
  AND num_trades > 0
  {tenant_filter}
ORDER BY open_date DESC
LIMIT 10
"""


def _humanize_gap(gap):
    """Render a timedelta as 'N hours/days/weeks ago' for a friendly label."""
    if gap is None:
        return "your last visit"
    total_seconds = int(gap.total_seconds())
    if total_seconds < 60:
        return "moments ago"
    minutes = total_seconds // 60
    if minutes < 60:
        return f"{minutes} minute{'s' if minutes != 1 else ''} ago"
    hours = minutes // 60
    if hours < 24:
        return f"{hours} hour{'s' if hours != 1 else ''} ago"
    days = hours // 24
    if days < 7:
        return f"{days} day{'s' if days != 1 else ''} ago"
    weeks = days // 7
    if weeks < 5:
        return f"{weeks} week{'s' if weeks != 1 else ''} ago"
    return "a while ago"


def _since_last_looked(client, tenant_filter, prev_visit_dt, today, today_strip,
                       expiring_options, user_tz, force_show=False):
    """
    Build the "Since you last looked" catch-up card for ``/today``.

    Strategy:
      • Anchor date = the calendar date of prev_visit_dt in the user's TZ
        (or today - 1 day if there's no prior visit yet — first real visit
        still gets a useful "since yesterday" view).
      • Stock moves: per open-position symbol, compare today's latest close
        vs the close on/before anchor_date (PRIOR_CLOSE_QUERY).
      • Trades closed / opened since anchor (account-scoped).
      • Newly-near expirations: options now ≤ 7 days out that were > 7 days
        out at anchor_date (cheap heuristic: expiry - anchor_date > 7).

    Returns a dict consumable by the template, or None if there's nothing
    interesting to show.

    Visibility gate (the user's intra-day reload was showing yesterday's
    diff over and over): the section only renders when at least one of
      • first visit ever (prev_visit_dt is None), or
      • full 24 hours have passed since prev_visit_dt, or
      • the user's local calendar date has rolled over (daily sync /
        new daily snapshots), or
      • the user just hit the page from an explicit sync/upload flow
        (`?from_sync=1` / `?from_upload=1`, surfaced as force_show)
    is true. Otherwise we return None up front and skip the BQ queries
    entirely.
    """
    try:
        if prev_visit_dt is not None:
            tz = ZoneInfo(user_tz) if user_tz else ZoneInfo("America/New_York")
            prev_local = prev_visit_dt.astimezone(tz)
            now_local = datetime.now(tz)
            anchor_date = prev_local.date()
            gap = now_local - prev_local
            time_ago = _humanize_gap(gap)
            is_first_visit = False

            # Gate: skip the section entirely when nothing meaningful has
            # changed since the user's last visit. Same calendar day in the
            # user's TZ + less than a full day elapsed + no explicit sync
            # signal = same content they already saw, so don't re-surface it.
            if not force_show:
                full_day_passed = gap >= timedelta(hours=24)
                crossed_calendar_day = now_local.date() > anchor_date
                if not (full_day_passed or crossed_calendar_day):
                    return None
        else:
            anchor_date = today - timedelta(days=1)
            time_ago = "yesterday"
            is_first_visit = True

        # Don't diff against today itself — nothing changes.
        if anchor_date >= today:
            anchor_date = today - timedelta(days=1)

        symbols = sorted({
            (s.get("symbol") or "").upper()
            for s in (today_strip or [])
            if s.get("symbol")
        })

        # On the Today page these were the serial tail after the main
        # parallel batch — ~3× BQ fixed latency (~6s cold). The visibility
        # gate above already returned early when nothing changed, so we
        # only pay for these on a genuine new session.
        trade_cfg = bigquery.QueryJobConfig(query_parameters=[
            bigquery.ScalarQueryParameter("since_date", "DATE", anchor_date),
            bigquery.ScalarQueryParameter("today_date", "DATE", today),
        ])
        since_queries = {
            "since_closed": (
                TRADES_CLOSED_SINCE_QUERY.format(tenant_filter=tenant_filter),
                trade_cfg,
            ),
            "since_opened": (
                TRADES_OPENED_SINCE_QUERY.format(tenant_filter=tenant_filter),
                trade_cfg,
            ),
        }
        if symbols:
            since_queries["since_prior_close"] = (
                PRIOR_CLOSE_QUERY,
                bigquery.QueryJobConfig(query_parameters=[
                    bigquery.ArrayQueryParameter("symbols", "STRING", symbols),
                    bigquery.ScalarQueryParameter("cutoff_date", "DATE", anchor_date),
                ]),
            )
        since_batch = _bq_parallel(client, since_queries)

        moves = []
        if symbols:
            try:
                df = since_batch.get("since_prior_close", pd.DataFrame())
                # Map: symbol → prior_close  (PRIOR_CLOSE_QUERY is symbol-only,
                # not user-data; account scoping doesn't apply.)
                prior_map = {}
                for _, row in df.iterrows():
                    sym = str(row["symbol"]).upper()
                    prior_map[sym] = float(row["prior_close"])

                for s in today_strip:
                    sym = (s.get("symbol") or "").upper()
                    cur_price = s.get("price")
                    prior = prior_map.get(sym)
                    if not sym or cur_price is None or prior is None or prior <= 0:
                        continue
                    delta = float(cur_price) - prior
                    pct = (delta / prior) * 100.0
                    if abs(pct) < 0.5:
                        continue  # too small to bother surfacing
                    moves.append({
                        "symbol": sym,
                        "prior_price": round(prior, 2),
                        "current_price": round(float(cur_price), 2),
                        "delta": round(delta, 2),
                        "delta_pct": round(pct, 2),
                        "positive": delta >= 0,
                    })
                moves.sort(key=lambda m: abs(m["delta_pct"]), reverse=True)
                moves = moves[:5]
            except Exception as exc:
                app.logger.warning("Since-last-looked prior closes failed: %s", exc)

        # Trades opened / closed since anchor — strictly account-scoped.
        opened = []
        closed = []
        try:
            closed_df = since_batch.get("since_closed", pd.DataFrame())
            for _, row in closed_df.iterrows():
                pnl = row.get("total_pnl")
                pnl_v = float(pnl) if pnl is not None else None
                cd = row.get("close_date")
                cd_s = cd.isoformat() if hasattr(cd, "isoformat") else str(cd)[:10]
                closed.append({
                    "symbol": str(row.get("symbol") or ""),
                    "strategy": str(row.get("strategy") or ""),
                    "trade_symbol": str(row.get("trade_symbol") or ""),
                    "close_date": cd_s,
                    "total_pnl": pnl_v,
                    "positive": (pnl_v is not None and pnl_v >= 0),
                })

            opened_df = since_batch.get("since_opened", pd.DataFrame())
            for _, row in opened_df.iterrows():
                od = row.get("open_date")
                od_s = od.isoformat() if hasattr(od, "isoformat") else str(od)[:10]
                opened.append({
                    "symbol": str(row.get("symbol") or ""),
                    "strategy": str(row.get("strategy") or ""),
                    "open_date": od_s,
                })
        except Exception as exc:
            app.logger.warning("Since-last-looked trades query failed: %s", exc)

        # Newly-near expirations: now in the 7-day window AND were further out
        # at anchor (expiry - anchor > 7 days). Uses already-computed list.
        newly_near_expiry = []
        for opt in (expiring_options or []):
            try:
                exp_str = opt.get("expiry") or ""
                if not exp_str:
                    continue
                exp_d = date.fromisoformat(str(exp_str)[:10])
            except Exception:
                continue
            days_now = (exp_d - today).days
            days_at_anchor = (exp_d - anchor_date).days
            if 0 <= days_now <= 7 and days_at_anchor > 7:
                newly_near_expiry.append({
                    "symbol": opt.get("symbol"),
                    "trade_symbol": opt.get("trade_symbol"),
                    "option_type": opt.get("option_type"),
                    "strike": opt.get("strike"),
                    "expiry": exp_str,
                    "days_to_exp": days_now,
                    "itm": opt.get("itm"),
                })

        # Newly-ITM options: ITM now AND would have been OTM/ATM at anchor
        # (cheap proxy: stock_price moved across strike since anchor based on
        # the same prior_map we built for today_strip, falling back to
        # stock_price on the option row if symbol isn't in the strip).
        prior_map_for_opts = {m["symbol"]: m["prior_price"] for m in moves}
        newly_itm = []
        for opt in (expiring_options or []):
            sym = (opt.get("symbol") or "").upper()
            strike = opt.get("strike") or 0
            opt_type = opt.get("option_type") or ""
            cur_stock = opt.get("stock_price") or 0
            if not opt.get("itm") or not strike or not cur_stock:
                continue
            prior_stock = prior_map_for_opts.get(sym)
            if prior_stock is None:
                continue
            was_itm_then = (
                (opt_type == "Call" and prior_stock >= strike) or
                (opt_type == "Put" and prior_stock <= strike)
            )
            if not was_itm_then:
                newly_itm.append({
                    "symbol": sym,
                    "trade_symbol": opt.get("trade_symbol"),
                    "option_type": opt_type,
                    "strike": strike,
                    "expiry": opt.get("expiry"),
                    "days_to_exp": opt.get("days_to_exp"),
                    "prior_stock": prior_stock,
                    "current_stock": cur_stock,
                })

        has_anything = bool(moves or opened or closed or newly_near_expiry or newly_itm)
        if not has_anything:
            return None

        return {
            "time_ago": time_ago,
            "anchor_date": anchor_date.isoformat(),
            "is_first_visit": is_first_visit,
            "moves": moves,
            "opened_trades": opened,
            "closed_trades": closed,
            "newly_near_expiry": newly_near_expiry,
            "newly_itm": newly_itm,
        }
    except Exception as exc:
        app.logger.warning("_since_last_looked failed: %s", exc)
        return None


def _today_pulse(today_snapshots_by_account):
    """Distill today's account movement into a single number."""
    if not today_snapshots_by_account:
        return None
    total_delta = 0.0
    has_data = False
    pulse_date = None
    for snap in today_snapshots_by_account:
        day_comp = snap.get("comparisons", {}).get("day", {})
        if day_comp.get("has_data") and day_comp.get("delta") is not None:
            total_delta += float(day_comp["delta"])
            has_data = True
            if pulse_date is None:
                pulse_date = _coerce_date(snap.get("today_date"))
    if not has_data:
        return None
    date_label = pulse_date.strftime("%a %b %-d") if pulse_date else None
    return {
        "delta": round(total_delta, 0),
        "positive": total_delta >= 0,
        "date": pulse_date.isoformat() if pulse_date else None,
        "date_label": date_label,
    }


def _period_display_delta(snaps, key):
    """Sum of already-rounded deltas for accounts that contribute to the period.

    Same membership as the exact sum: the comparison has data, and both the
    delta and the account value are present. A rounded zero still counts.
    """
    values = []
    for snap in snaps or []:
        comp = (snap.get("comparisons") or {}).get(key) or {}
        if not comp.get("has_data"):
            continue
        if comp.get("delta") is None or snap.get("today_value") is None:
            continue
        values.append(comp.get("display_delta"))
    return _sum_ints(values)


def _separate_live_placeholders(snaps):
    """Keep a live-only balance out of a close total.

    A freshly connected account has no daily snapshot yet. Its broker
    balance is a placeholder (``today_is_live``). When other accounts
    already have this close, that live dollar is not part of the close:
    it moves to ``live_value`` and ``today_value`` is cleared so the
    Total and the hero stay on the close. When nothing has a close yet,
    the live balance is the only number and stays in ``today_value`` so
    the hero and the row still match.
    """
    snaps = list(snaps or [])
    has_close = any(
        s.get("today_value") is not None and not s.get("today_is_live")
        for s in snaps
    )
    if not has_close:
        return snaps
    for snap in snaps:
        if snap.get("today_is_live") and snap.get("today_value") is not None:
            snap["live_value"] = snap["today_value"]
            snap["today_value"] = None
            snap["display_value"] = None
    return snaps


def _today_totals(today_snapshots_by_account):
    """Aggregate per-account snapshot rows into one consolidated "All Accounts" row.

    Mirrors the shape of a single entry in today_snapshots_by_account so the
    template can render it with the same tile component.

    Percentages are computed off the *contributing* accounts' base value (today
    minus delta), not off the full multi-account today total — otherwise an
    account missing a 1-month baseline would silently dilute the % for the
    other accounts.

    ``display_value`` / ``display_delta`` are whole dollars. The total is the
    sum of the per-account whole dollars, so the Total row matches the cells
    above it. Exact ``today_value`` / ``delta`` stay for the cash-sleeve check
    and for the share-of-book percent.
    """
    snaps = today_snapshots_by_account or []
    for snap in snaps:
        _stamp_snapshot(snap)
    if len(snaps) < 2:
        return None

    total_today = 0.0
    today_seen = False
    latest_date = None
    accounts_with_value = 0
    for snap in snaps:
        tv = snap.get("today_value")
        if tv is not None:
            total_today += float(tv)
            today_seen = True
            accounts_with_value += 1
            td = snap.get("today_date")
            if td and (latest_date is None or str(td) > str(latest_date)):
                latest_date = td

    if not today_seen:
        return None

    def _agg_period(key):
        sum_delta = 0.0
        sum_base = 0.0
        any_data = False
        for snap in snaps:
            comp = (snap.get("comparisons") or {}).get(key) or {}
            if not comp.get("has_data"):
                continue
            d = comp.get("delta")
            tv = snap.get("today_value")
            if d is None or tv is None:
                continue
            sum_delta += float(d)
            sum_base += float(tv) - float(d)
            any_data = True
        if not any_data:
            return {
                "label": None, "base_date": None, "delta": None,
                "delta_pct": None, "display_delta": None, "has_data": False,
            }
        pct = round(sum_delta / sum_base * 100, 2) if sum_base > 0 else None
        return {
            "label": None,
            "base_date": None,
            "delta": round(sum_delta, 2),
            "delta_pct": pct,
            "display_delta": _period_display_delta(snaps, key),
            "has_data": True,
        }

    def _agg_week_start():
        sum_delta = 0.0
        sum_base = 0.0
        any_data = False
        base_date = None
        for snap in snaps:
            sw = snap.get("vs_week_start") or {}
            if not sw.get("has_data"):
                continue
            d = sw.get("delta")
            tv = snap.get("today_value")
            if d is None or tv is None:
                continue
            sum_delta += float(d)
            sum_base += float(tv) - float(d)
            any_data = True
            if base_date is None:
                base_date = sw.get("base_date")
        if not any_data:
            return {
                "delta": None, "delta_pct": None, "display_delta": None,
                "has_data": False, "base_date": base_date,
            }
        pct = round(sum_delta / sum_base * 100, 2) if sum_base > 0 else None
        week_displays = []
        for snap in snaps:
            sw = snap.get("vs_week_start") or {}
            if not sw.get("has_data") or sw.get("delta") is None or snap.get("today_value") is None:
                continue
            week_displays.append(sw.get("display_delta"))
        return {
            "delta": round(sum_delta, 2),
            "delta_pct": pct,
            "display_delta": _sum_ints(week_displays),
            "has_data": True,
            "base_date": base_date,
        }

    return {
        "today_value": round(total_today, 2),
        "display_value": _sum_ints(snap.get("display_value") for snap in snaps),
        "today_date": latest_date,
        "accounts_count": accounts_with_value,
        "comparisons": {
            "day": _agg_period("day"),
            "week": _agg_period("week"),
            "month": _agg_period("month"),
        },
        "vs_week_start": _agg_week_start(),
    }


def _iso_week_start(d):
    """Return Monday of the ISO week containing d."""
    return d - timedelta(days=d.weekday())


def _snapshot_placeholder_labels(display_labels, label_to_tid, tenant_ids, seen_accounts):
    """Account labels that still need a snapshot row on Overview.

    ``display_labels`` is every account the user owns. The snapshot query
    is already limited to the resolved tenant scope. Filling a placeholder
    for every owned label put the other accounts back on a filtered page
    (all 7 rows after choosing one group or one account).

    ``tenant_ids is None`` is the admin unscoped read — keep every label.
    A label with no tenant id is skipped once a scope is in effect.
    """
    seen = set(seen_accounts or [])
    scoped = None if tenant_ids is None else {str(t) for t in tenant_ids if t}
    label_to_tid = label_to_tid or {}
    out = []
    for label in display_labels or []:
        if label in seen:
            continue
        if scoped is not None:
            tid = label_to_tid.get(label)
            if not tid or str(tid) not in scoped:
                continue
        out.append(label)
    return out


def _date_in_user_tz(tz_name: str) -> date:
    """Today’s calendar date in the user’s profile timezone (defaults to New York)."""
    raw = (tz_name or "").strip() or "America/New_York"
    try:
        z = ZoneInfo(raw)
    except Exception:
        z = ZoneInfo("America/New_York")
    return datetime.now(z).date()


def _coerce_date(value):
    """Best-effort DATE from a BQ/pandas cell (date, timestamp, or ISO string)."""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if hasattr(value, "date") and callable(value.date):
        try:
            return value.date()
        except Exception:
            pass
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


def _mover_as_of_label(as_of, anchor):
    """Weekday label for a movers bar, with the year when it is not ``anchor``."""
    try:
        day = datetime.strptime(str(as_of), "%Y-%m-%d").date()
    except (TypeError, ValueError):
        return as_of
    return _session_date_label(day, "dow", anchor)


def _format_session_date(value):
    """Short weekday label for snapshot meta (``Fri Aug 28``), or None.

    A date outside the current year keeps the year (``Mon Dec 29, 2025``).
    """
    d = _coerce_date(value)
    return _session_date_label(d, "dow") if d else None


_OSI_CORE = re.compile(r"(\d{6}[CP]\d{8})")


def _option_row_key(row):
    """Contract identity that survives OSI spacing differences.

    ``FN    260814C00120000`` and ``FN 260814C00120000`` are the same
    contract; exact ``trade_symbol`` joins have left a Closed row in
    ``int_option_contracts`` while ``int_enriched_current`` still
    rendered the stale snapshot as Open.
    """
    ts = str(row.get("trade_symbol") or "").upper()
    matched = _OSI_CORE.search(ts)
    osi = matched.group(1) if matched else ts.strip()
    und = str(row.get("symbol") or row.get("underlying_symbol") or "").upper().strip()
    tid = str(row.get("tenant_id") or "")
    return (tid, und, osi)


def _drop_stale_option_rows(positions_df, as_of, open_contracts_df=None):
    """Remove option rows that are not a live holding.

    1. Past-expiry (calendar truth). Schwab's snapshot lags expiry 1-2
       days; the watch list used ``expiry <= today+14`` with no lower
       bound, so last week's FN contracts still showed as "expiring"
       with negative days-to-exp and inflated the position card.
    2. When the Open-contracts query succeeded (its schema is present), drop
       snapshot option rows whose contract is not in it — Closed in the mart,
       still in ``stg_current`` because ``trade_symbol`` didn't join. An empty
       but schema-bearing frame authoritatively means there are zero open
       contracts; a schema-less frame means the query failed, so fail open.
    Equity rows always pass through.
    """
    if positions_df is None or positions_df.empty:
        return positions_df
    if "instrument_type" not in positions_df.columns:
        return positions_df
    df = positions_df.copy()
    is_opt = df["instrument_type"].isin(["Call", "Put"])
    if not is_opt.any():
        return df

    expired = pd.Series(False, index=df.index)
    if "option_expiry" in df.columns:
        exp = pd.to_datetime(df["option_expiry"], errors="coerce")
        as_of_ts = pd.Timestamp(as_of)
        expired = is_opt & exp.notna() & (exp.dt.normalize() < as_of_ts.normalize())

    stale_closed = pd.Series(False, index=df.index)
    if (open_contracts_df is not None
            and "trade_symbol" in open_contracts_df.columns):
        open_keys = {_option_row_key(r) for _, r in open_contracts_df.iterrows()}
        stale_closed = is_opt & ~df.apply(
            lambda r: _option_row_key(r) in open_keys, axis=1)

    return df.loc[~(expired | stale_closed)].copy()


def _build_open_position_strip(all_pos_df, as_of_date, open_contracts_df=None):
    """Symbol strip + 14-day expiring options from ``int_enriched_current``.

    Shared by Overview (positions strip / watch list) and Today's
    since-you-last-looked card. Drops past-expiry / mart-Closed option
    rows first so a stale Schwab snapshot can't keep an expired
    contract on either surface.
    """
    strip, expiring_options = [], []
    if all_pos_df is None or all_pos_df.empty:
        return strip, expiring_options

    all_pos_df = _drop_stale_option_rows(
        all_pos_df, as_of_date, open_contracts_df=open_contracts_df)
    if all_pos_df is None or all_pos_df.empty:
        return strip, expiring_options

    for col in ["market_value", "cost_basis", "unrealized_pnl",
                "unrealized_pnl_pct", "current_price", "quantity",
                "option_strike", "latest_stock_price"]:
        if col in all_pos_df.columns:
            all_pos_df[col] = pd.to_numeric(
                all_pos_df[col], errors="coerce").fillna(0)

    symbols_agg = all_pos_df.groupby("symbol").agg(
        total_mv=("market_value", "sum"),
        total_cost=("cost_basis", "sum"),
        total_upnl=("unrealized_pnl", "sum"),
        num_legs=("trade_symbol", "count"),
    ).reset_index()

    eq_rows = all_pos_df[all_pos_df["instrument_type"] == "Equity"]
    eq_prices = (
        dict(zip(eq_rows["symbol"], eq_rows["current_price"]))
        if not eq_rows.empty else {}
    )
    stock_prices = dict(zip(all_pos_df["symbol"], all_pos_df["latest_stock_price"]))
    for sym in stock_prices:
        if sym not in eq_prices and stock_prices[sym]:
            eq_prices[sym] = stock_prices[sym]

    for _, row in symbols_agg.iterrows():
        sym = row["symbol"]
        mv = float(row["total_mv"])
        cost = float(row["total_cost"])
        upnl = float(row["total_upnl"])
        upnl_pct = round(upnl / cost * 100, 1) if cost else None
        strip.append({
            "symbol": sym,
            "market_value": round(mv, 2),
            "unrealized_pnl": round(upnl, 2),
            "unrealized_pnl_pct": upnl_pct,
            "price": round(eq_prices.get(sym, 0), 2) if eq_prices.get(sym) else None,
            "num_legs": int(row["num_legs"]),
        })
    strip.sort(key=lambda x: abs(x["market_value"]), reverse=True)

    opts = all_pos_df[all_pos_df["instrument_type"].isin(["Call", "Put"])].copy()
    if opts.empty or "option_expiry" not in opts.columns:
        return strip, expiring_options

    opts["option_expiry"] = pd.to_datetime(opts["option_expiry"])
    expiry_cutoff = pd.Timestamp(as_of_date + timedelta(days=14))
    today_ts = pd.Timestamp(as_of_date)
    expiring = opts[opts["option_expiry"].notna()
                    & (opts["option_expiry"] >= today_ts)
                    & (opts["option_expiry"] <= expiry_cutoff)]

    for _, row in expiring.iterrows():
        sym = str(row.get("symbol", ""))
        strike = float(row.get("option_strike") or 0)
        opt_type = str(row.get("option_type") or "")
        stock_price = (
            float(eq_prices.get(sym, 0))
            or float(row.get("latest_stock_price") or 0)
        )
        expiry = row.get("option_expiry")
        expiry_str = (
            expiry.strftime("%Y-%m-%d") if hasattr(expiry, "strftime")
            else str(expiry)[:10]
        )
        days_to_exp = (
            (expiry.date() - as_of_date).days
            if hasattr(expiry, "date") else None
        )
        itm, distance = _classify_expiring_moneyness(
            instrument_type=row.get("instrument_type"),
            option_type=opt_type,
            stock_price=stock_price,
            strike=strike,
        )
        expiring_options.append({
            "symbol": sym,
            "trade_symbol": str(row.get("trade_symbol", "")),
            "instrument_type": row.get("instrument_type"),
            "option_type": opt_type,
            "strike": strike,
            "expiry": expiry_str,
            "days_to_exp": days_to_exp,
            "quantity": int(row.get("quantity") or 0),
            "market_value": round(float(row.get("market_value") or 0), 2),
            "unrealized_pnl": round(float(row.get("unrealized_pnl") or 0), 2),
            "stock_price": round(stock_price, 2),
            "itm": itm,
            "distance": distance,
        })
    expiring_options.sort(
        key=lambda x: (x.get("days_to_exp") if x.get("days_to_exp") is not None else 999)
    )
    return strip, expiring_options


def _build_this_is_you_facts(strip, expiring_options, style_df):
    """Three honest, already-computed facts for the FIRST-WEEK Overview.

    New users don't open Trader Profile — this is the same "who are you as
    a trader" signal surfaced right where they land, using data the page
    already has (``strip`` / ``expiring_options``) plus one cheap tenant-
    scoped aggregate (``style_df``, see ``OVERVIEW_STYLE_QUERY``). No
    fabricated labels: the style fact only appears when there's enough
    premium/capital to say something real.
    """
    facts = []
    if strip:
        facts.append({
            "label": "Symbols held",
            "value": str(len(strip)),
            "detail": "currently open",
        })
    if expiring_options:
        nxt = expiring_options[0]
        d = nxt.get("days_to_exp")
        facts.append({
            "label": "Next on the clock",
            "value": nxt.get("symbol") or "—",
            "detail": (f"{d} day{'s' if d != 1 else ''}" if d is not None else "expiring soon"),
        })
    else:
        facts.append({
            "label": "Next on the clock",
            "value": "Nothing",
            "detail": "in the next 14 days",
        })
    try:
        premium = 0.0
        paid = 0.0
        if style_df is not None and not style_df.empty:
            premium = float(pd.to_numeric(
                style_df.get("premium_collected"), errors="coerce").fillna(0).sum())
            paid = float(pd.to_numeric(
                style_df.get("option_capital_paid"), errors="coerce").fillna(0).sum())
        if premium > 1 or paid > 1:
            if premium >= paid:
                facts.append({
                    "label": "Leaning income",
                    "value": f"${premium:,.0f}",
                    "detail": "premium collected so far",
                })
            else:
                facts.append({
                    "label": "Leaning directional",
                    "value": f"${paid:,.0f}",
                    "detail": "paid buying options so far",
                })
    except Exception:
        pass
    return facts


def _frame_as_of_date(df):
    """Latest ``today_date`` in a movers-style frame, or None."""
    if df is None or getattr(df, "empty", True) or "today_date" not in df.columns:
        return None
    latest = None
    for raw in df["today_date"].tolist():
        parsed = _coerce_date(raw)
        if parsed is not None and (latest is None or parsed > latest):
            latest = parsed
    return latest


def _trades_as_of_date(user_today, market_session, et_today=None):
    """Which day's fills Daily Review should list.

    Before the U.S. open (and on weekends) calendar-today has no session
    yet. Querying ``trade_date = today`` then renders "No fills recorded
    for today" even when the trader just finished a full day — the
    complaint that landed after Trades Today shipped (Aug 2026). Use the
    last completed ET session instead. Once the regular session is open,
    query calendar-today so same-day fills appear.

    ``et_today`` is injectable so tests don't depend on the wall clock.
    A West-Coast Thursday evening is already Friday pre-market in ET;
    never walk back from the *user's* today in that case (that would
    skip Thursday and show Wednesday).
    """
    et_today = et_today or _date_in_user_tz("America/New_York")
    state = (market_session or {}).get("state")
    if state in ("pre_market", "weekend"):
        session = _adjacent_weekday(et_today, -1)
    else:
        session = et_today
    if session > user_today:
        session = user_today
    return session


def _session_is_live(market_session):
    """True while a U.S. cash regular session is in progress or after-hours.

    Weekend and pre-market are not a live session — last close belongs on
    Overview, not on /today.
    """
    return (market_session or {}).get("state") in ("open", "after_hours")


def _snapshot_as_of_date(user_today, market_session, close_as_of=None,
                         et_today=None):
    """Latest snapshot date Overview can publish as a finished recap.

    Overview never publishes calendar-today. Same-evening warehouse rows
    mix a yfinance close with an incomplete broker sync (or a spine
    copy-forward repriced to today's close) and look like a finished
    recap — the Mon Aug 31 −$13k hero vs a real ~−$1k. Live / unfinished
    numbers belong on /today.

    After the bell, during the open, and pre-market all cap at the
    previous ET weekday. Weekend is Friday and must not snap back to
    Thursday if the warehouse close is stale. ``close_as_of`` may rewind
    a weekday recap when yfinance is behind, never a weekend Friday.
    Never return a date after the user's local today.
    """
    et_today = et_today or _date_in_user_tz("America/New_York")
    state = (market_session or {}).get("state")
    cutoff = _adjacent_weekday(et_today, -1)
    if (
        state != "weekend"
        and close_as_of is not None
        and close_as_of < cutoff
    ):
        cutoff = close_as_of
    if cutoff > user_today:
        cutoff = user_today
    return cutoff


def _overview_pending_session(user_today, market_session, session_date,
                              et_today=None):
    """Date of the U.S. session Overview is withholding, or None.

    Open and after-hours only. Weekend / pre-market have no live
    session on Today.
    """
    et_today = et_today or _date_in_user_tz("America/New_York")
    state = (market_session or {}).get("state")
    if state not in ("open", "after_hours"):
        return None
    if session_date is None or session_date >= et_today:
        return None
    if et_today > user_today:
        return None
    return et_today


def _overview_pending_banner(user_today, market_session, session_date,
                             et_today=None):
    """Nav-strip copy while Overview is holding last close.

    Pre-market, the open, and after-hours are three different facts:
    the session has not started, it is live, or the bell rang and the
    close is not settled yet. Weekend is quiet. Returns
    ``{"text", "live_link"}`` or ``None``.
    """
    et_today = et_today or _date_in_user_tz("America/New_York")
    state = (market_session or {}).get("state")
    if session_date is None or et_today > user_today:
        return None
    session_name = session_date.strftime("%A")
    today_name = et_today.strftime("%A")

    if state == "pre_market":
        if session_date >= et_today:
            return None
        return {
            "text": (
                f"This is {session_name}'s close. U.S. markets open at 9:30 ET."
            ),
            "live_link": False,
        }
    if state == "open":
        if session_date >= et_today:
            return None
        return {
            "text": (
                f"{today_name}'s session is live. Overview still shows "
                f"{session_name}'s close until it settles."
            ),
            "live_link": True,
        }
    if state == "after_hours":
        if session_date >= et_today:
            return None
        return {
            "text": (
                f"{today_name}'s close isn't on Overview yet — it lands "
                f"tomorrow, once every account has settled."
            ),
            "live_link": True,
        }
    return None


def _us_market_session():
    """
    U.S. cash equity regular session, America/New_York. Mon–Fri 9:30–16:00.
    No NYSE holiday calendar in this pass; holidays may still show 'pre_market' before open.
    """
    et = ZoneInfo("America/New_York")
    now = datetime.now(et)
    w = now.weekday()
    if w >= 5:
        return {
            "state": "weekend",
            "label": "U.S. markets closed (weekend) · times in ET",
            "badge": "weekend",
        }
    t = now.time()
    o, c = time(9, 30), time(16, 0)
    time_h = now.strftime("%a %I:%M %p %Z")
    if t < o:
        return {
            "state": "pre_market",
            "label": f"Before U.S. open (9:30 ET) · {time_h}",
            "badge": "pre_market",
        }
    if t > c:
        return {
            "state": "after_hours",
            "label": f"After U.S. close (4:00 ET) · {time_h}",
            "badge": "after_hours",
        }
    return {
        "state": "open",
        "label": f"U.S. regular session (9:30–4:00 ET) · {time_h}",
        "badge": "open",
    }


_MODE_LABELS = {
    "friday": "Friday Review",
    "monday": "Monday Check",
    "midweek": "Mid-Week",
}


def _build_behavior_sentence(review, behavior_mirror, mode):
    """One-line behavior summary for the dual hero. Process-first, no money.

    Falls back gracefully when there is no baseline yet.
    """
    review = review or {}
    bm = behavior_mirror or {}
    trades_closed = int(review.get("trades_closed", 0) or 0)

    if mode == "midweek" and trades_closed == 0:
        return "Mid-week check-in. No closed trades yet — your week is still being written."
    if mode == "monday" and trades_closed == 0:
        return "New week, clean slate. Look at what you carried in before you trade."
    if trades_closed == 0:
        return "Nothing closed this week — your open positions are still in play."

    # Volume baseline shapes the strongest signal: are you trading more / less than usual?
    has_baseline = bool(bm.get("has_baseline"))
    if has_baseline:
        vol = bm.get("volume", {})
        vol_val = float(vol.get("value") or 0)
        vol_base = float(vol.get("baseline") or 0)
        wr = bm.get("win_rate", {})
        wr_val = wr.get("value")
        wr_base = wr.get("baseline")
        wr_diff = wr.get("diff")

        # Volume deviation comes first (it changes the shape of the week).
        if vol_base > 0 and vol_val > 0:
            ratio = vol_val / vol_base
            if ratio >= 1.6:
                return (
                    f"More active than usual — {int(vol_val)} closes vs your "
                    f"typical {vol_base:.1f}/week."
                )
            if ratio <= 0.5:
                return (
                    f"More selective than usual — {int(vol_val)} closes vs your "
                    f"typical {vol_base:.1f}/week."
                )

        # Win-rate deviation second.
        if wr_val is not None and wr_base is not None and wr_diff is not None:
            if wr_diff >= 15:
                return f"Sharper than usual — {wr_val:.0f}% wins vs your {wr_base:.0f}% baseline."
            if wr_diff <= -15:
                return f"Tougher week — {wr_val:.0f}% wins vs your {wr_base:.0f}% baseline."

        return "You traded like you usually do this week."

    # No baseline yet (early account / sparse history).
    if trades_closed == 1:
        return "One trade closed — building the baseline you'll be compared to."
    return f"{trades_closed} trades closed — building the baseline you'll be compared to."


def _market_line_source(market, benchmark_snapshot):
    """Week % for the hero line.

    The snapshot benchmark row is a trailing ~7 calendar days (latest
    close vs the close on or before that date minus 7 days) — the same
    number as "vs 1 week" under the account table. ``MARKET_PERF_QUERY``
    instead uses ``MIN(close)`` since the ISO Monday. That quotient is
    0.0% whenever the latest close is the week's low: a Monday with one
    bar, and any down week. Prefer the benchmark row so the hero and the
    table cannot disagree. Fall back to the ISO-week frame only when the
    benchmark row has no week %.
    """
    bench = {}
    for row in benchmark_snapshot or []:
        sym = str(row.get("symbol") or "").upper()
        pct = row.get("week_pct")
        if sym == "SPY":
            bench["spy_week_pct"] = pct
        elif sym == "QQQ":
            bench["qqq_week_pct"] = pct
    if bench.get("spy_week_pct") is None and bench.get("qqq_week_pct") is None:
        return market
    merged = dict(market or {})
    for key, pct in bench.items():
        if pct is not None:
            merged[key] = pct
    return merged


def _overview_takeaway(day_pct, week_pct, benchmarks):
    """One factual line under the Overview hero.

    Account snapshot deltas are balance changes, not transfer-adjusted
    investment returns. A deposit can move them sharply, so never describe
    them as ahead of / behind market-return benchmarks.
    """
    clauses = []
    if day_pct is not None:
        if day_pct > 0:
            clauses.append(
                f"Account value rose {abs(day_pct):.2f}% since the prior close"
            )
        elif day_pct < 0:
            clauses.append(
                f"Account value fell {abs(day_pct):.2f}% since the prior close"
            )
        else:
            clauses.append("Account value was flat since the prior close")

    week_parts = []
    if week_pct is not None:
        week_parts.append(f"account {week_pct:+.2f}%")
    for row in benchmarks or []:
        pct = row.get("week_pct")
        if pct is None:
            continue
        label = row.get("label") or row.get("symbol") or "index"
        week_parts.append(f"{label} {pct:+.2f}%")
    if week_parts:
        clauses.append("one-week change: " + ", ".join(week_parts))

    if not clauses:
        return None
    return "; ".join(clauses) + "."


def _overview_radar(start, earnings, options, dividends, pending, n_days=15):
    """15-day radar for Overview, anchored on the current ET market date.

    The source lists are also forward-looking from today. Anchoring on the
    older settled close would shorten their visible horizon every weekend or
    pre-market and silently omit otherwise valid events near day 14.
    """
    start = _coerce_date(start)
    if start is None:
        return None
    days = []
    for i in range(n_days):
        d = start + timedelta(days=i)
        if d.year != start.year:
            num = _session_date_label(d, "short", start)
        elif d.day == 1:
            num = d.strftime("%b %-d")
        else:
            num = d.strftime("%-d")
        days.append({
            "dow": d.strftime("%a")[:1],
            "num": num,
            "weekend": d.weekday() >= 5,
            "iso": d.isoformat(),
        })

    def _place(iso, span=3):
        d = _coerce_date(str(iso)[:10] if iso else None)
        if d is None:
            return None
        i = (d - start).days
        if i < 0 or i >= n_days:
            return None
        width = min(span, n_days - i)
        return {"col": i + 1, "span": width}

    def _pack(raw):
        """Stack chips that share a day onto extra tracks in the lane."""
        tracks = []
        out = []
        for ev in raw:
            ev = dict(ev)
            placed = False
            for ti, used in enumerate(tracks):
                cols = range(ev["col"], ev["col"] + ev["span"])
                if any(c in used for c in cols):
                    if ev["col"] in used:
                        continue
                    ev["span"] = 1
                    cols = range(ev["col"], ev["col"] + 1)
                used.update(cols)
                ev["track"] = ti
                out.append(ev)
                placed = True
                break
            if placed:
                continue
            tracks.append(set(range(ev["col"], ev["col"] + ev["span"])))
            ev["track"] = len(tracks) - 1
            out.append(ev)
        return out, max(len(tracks), 1)

    earn_ev, opt_ev, div_ev = [], [], []
    for e in earnings or []:
        slot = _place(e.get("earnings_date"))
        if not slot:
            continue
        company = (e.get("company") or "").split(",")[0]
        sub = company
        if e.get("earnings_date_display"):
            sub = (company + ", " if company else "") + e["earnings_date_display"]
        earn_ev.append({**slot, "cls": "er", "title": f"{e.get('symbol')} earnings",
                         "sub": sub, "href_symbol": e.get("symbol")})
    for opt in options or []:
        slot = _place(opt.get("expiry"))
        if not slot:
            continue
        side = "short" if (opt.get("quantity") or 0) < 0 else "long"
        raw_kind = (opt.get("option_type") or "option").strip().lower()
        kind = {"c": "call", "p": "put", "call": "call", "put": "put"}.get(raw_kind, raw_kind or "option")
        bits = [f"{side} {abs(int(opt.get('quantity') or 0))} {kind}"]
        if opt.get("itm") is False and opt.get("distance") is not None:
            bits.append(f"OTM ${abs(float(opt['distance'])):.2f}")
        elif opt.get("itm") and opt.get("distance") is not None:
            bits.append(f"ITM ${abs(float(opt['distance'])):.2f}")
        if opt.get("unrealized_pnl") is not None:
            pnl_label = _signed_whole(opt.get("unrealized_pnl"))
            # A mark that rounds to $0 is not a gain or a loss.
            if pnl_label and pnl_label not in ("$0", "—"):
                bits.append(pnl_label)
        strike_txt = ""
        try:
            strike_txt = f"${float(opt.get('strike')):g} "
        except (TypeError, ValueError):
            pass
        opt_ev.append({
            **slot, "cls": "ex",
            "title": f"{opt.get('symbol')} {strike_txt}{kind} expires",
            "sub": ", ".join(bits),
            "href_symbol": opt.get("symbol"),
        })
    for item in (pending or {}).get("items") or []:
        slot = _place(item.get("expiry"))
        if not slot:
            continue
        opt_ev.append({
            **slot, "cls": "vd",
            "title": f"{item.get('symbol')} {item.get('short_label') or ''} verdict".strip(),
            "sub": "closed early, graded at expiry",
            "href_symbol": item.get("symbol"),
        })
    est_total = 0.0
    for d in dividends or []:
        if (d.get("days_until") or 0) > 14:
            continue
        slot = _place(d.get("projected_date") or d.get("date"))
        if not slot:
            continue
        est = float(d.get("est_income") or 0)
        est_total += est
        shares = d.get("shares_held")
        last = d.get("last_amount_per_share")
        sub_bits = []
        if shares:
            sub_bits.append(f"{float(shares):,.0f} sh")
        if last:
            sub_bits.append(f"${float(last):.2f} last")
        title = d.get("symbol") or ""
        if est:
            title += f" est. +${est:,.2f}"
        div_ev.append({**slot, "cls": "dv", "title": title, "sub": ", ".join(sub_bits),
                        "href_symbol": d.get("symbol")})

    earn_ev, earn_tracks = _pack(earn_ev)
    opt_ev, opt_tracks = _pack(opt_ev)
    div_ev, div_tracks = _pack(div_ev)
    n_earn = len(earn_ev)
    n_exp = sum(1 for e in opt_ev if e["cls"] == "ex")
    n_ver = sum(1 for e in opt_ev if e["cls"] == "vd")
    n_div = len(div_ev)
    parts = []
    if n_earn:
        parts.append(f"{n_earn} earning{'s' if n_earn != 1 else ''}")
    if n_exp:
        parts.append(f"{n_exp} expir{'ies' if n_exp != 1 else 'y'}")
    if n_ver:
        parts.append(f"{n_ver} verdict{'s' if n_ver != 1 else ''}")
    if n_div:
        parts.append(f"{n_div} ex-dividend{'s' if n_div != 1 else ''}")
    summary = "Next 14 days"
    if parts:
        summary += ": " + ", ".join(parts)
    if est_total:
        summary += f". Estimated dividends +${est_total:,.2f}"
    summary += "."
    if not (earn_ev or opt_ev or div_ev):
        return None
    return {
        "days": days,
        "summary": summary,
        "earnings": earn_ev,
        "earnings_tracks": earn_tracks,
        "options": opt_ev,
        "options_tracks": opt_tracks,
        "dividends": div_ev,
        "dividends_tracks": div_tracks,
    }


def _neutral_market_line(market):
    """Neutral one-liner about market context. No 'beating'/'trailing' judgment.

    "vs 1 week" matches the account-snapshot benchmark row (trailing week),
    not the ISO week that starts on calendar Monday.
    """
    if not market:
        return None
    spy = market.get("spy_week_pct")
    qqq = market.get("qqq_week_pct")
    parts = []
    if spy is not None:
        parts.append(f"SPY {'+' if spy >= 0 else ''}{spy:.1f}%")
    if qqq is not None:
        parts.append(f"QQQ {'+' if qqq >= 0 else ''}{qqq:.1f}%")
    if not parts:
        return None
    return f"Market context, vs 1 week: {' · '.join(parts)}."


def _build_week_diary(*, week_start, today, trades, daily_changes, expiring_options):
    """Build a Mon→Fri diary of activity for the current week.

    A "trading mirror" should read like a diary, not a dashboard. One row per
    weekday with a one-line natural-language summary plus structured event
    chips so the template can render expandable details if needed.

    Args:
        week_start: date — Monday of the week being reviewed.
        today: date — user-local today.
        trades: list of dicts (the same `trades_this_week` shape we already build).
        daily_changes: dict[date → float] — account value daily change from the
            calendar query, used as a per-day P&L glance.
        expiring_options: list of dicts — used to surface weekday expiries.

    Returns:
        list[dict] of length 5 (Mon..Fri). Weekend is skipped — markets are closed.
    """
    diary = []
    # Bucket trades by their relevant date for each weekday.
    opens_by_date = {}
    closes_by_date = {}
    for t in trades or []:
        od = t.get("open_date") or ""
        cd = t.get("close_date") or ""
        try:
            if od:
                d = date.fromisoformat(od[:10])
                if week_start <= d <= week_start + timedelta(days=6):
                    opens_by_date.setdefault(d, []).append(t)
        except (TypeError, ValueError):
            pass
        try:
            if cd and cd != od:
                d = date.fromisoformat(cd[:10])
                if week_start <= d <= week_start + timedelta(days=6):
                    closes_by_date.setdefault(d, []).append(t)
        except (TypeError, ValueError):
            pass

    # Bucket expirations by their expiry date.
    exps_by_date = {}
    for e in expiring_options or []:
        try:
            d = date.fromisoformat((e.get("expiry") or "")[:10])
            if week_start <= d <= week_start + timedelta(days=6):
                exps_by_date.setdefault(d, []).append(e)
        except (TypeError, ValueError):
            pass

    for i in range(5):
        d = week_start + timedelta(days=i)
        opens = opens_by_date.get(d, [])
        closes = closes_by_date.get(d, [])
        exps = exps_by_date.get(d, [])

        # Build natural-language summary.
        bits = []
        if closes:
            wins = sum(1 for t in closes if (t.get("current_pnl") or 0) > 0)
            losses = sum(1 for t in closes if (t.get("current_pnl") or 0) < 0)
            if len(closes) == 1:
                t = closes[0]
                pnl = float(t.get("current_pnl") or 0)
                sign = "+" if pnl >= 0 else "-"
                bits.append(
                    f"Closed {t.get('strategy') or 'trade'} on "
                    f"{t.get('symbol') or ''} ({sign}${abs(pnl):,.0f})"
                )
            else:
                if wins == len(closes):
                    bits.append(f"Closed {len(closes)} trades (all winners)")
                elif losses == len(closes):
                    bits.append(f"Closed {len(closes)} trades (all losers)")
                else:
                    bits.append(f"Closed {len(closes)} trades ({wins}W / {losses}L)")
        if opens:
            if len(opens) == 1:
                o = opens[0]
                bits.append(f"Opened {o.get('strategy') or 'trade'} on {o.get('symbol') or ''}")
            else:
                # Group by strategy for compactness.
                strats = {}
                for o in opens:
                    s = o.get("strategy") or "trade"
                    strats[s] = strats.get(s, 0) + 1
                strat_bits = ", ".join(
                    f"{n} {s}" + ("s" if n != 1 else "") for s, n in strats.items()
                )
                bits.append(f"Opened {strat_bits}")
        if exps and not closes and not opens:
            sym_count = len(exps)
            bits.append(f"{sym_count} option{'s' if sym_count != 1 else ''} expiring")

        is_today = (d == today)
        is_future = (d > today)
        if not bits:
            if is_future:
                summary = ""
            elif is_today:
                summary = "Today — nothing closed yet."
            else:
                summary = "Quiet day."
        else:
            summary = " · ".join(bits)

        diary.append({
            "date": d,
            "weekday": d.weekday(),
            "label": d.strftime("%a"),
            "long_label": d.strftime("%a %b %-d"),
            "is_today": is_today,
            "is_future": is_future,
            "daily_change": daily_changes.get(d) if daily_changes else None,
            "num_opens": len(opens),
            "num_closes": len(closes),
            "num_expirations": len(exps),
            "summary": summary,
        })
    return diary


# Calendar window:
#   - We fetch and render up to DAILY_CALENDAR_WEEKS weeks (~3 months) so the
#     full extra history is right there in the DOM.
#   - We *display* DAILY_CALENDAR_DEFAULT_WEEKS by default. The remainder is
#     marked with ``is_extra=True`` and hidden behind a CSS-toggle "Show
#     earlier weeks" button rendered by the template. No extra round-trip
#     when the user expands.
#
# The data source (closed-trade P&L + dividends) extends as far back as the
# user has trade history; bumping these constants is the only knob.
DAILY_CALENDAR_WEEKS = 12
DAILY_CALENDAR_DEFAULT_WEEKS = 4


def _build_calendar_grid(
    daily_changes,
    today,
    weeks_back=DAILY_CALENDAR_WEEKS,
    default_weeks=DAILY_CALENDAR_DEFAULT_WEEKS,
):
    """Rolling N-weeks-ending-today calendar (N ISO weeks × Mon-Fri = 5·N cells).

    Always populated regardless of where we are in the calendar month — a much
    better default than "current month so far" (which was empty on the 1st).

    Args:
        daily_changes: dict[date, float] of P&L per date.
        today:        anchor date; the current week is the bottom row.
        weeks_back:   total rows fetched (default ~3 months).
        default_weeks: how many of the most-recent rows to mark as visible by
                      default; rows older than this carry ``is_extra=True``
                      so the template can hide-and-toggle them. The remainder
                      is still in the rendered DOM, just behind a button.

    Earlier versions hard-coded 4 weeks for both fetch and display; we
    extended fetch to ~3 months once the data source switched from sparse
    account snapshots to closed-trade P&L + dividends, then split fetch
    from display so the calendar still leads with a tight 4-week view.
    """
    weeks_back = max(1, int(weeks_back))
    default_weeks = max(1, min(int(default_weeks), weeks_back))
    extra_weeks = weeks_back - default_weeks
    # Anchor on the Monday of the current week and walk back (weeks_back - 1) weeks.
    week_mon = today - timedelta(days=today.weekday())
    rows = []
    for idx, w in enumerate(range(weeks_back - 1, -1, -1)):
        row_start = week_mon - timedelta(days=w * 7)
        row_cells = []
        for i in range(5):
            d = row_start + timedelta(days=i)
            change = daily_changes.get(d) if daily_changes else None
            row_cells.append({
                "date": d,
                "day": d.day,
                "month_short": d.strftime("%b"),
                "is_today": d == today,
                "is_future": d > today,
                "weekday": d.weekday(),
                "daily_change": change,
                "has_data": change is not None,
            })
        rows.append({
            "week_label": _session_date_label(row_start, "short", today),
            "week_start": row_start,
            "cells": row_cells,
            # First `extra_weeks` rows are older history hidden by default.
            "is_extra": idx < extra_weeks,
        })
    return rows


def _calendar_display_changes(df, snap_cutoff=None):
    """Whole-dollar account-value change per date.

    Each account row is rounded on its own. The cell is the sum of
    those dollars, which is the total the day review prints for that
    date. A day still after the settled close is left out. An empty
    frame is an empty map.
    """
    if df is None or getattr(df, "empty", True) or "date" not in getattr(df, "columns", []):
        return {}
    totals = {}
    for _, row in df.iterrows():
        raw = row.get("date")
        try:
            if pd.isna(raw):
                continue
        except (TypeError, ValueError):
            pass
        day = _coerce_date(raw)
        if day is None:
            continue
        if snap_cutoff is not None and day > snap_cutoff:
            continue
        change = row.get("daily_change")
        try:
            if pd.isna(change):
                change = None
        except (TypeError, ValueError):
            pass
        # A missing prior close is not a $0 day. Accounts and the hero
        # already print an em dash until base_1d_value exists.
        if change is None:
            continue
        shown = _whole_dollars(change)
        if shown is None:
            continue
        totals[day] = totals.get(day, 0) + shown
    return totals


def _aggregate_weekly_rows(rows):
    """Aggregate multiple account rows from mart_weekly_summary into one summary.

    Dividends-as-first-class:
        total_pnl       — closed-trade P&L (preserved as-is for behavioral baselines).
        dividends_amount — cash dividends received during the week.
        total_return    — total_pnl + dividends_amount, the "what did this
                          week make me" headline number.
    """
    if not rows:
        return None
    total_pnl = sum(r.get("total_pnl", 0) for r in rows)
    dividends_amount = sum(r.get("dividends_amount", 0) for r in rows)
    summary = {
        "trades_closed": sum(r.get("trades_closed", 0) for r in rows),
        "total_pnl": total_pnl,
        "dividends_amount": dividends_amount,
        "total_return": total_pnl + dividends_amount,
        "num_winners": sum(r.get("num_winners", 0) for r in rows),
        "num_losers": sum(r.get("num_losers", 0) for r in rows),
        "premium_received": sum(r.get("premium_received", 0) for r in rows),
        "premium_paid": sum(r.get("premium_paid", 0) for r in rows),
        "trades_opened": sum(r.get("trades_opened", 0) for r in rows),
    }

    # Best trade: highest PnL across accounts. Skip rows where the symbol is
    # missing — without a symbol we can't link to /position/<symbol> and
    # url_for() will raise BuildError at render time.
    best_candidates = [
        r for r in rows
        if r.get("best_pnl") is not None and r.get("best_symbol")
    ]
    if best_candidates:
        best = max(best_candidates, key=lambda r: float(r.get("best_pnl", 0)))
        summary["best_trade"] = {
            "symbol": best.get("best_symbol") or "",
            "strategy": best.get("best_strategy") or "",
            "trade_symbol": best.get("best_trade_symbol") or "",
            "total_pnl": float(best.get("best_pnl", 0)),
            "close_date": str(best.get("best_close_date") or ""),
            "account": best.get("account") or "",
        }
    else:
        summary["best_trade"] = None

    # Worst trade: lowest PnL across accounts. Same symbol-required guard.
    worst_candidates = [
        r for r in rows
        if r.get("worst_pnl") is not None and r.get("worst_symbol")
    ]
    if worst_candidates:
        worst = min(worst_candidates, key=lambda r: float(r.get("worst_pnl", 0)))
        summary["worst_trade"] = {
            "symbol": worst.get("worst_symbol") or "",
            "strategy": worst.get("worst_strategy") or "",
            "trade_symbol": worst.get("worst_trade_symbol") or "",
            "total_pnl": float(worst.get("worst_pnl", 0)),
            "close_date": str(worst.get("worst_close_date") or ""),
            "account": worst.get("account") or "",
        }
    else:
        summary["worst_trade"] = None

    # Largest mistake (worst loser)
    if summary["worst_trade"] and summary["worst_trade"]["total_pnl"] < 0:
        summary["largest_mistake"] = summary["worst_trade"]
    else:
        summary["largest_mistake"] = None

    # Top strategy: pick the one with highest win rate across all accounts
    strat_candidates = [r for r in rows if r.get("top_strategy")]
    if strat_candidates:
        top = max(strat_candidates, key=lambda r: float(r.get("top_strategy_win_rate", 0)))
        summary["most_consistent_strategy"] = {
            "strategy": top.get("top_strategy", ""),
            "win_rate": float(top.get("top_strategy_win_rate", 0)),
            "trades": int(top.get("top_strategy_trades", 0)),
            "total_pnl": float(top.get("top_strategy_pnl", 0)),
        }
    else:
        summary["most_consistent_strategy"] = None

    return summary


# ──────────────────────────────────────────────────────────────────
# Per-symbol attribution + rollups
# ──────────────────────────────────────────────────────────────────
#
# Powers the three breakdown tables on the Daily Review:
#
#   • Positions ── one row per (symbol). The "CC Trading Summary" the
#                   user already maintains in Excel — G/L Stock | G/L
#                   Option | Dividend | Net | Annualized.
#   • Strategies ── same shape grouped by strategy label.
#   • Sectors    ── same shape grouped by yfinance sector (Tech /
#                   Energy / Financials / …) and subsector.
#
# All three pull from the same `POSITION_ATTRIBUTION_QUERY` result so
# the totals reconcile.

# Floor on the annualized-return denominator. Reading $5 of dividend
# income from a $1 dust-lot must not extrapolate to "20,000%/yr". A
# $200 floor caps annualized to a reasonable upper bound on tiny
# positions while leaving real cost basis untouched.
ANNUALIZED_DENOMINATOR_FLOOR = 200.0
# And a minimum holding window — if you opened a position yesterday and
# made $40, 365/1 = 365x scaling is dishonest math. Anchor the
# annualized window at 30 days minimum.
ANNUALIZED_MIN_DAYS = 30


def _annualized_pct(net_pnl, capital_at_risk, days_held):
    """Simple holding-period annualized return %.

    annualized = (net / capital) * (365 / max(days_held, 30)) * 100

    Returns None when capital is too small to be meaningful (see
    ANNUALIZED_DENOMINATOR_FLOOR — protects against $0.50 cost basis
    producing 10,000%).
    """
    try:
        cap = float(capital_at_risk or 0)
    except (TypeError, ValueError):
        return None
    if cap < ANNUALIZED_DENOMINATOR_FLOOR:
        return None
    try:
        net = float(net_pnl or 0)
    except (TypeError, ValueError):
        return None
    days = max(int(days_held or 0), ANNUALIZED_MIN_DAYS)
    return round(net / cap * (365.0 / days) * 100.0, 1)


def _strategy_for_symbol(symbol, strategy_breakdown_lookup):
    """Best-effort: when a symbol has more than one strategy attached,
    pick the one with the largest absolute P&L (matches the headline
    "primary strategy" we already use on /positions). Returns None when
    no classification exists for the symbol — caller should fall back to
    'Buy and Hold' or 'Unclassified'."""
    rows = strategy_breakdown_lookup.get(symbol)
    if not rows:
        return None
    top = max(rows, key=lambda r: abs(float(r.get("total_pnl") or 0)))
    return top.get("strategy") or None


def _build_position_breakdown(attribution_df, strategy_by_symbol, *, week_start=None):
    """Per-symbol breakdown rows for the Positions table.

    Input is the raw `POSITION_ATTRIBUTION_QUERY` DataFrame already
    filtered to the current tenant. Aggregates across accounts so the
    "All Accounts" view collapses to one row per symbol (single-account
    view is the same shape, trivially).

    Scope filter (Daily Review semantic): when ``week_start`` is
    provided, only symbols that are CURRENTLY OPEN or whose most recent
    activity is on/after ``week_start`` are returned. Without this
    filter the table runs to dozens of historically-closed symbols
    (76 rows in May 2026 testing) which buries the few positions the
    user actually needs to look at end-of-day. The strategy / sector
    / subsector rollups inherit this filter for free because they
    aggregate over the returned rows.
    """
    if attribution_df is None or attribution_df.empty:
        return []

    grouped = (
        attribution_df.groupby("symbol", dropna=False)
        .agg(
            equity_pnl=("equity_pnl", "sum"),
            option_pnl=("option_pnl", "sum"),
            dividend_income=("dividend_income", "sum"),
            net_pnl=("net_pnl", "sum"),
            equity_capital=("equity_capital", "sum"),
            option_capital_paid=("option_capital_paid", "sum"),
            option_premium_collected=("option_premium_collected", "sum"),
            current_equity_cost=("current_equity_cost", "sum"),
            current_equity_value=("current_equity_value", "sum"),
            current_option_value=("current_option_value", "sum"),
            current_equity_shares=("current_equity_shares", "sum"),
            num_equity_legs=("num_equity_legs", "sum"),
            num_option_legs=("num_option_legs", "sum"),
            num_open_groups=("num_open_groups", "sum"),
            num_closed_groups=("num_closed_groups", "sum"),
            first_open_date=("first_open_date", "min"),
            last_activity_date=("last_activity_date", "max"),
            dividend_count=("dividend_count", "sum"),
            sector=("sector", "first"),
            subsector=("subsector", "first"),
            company_name=("company_name", "first"),
        )
        .reset_index()
    )

    rows = []
    for _, r in grouped.iterrows():
        sym = str(r.get("symbol") or "")
        if not sym:
            continue
        equity_cap = float(r.get("equity_capital") or 0)
        opt_cap_paid = float(r.get("option_capital_paid") or 0)
        opt_cap_coll = float(r.get("option_premium_collected") or 0)
        cur_eq_cost = float(r.get("current_equity_cost") or 0)
        # Capital at risk: trade-history buys cover most cases; for
        # transferred-in lots (no buy row) we add the current snapshot's
        # cost basis so the denominator isn't $0.
        capital_at_risk = max(equity_cap + opt_cap_paid + opt_cap_coll, cur_eq_cost)
        # Days held: from first trade to last activity (close date or
        # today for still-open positions).
        try:
            first_d = r.get("first_open_date")
            last_d = r.get("last_activity_date")
            if hasattr(first_d, "date"):
                first_d = first_d.date()
            if hasattr(last_d, "date"):
                last_d = last_d.date()
            days_held = (last_d - first_d).days if first_d and last_d else 0
        except Exception:
            days_held = 0

        net_pnl = float(r.get("net_pnl") or 0)
        pct_return = None
        if capital_at_risk >= ANNUALIZED_DENOMINATOR_FLOOR:
            pct_return = round(net_pnl / capital_at_risk * 100.0, 1)
        annualized = _annualized_pct(net_pnl, capital_at_risk, days_held)

        is_open = (
            int(r.get("num_open_groups") or 0) > 0
            or int(r.get("num_equity_legs") or 0) > 0
            or int(r.get("num_option_legs") or 0) > 0
        )
        rows.append({
            "symbol": sym,
            "company_name": str(r.get("company_name") or "") or None,
            "equity_pnl": round(float(r.get("equity_pnl") or 0), 2),
            "option_pnl": round(float(r.get("option_pnl") or 0), 2),
            "dividend_income": round(float(r.get("dividend_income") or 0), 2),
            "net_pnl": round(net_pnl, 2),
            "capital_at_risk": round(capital_at_risk, 2),
            "current_equity_cost": round(cur_eq_cost, 2),
            "current_equity_value": round(float(r.get("current_equity_value") or 0), 2),
            "current_option_value": round(float(r.get("current_option_value") or 0), 2),
            "current_equity_shares": float(r.get("current_equity_shares") or 0),
            "num_equity_legs": int(r.get("num_equity_legs") or 0),
            "num_option_legs": int(r.get("num_option_legs") or 0),
            "num_open_groups": int(r.get("num_open_groups") or 0),
            "num_closed_groups": int(r.get("num_closed_groups") or 0),
            "dividend_count": int(r.get("dividend_count") or 0),
            "first_open_date": (first_d.isoformat() if first_d else None),
            "last_activity_date": (last_d.isoformat() if last_d else None),
            "days_held": days_held,
            "pct_return": pct_return,
            "annualized_pct": annualized,
            "status": "Open" if is_open else "Closed",
            "strategy": strategy_by_symbol.get(sym),
            "sector": str(r.get("sector") or "Unknown") or "Unknown",
            "subsector": str(r.get("subsector") or "Unknown") or "Unknown",
        })
        from app.sector_labels import classify_symbol, display_company_name
        _sec, _sub = classify_symbol(
            sym, rows[-1]["sector"], rows[-1]["subsector"],
            strategy=rows[-1]["strategy"],
        )
        rows[-1]["sector"] = _sec
        rows[-1]["subsector"] = _sub
        if rows[-1]["strategy"]:
            rows[-1]["company_name"] = display_company_name(
                sym, rows[-1]["company_name"], strategy=rows[-1]["strategy"],
            ) or None

    # Daily Review scope: open positions + positions closed this week.
    # ``last_activity_date`` is the actual close_date for Closed symbols
    # and today for Open ones (see POSITION_ATTRIBUTION_QUERY) so this
    # filter is symmetric across both branches.
    if week_start is not None:
        def _is_in_scope(row):
            if row["status"] == "Open":
                return True
            last = row.get("last_activity_date")
            if not last:
                return False
            try:
                last_d = date.fromisoformat(last) if isinstance(last, str) else last
            except (TypeError, ValueError):
                return False
            return last_d >= week_start
        rows = [r for r in rows if _is_in_scope(r)]

    rows.sort(key=lambda x: x["net_pnl"], reverse=True)
    return rows


def _aggregate_breakdown_by(rows, key, label_name="bucket"):
    """Group per-symbol breakdown rows by a categorical key (strategy /
    sector / subsector). Returns rows in the same shape so the template
    renders all three tables with one macro.

    Annualized for the bucket uses summed capital_at_risk and the MAX
    days_held in the bucket (longest-running position anchors the
    window — picking max instead of mean prevents brand-new positions
    in the bucket from dragging the bucket's annualized math to
    "everything's a moonshot").
    """
    by = {}
    for r in rows:
        k = r.get(key) or "Unclassified"
        slot = by.setdefault(k, {
            label_name: k,
            "equity_pnl": 0.0,
            "option_pnl": 0.0,
            "dividend_income": 0.0,
            "net_pnl": 0.0,
            "capital_at_risk": 0.0,
            "current_equity_value": 0.0,
            "current_option_value": 0.0,
            "max_days_held": 0,
            "symbols": [],
            "num_open": 0,
            "num_closed": 0,
            "num_winners": 0,
            "num_losers": 0,
        })
        slot["equity_pnl"] += float(r.get("equity_pnl") or 0)
        slot["option_pnl"] += float(r.get("option_pnl") or 0)
        slot["dividend_income"] += float(r.get("dividend_income") or 0)
        slot["net_pnl"] += float(r.get("net_pnl") or 0)
        slot["capital_at_risk"] += float(r.get("capital_at_risk") or 0)
        slot["current_equity_value"] += float(r.get("current_equity_value") or 0)
        slot["current_option_value"] += float(r.get("current_option_value") or 0)
        if int(r.get("days_held") or 0) > slot["max_days_held"]:
            slot["max_days_held"] = int(r.get("days_held") or 0)
        slot["symbols"].append(r.get("symbol"))
        if r.get("status") == "Open":
            slot["num_open"] += 1
        else:
            slot["num_closed"] += 1
        net = float(r.get("net_pnl") or 0)
        if net > 0:
            slot["num_winners"] += 1
        elif net < 0:
            slot["num_losers"] += 1

    out = []
    for k, s in by.items():
        cap = s["capital_at_risk"]
        net = s["net_pnl"]
        pct = round(net / cap * 100.0, 1) if cap >= ANNUALIZED_DENOMINATOR_FLOOR else None
        ann = _annualized_pct(net, cap, s["max_days_held"])
        s_total = {
            label_name: k,
            "equity_pnl": round(s["equity_pnl"], 2),
            "option_pnl": round(s["option_pnl"], 2),
            "dividend_income": round(s["dividend_income"], 2),
            "net_pnl": round(net, 2),
            "capital_at_risk": round(cap, 2),
            "current_equity_value": round(s["current_equity_value"], 2),
            "current_option_value": round(s["current_option_value"], 2),
            "current_value": round(s["current_equity_value"] + s["current_option_value"], 2),
            "max_days_held": s["max_days_held"],
            "pct_return": pct,
            "annualized_pct": ann,
            "num_symbols": len(s["symbols"]),
            "symbols": s["symbols"],
            "num_open": s["num_open"],
            "num_closed": s["num_closed"],
            "num_winners": s["num_winners"],
            "num_losers": s["num_losers"],
        }
        out.append(s_total)
    out.sort(key=lambda x: x["net_pnl"], reverse=True)
    return out


def _build_breakdown_totals(rows):
    """Footer-row totals for any of the breakdown tables."""
    if not rows:
        return None
    equity = sum(float(r.get("equity_pnl") or 0) for r in rows)
    option = sum(float(r.get("option_pnl") or 0) for r in rows)
    div = sum(float(r.get("dividend_income") or 0) for r in rows)
    net = sum(float(r.get("net_pnl") or 0) for r in rows)
    cap = sum(float(r.get("capital_at_risk") or 0) for r in rows)
    eq_profitable = sum(1 for r in rows if float(r.get("equity_pnl") or 0) > 0)
    eq_losing = sum(1 for r in rows if float(r.get("equity_pnl") or 0) < 0)
    opt_profitable = sum(1 for r in rows if float(r.get("option_pnl") or 0) > 0)
    opt_losing = sum(1 for r in rows if float(r.get("option_pnl") or 0) < 0)
    net_profitable = sum(1 for r in rows if float(r.get("net_pnl") or 0) > 0)
    net_losing = sum(1 for r in rows if float(r.get("net_pnl") or 0) < 0)
    # For "Profitability scorecard" footer (matches the user's
    # spreadsheet ratio at the bottom): only count symbols that had
    # exposure in that asset class.
    eq_with_exposure = sum(1 for r in rows if float(r.get("equity_pnl") or 0) != 0)
    opt_with_exposure = sum(1 for r in rows if float(r.get("option_pnl") or 0) != 0)
    return {
        "equity_pnl": round(equity, 2),
        "option_pnl": round(option, 2),
        "dividend_income": round(div, 2),
        "net_pnl": round(net, 2),
        "capital_at_risk": round(cap, 2),
        "pct_return": round(net / cap * 100.0, 1) if cap >= ANNUALIZED_DENOMINATOR_FLOOR else None,
        "num_symbols": len(rows),
        "equity_profitable": eq_profitable,
        "equity_losing": eq_losing,
        "equity_with_exposure": eq_with_exposure,
        "option_profitable": opt_profitable,
        "option_losing": opt_losing,
        "option_with_exposure": opt_with_exposure,
        "net_profitable": net_profitable,
        "net_losing": net_losing,
        "equity_win_pct": round(eq_profitable / eq_with_exposure * 100.0, 1) if eq_with_exposure else None,
        "option_win_pct": round(opt_profitable / opt_with_exposure * 100.0, 1) if opt_with_exposure else None,
        "net_win_pct": round(net_profitable / len(rows) * 100.0, 1) if rows else None,
    }


def _build_account_breakdown(attribution_df, label_map=None, *, week_start=None):
    """One summarized row per ACCOUNT (tenant) for the Daily Review.

    Rolls the per-(tenant, symbol) attribution up to one line per
    physical account so the trader sees, at a glance, how each account
    is doing split by asset type:

        Account | Stock (equity P&L) | Options (option P&L) | Dividend
                | Total (net) | G/L % | Annualized G/L %

    Scope (Daily Review semantic): when ``week_start`` is provided, only
    positions that are CURRENTLY OPEN or were CLOSED on/after
    ``week_start`` contribute to each account's row — same filter the
    per-symbol breakdown uses, so the scorecard reads as a "what's live
    or just closed" pulse, not a lifetime ledger. Pass ``week_start=None``
    for a full lifetime view. The per-symbol number themselves are always
    lifetime (a symbol's G/L doesn't reset weekly); the filter only
    decides which symbols are IN the account total.

    The detailed per-symbol / strategy / sector breakdown lives on
    /accounts; each row carries ``tenant_id`` so the template can
    deep-link there via ``?tenant=<tenant_id>``.

    Annualized math matches the per-symbol / strategy rollups:
      • denominator = summed capital-at-risk (buy cash + current cost),
        floored by ANNUALIZED_DENOMINATOR_FLOOR so dust lots don't
        extrapolate to four-digit %.
      • window anchors on the LONGEST-held position in the account
        (max days_held) — a brand-new lot can't shrink the window and
        inflate the rate.

    Returns ``{"rows": [...], "totals": {...} | None}``.
    """
    label_map = label_map or {}
    if attribution_df is None or attribution_df.empty:
        return {"rows": [], "totals": None}

    # Per (tenant, symbol) first so capital sums cleanly and we can take
    # the MAX days_held within each account.
    grouped = (
        attribution_df.groupby(["tenant_id", "symbol"], dropna=False)
        .agg(
            equity_pnl=("equity_pnl", "sum"),
            option_pnl=("option_pnl", "sum"),
            dividend_income=("dividend_income", "sum"),
            net_pnl=("net_pnl", "sum"),
            equity_capital=("equity_capital", "sum"),
            option_capital_paid=("option_capital_paid", "sum"),
            option_premium_collected=("option_premium_collected", "sum"),
            current_equity_cost=("current_equity_cost", "sum"),
            num_open_groups=("num_open_groups", "sum"),
            num_equity_legs=("num_equity_legs", "sum"),
            num_option_legs=("num_option_legs", "sum"),
            first_open_date=("first_open_date", "min"),
            last_activity_date=("last_activity_date", "max"),
            account=("account", "first"),
        )
        .reset_index()
    )

    by = {}
    for _, r in grouped.iterrows():
        tid = str(r.get("tenant_id") or "")
        equity_cap = float(r.get("equity_capital") or 0)
        opt_cap_paid = float(r.get("option_capital_paid") or 0)
        opt_cap_coll = float(r.get("option_premium_collected") or 0)
        cur_eq_cost = float(r.get("current_equity_cost") or 0)
        capital_at_risk = max(equity_cap + opt_cap_paid + opt_cap_coll, cur_eq_cost)
        try:
            first_d = r.get("first_open_date")
            last_d = r.get("last_activity_date")
            if hasattr(first_d, "date"):
                first_d = first_d.date()
            if hasattr(last_d, "date"):
                last_d = last_d.date()
            days_held = (last_d - first_d).days if first_d and last_d else 0
        except Exception:
            last_d = None
            days_held = 0

        # Daily Review scope: keep currently-open positions plus anything
        # closed on/after week_start. ``last_activity_date`` is today for
        # open positions and the close date for closed ones (see
        # POSITION_ATTRIBUTION_QUERY), so this filter is symmetric.
        is_open = (
            int(r.get("num_open_groups") or 0) > 0
            or int(r.get("num_equity_legs") or 0) > 0
            or int(r.get("num_option_legs") or 0) > 0
        )
        if week_start is not None and not is_open:
            if last_d is None or last_d < week_start:
                continue

        slot = by.get(tid)
        if slot is None:
            slot = {
                "tenant_id": tid,
                "account": str(r.get("account") or ""),
                "equity_pnl": 0.0,
                "option_pnl": 0.0,
                "dividend_income": 0.0,
                "net_pnl": 0.0,
                "capital_at_risk": 0.0,
                "max_days_held": 0,
            }
            by[tid] = slot
        slot["equity_pnl"] += float(r.get("equity_pnl") or 0)
        slot["option_pnl"] += float(r.get("option_pnl") or 0)
        slot["dividend_income"] += float(r.get("dividend_income") or 0)
        slot["net_pnl"] += float(r.get("net_pnl") or 0)
        slot["capital_at_risk"] += capital_at_risk
        if days_held > slot["max_days_held"]:
            slot["max_days_held"] = days_held

    rows = []
    for tid, s in by.items():
        cap = s["capital_at_risk"]
        net = s["net_pnl"]
        pct = round(net / cap * 100.0, 1) if cap >= ANNUALIZED_DENOMINATOR_FLOOR else None
        ann = _annualized_pct(net, cap, s["max_days_held"])
        equity_pnl = round(s["equity_pnl"], 2)
        option_pnl = round(s["option_pnl"], 2)
        dividend_income = round(s["dividend_income"], 2)
        eq_d, opt_d, div_d, net_d = _display_parts(
            equity_pnl, option_pnl, dividend_income,
        )
        rows.append({
            "tenant_id": tid,
            "account_display": _privacy_account_label(
                label_map.get(tid) or s["account"] or tid, tid,
            ),
            "equity_pnl": equity_pnl,
            "option_pnl": option_pnl,
            "dividend_income": dividend_income,
            "net_pnl": round(net, 2),
            "equity_display": eq_d,
            "option_display": opt_d,
            "dividend_display": div_d,
            "net_display": net_d,
            "capital_at_risk": round(cap, 2),
            "pct_return": pct,
            "annualized_pct": ann,
            "max_days_held": s["max_days_held"],
        })
    rows.sort(key=lambda x: x["net_pnl"], reverse=True)

    totals = None
    if len(rows) > 1:
        t_eq = sum(r["equity_pnl"] for r in rows)
        t_opt = sum(r["option_pnl"] for r in rows)
        t_div = sum(r["dividend_income"] for r in rows)
        t_net = sum(r["net_pnl"] for r in rows)
        t_cap = sum(r["capital_at_risk"] for r in rows)
        t_days = max((r["max_days_held"] for r in rows), default=0)
        t_eq_d = sum(r["equity_display"] for r in rows)
        t_opt_d = sum(r["option_display"] for r in rows)
        t_div_d = sum(r["dividend_display"] for r in rows)
        totals = {
            "equity_pnl": round(t_eq, 2),
            "option_pnl": round(t_opt, 2),
            "dividend_income": round(t_div, 2),
            "net_pnl": round(t_net, 2),
            "equity_display": t_eq_d,
            "option_display": t_opt_d,
            "dividend_display": t_div_d,
            "net_display": t_eq_d + t_opt_d + t_div_d,
            "capital_at_risk": round(t_cap, 2),
            "pct_return": round(t_net / t_cap * 100.0, 1) if t_cap >= ANNUALIZED_DENOMINATOR_FLOOR else None,
            "annualized_pct": _annualized_pct(t_net, t_cap, t_days),
            "num_accounts": len(rows),
        }

    # Benchmark basis: capital + holding window of the "total" line, so a
    # caller can compute "what the index returned over the SAME window on
    # the SAME capital" and render it directly beneath the totals row.
    # Single-account → the one row IS the total.
    basis = None
    if totals:
        basis = {
            "capital_at_risk": totals["capital_at_risk"],
            "days": t_days,
        }
    elif rows:
        basis = {
            "capital_at_risk": rows[0]["capital_at_risk"],
            "days": rows[0]["max_days_held"],
        }

    return {"rows": rows, "totals": totals, "basis": basis}


TODAY_MOVERS_PER_SIDE = 5
# Tiles render whole dollars; skip noise that would show as $0.
TODAY_MOVERS_MIN_ABS = 1.0


def _rank_today_mover_tiles(items):
    """Up/down lists by $ impact. Stocks and options share the same slots."""
    items = [i for i in items if abs(i.get("dollar_impact") or 0) >= TODAY_MOVERS_MIN_ABS]
    winners = sorted(
        [i for i in items if i["dollar_impact"] > 0],
        key=lambda x: x["dollar_impact"], reverse=True)[:TODAY_MOVERS_PER_SIDE]
    losers = sorted(
        [i for i in items if i["dollar_impact"] < 0],
        key=lambda x: x["dollar_impact"])[:TODAY_MOVERS_PER_SIDE]
    return winners, losers


def _option_num(value, default=0.0):
    try:
        if value is None or pd.isna(value):
            return default
        return float(value)
    except (TypeError, ValueError):
        return default


def split_option_day(open_today, prev_open, realized):
    """Day's open-mark change and day's close, as two dollars.

    A full close (including an expiry estimate) has no open mark on the
    close date. Yesterday's mark is part of that close, so a spread that
    expires in the money is one closed number — the net — and not the
    gross credit a zero mark would have shown while the contract was
    still treated as open.
    """
    live = _option_num(open_today)
    prev = _option_num(prev_open)
    booked = _option_num(realized)
    if abs(booked) < 0.005:
        return round(live - prev, 2), 0.0
    if abs(live) < 0.005:
        return 0.0, round(booked - prev, 2)
    return round(live - prev, 2), round(booked, 2)


def option_mover_caption(open_impact, closed_impact, target=None):
    """Plain label for one option mover row.

    ``+$X open``, ``−$Y closed``, or both joined with a middle dot.
    The named dollars are whole dollars that add up to the tile
    (``target``, or the sum of the two parts). A part that rounds into
    the other one is left off, so the caption cannot say ``−$0`` or
    two figures that miss the tile by a dollar. Contract size stays
    on the line above this caption.
    """
    open_v = _option_num(open_impact)
    closed_v = _option_num(closed_impact)
    if target is None:
        target = open_v + closed_v
    shown = _allocate_rounded([open_v, closed_v], target)
    bits = []
    if shown[0]:
        bits.append(f"{_signed_whole(shown[0])} open")
    if shown[1]:
        bits.append(f"{_signed_whole(shown[1])} closed")
    return " · ".join(bits)


def _lot_status_caption(status, pnl):
    """``+$902 closed`` / ``+$976 expired`` for one same-day lot tile."""
    word = {
        "Expired": "expired",
        "Assigned": "assigned",
        "Exercised": "exercised",
    }.get(str(status or ""), "closed")
    label = _signed_whole(pnl)
    if not label or label == "—":
        return ""
    return f"{label} {word}"


def _option_cp(value):
    text = str(value or "").strip().upper()
    if text in ("C", "CALL"):
        return "C"
    if text in ("P", "PUT"):
        return "P"
    return ""


def _option_strike_text(value):
    try:
        strike = float(value)
    except (TypeError, ValueError):
        return ""
    if strike != strike:
        return ""
    if abs(strike - round(strike)) < 1e-6:
        return str(int(round(strike)))
    return f"{strike:.2f}".rstrip("0").rstrip(".")


def _option_qty_text(value):
    try:
        qty = abs(float(value))
    except (TypeError, ValueError):
        return ""
    if qty < 1e-6 or qty != qty:
        return ""
    if abs(qty - round(qty)) < 1e-6:
        return str(int(round(qty)))
    return f"{qty:g}"


def _option_leg_from_row(row):
    """One contract's identity for a mover chip, or None."""
    root = str(row.get("symbol") or "").strip().upper()
    cp = _option_cp(row.get("option_type"))
    strike_text = _option_strike_text(row.get("option_strike"))
    qty_text = _option_qty_text(row.get("quantity"))
    if not cp or not strike_text:
        parsed = _parse_occ(row.get("trade_symbol"))
        if parsed:
            cp = cp or ("C" if parsed["option_type"] == "Call" else "P")
            strike_text = strike_text or _option_strike_text(parsed["strike"])
    if not root or not cp or not strike_text or not qty_text:
        return None
    direction = str(row.get("direction") or "").strip()
    if direction == "Sold":
        side = "short"
    elif direction == "Bought":
        side = "long"
    else:
        side = ""
    expiry = _iso_day(row.get("option_expiry")) or ""
    return {
        "root": root,
        "cp": cp,
        "strike": float(strike_text) if "." in strike_text else float(int(strike_text)),
        "qty": qty_text,
        "qty_n": float(qty_text),
        "side": side,
        "expiry": expiry,
        "tenant": str(row.get("tenant_id") or ""),
    }


def option_contract_detail(rows):
    """``10× 7650/7655C spread`` or ``2× MU 120C``.

    A short and a long of the same type, expiry, and size in one account
    are one spread. The short strike is written first.
    """
    legs = []
    for row in rows or []:
        leg = _option_leg_from_row(row)
        if leg:
            legs.append(leg)
    if not legs:
        return ""
    chips = []
    used = set()
    groups = {}
    for i, leg in enumerate(legs):
        key = (leg["tenant"], leg["expiry"], leg["cp"])
        groups.setdefault(key, []).append(i)
    for indexes in groups.values():
        shorts = [i for i in indexes if legs[i]["side"] == "short"]
        longs = [i for i in indexes if legs[i]["side"] == "long"]
        unused = set(longs)
        for short_i in shorts:
            short = legs[short_i]
            matches = [
                j for j in unused
                if abs(legs[j]["qty_n"] - short["qty_n"]) < 0.01
            ]
            if not matches:
                continue
            match = min(matches, key=lambda j: abs(legs[j]["strike"] - short["strike"]))
            unused.remove(match)
            used.add(short_i)
            used.add(match)
            long = legs[match]
            chips.append(
                f"{short['qty']}× {_option_strike_text(short['strike'])}/"
                f"{_option_strike_text(long['strike'])}{short['cp']} spread"
            )
    for i, leg in enumerate(legs):
        if i in used:
            continue
        chips.append(f"{leg['qty']}× {leg['root']} {_option_strike_text(leg['strike'])}{leg['cp']}")
    # Same structure in two accounts is still one description.
    seen = []
    for chip in chips:
        if chip not in seen:
            seen.append(chip)
    if len(seen) > 2:
        return f"{seen[0]} · {seen[1]} · +{len(seen) - 2}"
    return " · ".join(seen)


# Module loggers do not reach Render stdout (root is WARNING+). This
# handler is the lot-split decision line an operator can grep.
_lot_log = logging.getLogger("happytrader.lot_split")
if not _lot_log.handlers:
    _lot_handler = logging.StreamHandler(sys.stdout)
    _lot_handler.setFormatter(logging.Formatter("%(message)s"))
    _lot_log.addHandler(_lot_handler)
    _lot_log.setLevel(logging.INFO)


def _option_mover_tile(opt):
    tile = {
        "symbol": opt["symbol"],
        "kind": "option",
        "dollar_impact": opt["dollar_impact"],
        "shares": None,
        "current_value": None,
        "price_change": None,
        "price_change_pct": None,
        "today_close": None,
        "contract_detail": opt.get("contract_detail") or "",
        "option_caption": opt.get("option_caption") or "",
    }
    if opt.get("lot_split_reason"):
        tile["lot_split_reason"] = opt.get("lot_split_reason")
        tile["lot_split_detail"] = opt.get("lot_split_detail") or ""
        tile["lot_split_line"] = opt.get("lot_split_line") or ""
    return tile


def _build_today_movers(today_moves_df, account_total_value=None,
                        options_moves_df=None, dividends_df=None,
                        option_fills_df=None, session_date=None):
    """Today's biggest $ moves on currently-held symbols.

    Stocks (price × shares) and options (MTM drift + same-day realizations)
    share one Up / Down list, at most ``TODAY_MOVERS_PER_SIDE`` each.
    Header ``combined_impact`` still sums every equity + option + dividend
    row, not just the tiles on the card.

    Dividends stay a separate paid-today strip — they are cash received,
    not a price move.

    Same-day option structures are one tile per lot, using the position
    page's spread grouping. The dollar is the fill cash after broker
    fees. A multi-day mark change stays on the mart day-delta.
    """
    empty = {
        "winners": [], "losers": [], "total_impact": 0.0, "as_of": None,
        "options": [], "options_impact": 0.0,
        "dividends": [], "dividends_impact": 0.0,
        "combined_impact": 0.0,
        # The view overwrites these against the user's local today; the
        # defaults keep direct callers/tests rendering the "today" voice.
        "is_today": True, "as_of_label": None,
    }

    equity_items = []
    as_of = None
    total_impact = 0.0
    if today_moves_df is not None and not today_moves_df.empty:
        df = today_moves_df.copy()
        for col in ["shares", "today_close", "prev_close", "price_change",
                    "price_change_pct", "dollar_impact", "current_value"]:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)

        total_impact = float(df["dollar_impact"].sum()) if "dollar_impact" in df.columns else 0.0
        as_of_date = _frame_as_of_date(df)
        as_of = as_of_date.isoformat() if as_of_date else None
        for _, r in df.iterrows():
            equity_items.append({
                "symbol": str(r.get("symbol") or ""),
                "kind": "stock",
                "shares": float(r.get("shares") or 0),
                "current_value": round(float(r.get("current_value") or 0), 2),
                "price_change": round(float(r.get("price_change") or 0), 2),
                "price_change_pct": round(float(r.get("price_change_pct") or 0), 2),
                "dollar_impact": round(float(r.get("dollar_impact") or 0), 2),
                "today_close": round(float(r.get("today_close") or 0), 2),
            })

    extras = _today_options_and_divs(
        options_moves_df, dividends_df, as_of, session_date=session_date,
    )
    as_of = as_of or extras.pop("options_as_of", None)
    extras.pop("options_as_of", None)
    extras["options"], extras["options_impact"], lot_as_of = (
        _apply_same_day_option_lots(extras["options"], option_fills_df, as_of)
    )
    as_of = as_of or lot_as_of

    tiles = list(equity_items)
    tiles.extend(_option_mover_tile(o) for o in extras.get("options") or [])
    winners, losers = _rank_today_mover_tiles(tiles)

    out = {
        **empty,
        "winners": winners,
        "losers": losers,
        "total_impact": round(total_impact, 2),
        "as_of": as_of,
        "is_today": True,
        "as_of_label": None,
        "options": extras["options"],
        "options_impact": extras["options_impact"],
        "dividends": extras["dividends"],
        "dividends_impact": extras["dividends_impact"],
    }
    out["combined_impact"] = round(
        out["total_impact"] + out["options_impact"] + out["dividends_impact"], 2)
    return out


def _iso_day(value):
    """ISO date prefix, or None for missing / NaT cells.

    Schwab dates can arrive as ``MM/DD/YYYY``. The first ten characters
    of that string are ``10/02/2026``, which never equals the session
    ``2026-10-02``, so every fill is dropped and the fused mart tile stays.
    """
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    if hasattr(value, "isoformat"):
        text = value.isoformat()[:10]
    else:
        text = str(value).strip()
    if not text or text in ("NaT", "None", "nan"):
        return None
    if "/" in text:
        head = text.split()[0]
        for fmt in ("%m/%d/%Y", "%m/%d/%y"):
            try:
                return datetime.strptime(head, fmt).date().isoformat()
            except ValueError:
                continue
        return head[:10]
    return text[:10]


def _invested_from_close_sleeve(hero_value, sleeve_value, sleeve_cash):
    """Cash and invested % that match a close-based hero total.

    Returns ``(cash, invested, pct)``. All three are None unless the
    equity-daily account value agrees with the hero within $1 — a live
    placeholder mixed into the total must not borrow close cash.
    """
    try:
        hero = float(hero_value)
        sleeve = float(sleeve_value)
        cash = float(sleeve_cash)
    except (TypeError, ValueError):
        return None, None, None
    if hero != hero or sleeve != sleeve or cash != cash:
        return None, None, None
    if hero <= 0 or abs(hero - sleeve) > 1.0:
        return None, None, None
    invested = hero - cash
    return round(cash, 2), round(invested, 2), round(invested / hero * 100, 1)


def _close_sleeve_from_frame(df):
    """One-row SUM from ``CLOSE_SLEEVE_QUERY``, or None when it missed."""
    if df is None or getattr(df, "empty", True):
        return None
    try:
        row = df.iloc[0]
        return {
            "cash_value": float(row.get("cash_value") or 0),
            "account_value": float(row.get("account_value") or 0),
        }
    except (TypeError, ValueError, KeyError, IndexError):
        return None


def _rollup_option_moves(df):
    """Symbol rows from contract-grain mover rows, or symbol rows as-is.

    Contract rows carry ``realized_today`` / ``open_mtm`` /
    ``prev_open_mtm``. A symbol-grain frame that only has
    ``dollar_impact`` (tests, and any caller that already summed) passes
    through with an empty caption.
    """
    contract_grain = (
        "realized_today" in df.columns or "trade_symbol" in df.columns
    )
    buckets = {}
    opt_as_of = None
    for _, r in df.iterrows():
        iso = _iso_day(r.get("today_date"))
        if iso and (opt_as_of is None or iso > opt_as_of):
            opt_as_of = iso
        symbol = str(r.get("symbol") or "")
        key = (symbol, iso)
        slot = buckets.setdefault(key, {
            "symbol": symbol,
            "_iso": iso,
            "open_impact": 0.0,
            "closed_impact": 0.0,
            "dollar_impact": 0.0,
            "rows": [],
            "split": False,
        })
        if contract_grain and (
            "realized_today" in df.columns or "open_mtm" in df.columns
        ):
            open_i, closed_i = split_option_day(
                r.get("open_mtm"), r.get("prev_open_mtm"), r.get("realized_today"),
            )
            slot["open_impact"] += open_i
            slot["closed_impact"] += closed_i
            slot["dollar_impact"] += open_i + closed_i
            slot["split"] = True
            slot["rows"].append(r)
        else:
            slot["dollar_impact"] += _option_num(r.get("dollar_impact"))
    opts = []
    for slot in buckets.values():
        dollar = round(slot["dollar_impact"], 2)
        if abs(dollar) < 0.01:
            continue
        open_i = round(slot["open_impact"], 2)
        closed_i = round(slot["closed_impact"], 2)
        opts.append({
            "symbol": slot["symbol"],
            "dollar_impact": dollar,
            "open_impact": open_i if slot["split"] else None,
            "closed_impact": closed_i if slot["split"] else None,
            "contract_detail": option_contract_detail(slot["rows"]),
            "option_caption": (
                option_mover_caption(open_i, closed_i, dollar) if slot["split"] else ""
            ),
            "_iso": slot["_iso"],
        })
    return opts, opt_as_of


def _session_iso(value):
    """``YYYY-MM-DD`` for a session date, or None."""
    day = _coerce_date(value)
    return day.isoformat() if day else None


def _today_options_and_divs(options_moves_df, dividends_df, equity_as_of,
                            session_date=None):
    """Option day-moves + dividends-paid-today sub-blocks for the movers card.

    ``equity_as_of`` (ISO date of the equity movers' close pair) anchors
    which dividend events count as "today" — on a weekend page load the
    equity movers show Friday's move, so Friday's dividends match. When
    there is no equity as-of (options-only scope) we use the latest
    option-mart date. With neither, only dividends on ``session_date``
    count. A dividend from earlier in the 10-day fetch is not "paid today".

    Option rows stay on that same date. ``TODAY_OPTIONS_MOVES_QUERY``
    keeps the latest mart row at or before ``@as_of``, so a symbol with
    no row on the equity close still arrives dated earlier. Summing those
    stale deltas into a newer equity bar mixes two sessions.
    """
    out = {
        "options": [], "options_impact": 0.0,
        "dividends": [], "dividends_impact": 0.0,
        "options_as_of": None,
    }

    opt_as_of = None
    if options_moves_df is not None and not options_moves_df.empty:
        df = options_moves_df.copy()
        rolled, opt_as_of = _rollup_option_moves(df)
        # Dividends still anchor on the newest option date when there is
        # no equity bar. The tiles themselves keep only one session.
        anchor = equity_as_of or opt_as_of
        opts = rolled
        if anchor:
            opts = [o for o in opts if o.get("_iso") == anchor]
        for o in opts:
            o.pop("_iso", None)
        opts.sort(key=lambda x: abs(x["dollar_impact"]), reverse=True)
        out["options"] = opts
        out["options_impact"] = round(sum(o["dollar_impact"] for o in opts), 2)
        out["options_as_of"] = anchor if opts else None

    if dividends_df is not None and not dividends_df.empty:
        anchor = equity_as_of or opt_as_of or _session_iso(session_date)
        df = dividends_df.copy()
        df["amount"] = pd.to_numeric(df["amount"], errors="coerce").fillna(0)
        df["_iso"] = df["trade_date"].map(
            lambda d: d.isoformat() if hasattr(d, "isoformat") else str(d)[:10])
        if not anchor:
            todays = df.iloc[0:0]
        else:
            todays = df[df["_iso"] == anchor]
        divs = [
            {"symbol": str(r.get("symbol") or ""),
             "amount": round(float(r.get("amount") or 0), 2)}
            for _, r in todays.iterrows()
        ]
        divs.sort(key=lambda x: abs(x["amount"]), reverse=True)
        out["dividends"] = divs
        out["dividends_impact"] = round(sum(d["amount"] for d in divs), 2)

    return out


_LOT_OPEN_ACTIONS = frozenset({
    "option_sell_to_open", "option_buy_to_open",
    "sell to open", "buy to open",
})
_LOT_CLOSE_ACTIONS = frozenset({
    "option_buy_to_close", "option_sell_to_close",
    "buy to close", "sell to close",
})
_LOT_SKIP_ACTIONS = frozenset({
    "option_expired", "option_assigned", "option_exercised",
    "option_settled_est", "expired", "assigned", "exercised",
})
_LOT_DONE = frozenset({
    "Closed", "Expired", "Assigned", "Exercised",
})
# Weekly index series share a position page with the parent root.
# XSP stays its own root. The tile still displays the OCC root.
_INDEX_OPTION_MATCH = {
    "SPX": "SPXW",
    "SPXW": "SPXW",
    "NDX": "NDXP",
    "NDXP": "NDXP",
    "RUT": "RUTW",
    "RUTW": "RUTW",
}


def _option_root_match_key(symbol) -> str:
    text = str(symbol or "").strip().upper()
    return _INDEX_OPTION_MATCH.get(text, text)


def _fill_field(row, *names, default=None):
    for name in names:
        if name in row and row.get(name) not in (None, ""):
            value = row.get(name)
            try:
                if pd.isna(value):
                    continue
            except (TypeError, ValueError):
                pass
            return value
    return default


def _fill_action_text(row) -> str:
    return str(_fill_field(row, "action", "Action", default="") or "").strip().lower()


def _fill_expiry_iso(row):
    """OCC expiry as ``YYYY-MM-DD``, from the column or the symbol."""
    iso = _iso_day(_fill_field(row, "option_expiry", "Option Expiry"))
    if iso and len(iso) >= 10 and iso[4:5] == "-":
        return iso[:10]
    from app.option_formatting import parse_occ

    parsed = parse_occ(_fill_field(row, "trade_symbol", "Symbol", default=""))
    if not parsed:
        return None
    return f"20{parsed['yy']}-{int(parsed['mm']):02d}-{int(parsed['dd']):02d}"


def _fill_counts_for_session(iso, expiry, session) -> bool:
    """True when this fill belongs on the mover session.

    A same-day expiry has no closing fill to pin it. The open can be
    dated the next calendar day (UTC timestamp, or the broker's posting
    date) while the mart still books the credit on the expiry. Closes
    are already capped at expiry in ``stg_history``. Opens are not.
    Two days covers a Friday expiry posted on Saturday or Sunday.
    A later expiry, or an earlier open, stays on its own date.
    """
    if not session or not iso:
        return True
    if iso == session:
        return True
    if not expiry or expiry != session:
        return False
    try:
        delta = (date.fromisoformat(iso) - date.fromisoformat(session)).days
    except ValueError:
        return False
    return 1 <= delta <= 2


def _same_day_option_lot_tiles(fills_df, anchor):
    """One mover tile per same-day vertical, cash net of broker fees.

    The warehouse keeps one row per OCC symbol, so a 20-lot that closed
    and a 10-lot that expired at the same strikes arrive as ``30×`` and
    a single gross dollar. These tiles use the position page's lot split.
    Returns ``(tiles, fees_by_symbol, qty_by_symbol)``. Fees are the
    commission column, counted once per fill whether or not the amount
    was already net. Quantities are contract-fills, so a missing fee
    column can be implied per contract.
    """
    from app.option_formatting import parse_occ
    from app.outcome_units import group_vertical_spreads
    from app.snaptrade_normalize import _net_option_cash

    if fills_df is None or getattr(fills_df, "empty", True):
        return [], {}, {}
    records = _dedupe_lot_fills(fills_df.to_dict(orient="records"))
    dates = []
    for row in records:
        iso = _iso_day(_fill_field(row, "trade_date", "Date", "date"))
        if iso:
            dates.append(iso)
    # Production passes a datetime.date. Fill dates are ISO strings.
    # A date object is truthy, so `anchor or …` kept it and no lot matched.
    session = _iso_day(anchor) or (max(dates) if dates else None)
    groups = {}
    fees_by_symbol = {}
    qty_by_symbol = {}
    for row in records:
        action = _fill_action_text(row)
        # Expiry, assignment, and exercise credit is the row's cash
        # (premiums in or out, minus fees). The fused contract
        # realized_pnl is one number for every lot of that OCC and is
        # not added. A zero placeholder stays out so an OTM expiry does
        # not invent a close.
        if action in _LOT_SKIP_ACTIONS:
            try:
                settle_amt = float(_fill_field(row, "amount", "Amount", default=0) or 0)
            except (TypeError, ValueError):
                continue
            if abs(settle_amt) < 0.01:
                continue
        elif action not in (_LOT_OPEN_ACTIONS | _LOT_CLOSE_ACTIONS):
            continue
        iso = _iso_day(_fill_field(row, "trade_date", "Date", "date"))
        if not _fill_counts_for_session(iso, _fill_expiry_iso(row), session):
            continue
        parsed = parse_occ(_fill_field(row, "trade_symbol", "Symbol", default=""))
        if not parsed:
            continue
        try:
            qty = abs(float(_fill_field(row, "quantity", "Quantity", default=0) or 0))
            price = abs(float(_fill_field(row, "price", "Price", default=0) or 0))
            amount = float(_fill_field(row, "amount", "Amount", default=0) or 0)
            fee = abs(float(_fill_field(row, "fees", "fees_and_comm", "fee", default=0) or 0))
        except (TypeError, ValueError):
            continue
        net = _net_option_cash(amount, qty, price, fee)
        tenant = str(_fill_field(row, "tenant_id", default="") or "")
        account = str(_fill_field(row, "account", default="") or "")
        trade_symbol = str(_fill_field(row, "trade_symbol", default="") or "")
        key = (tenant, account, trade_symbol)
        # A posting-day open of this session's expiry is that session's
        # lot, not the next calendar day's.
        use_date = iso or session or ""
        if session and iso and iso != session:
            use_date = session
        groups.setdefault(key, []).append({
            "action": action,
            "quantity": qty,
            "price": price,
            "amount": net,
            "fees": fee,
            "trade_date": use_date,
            "trade_symbol": trade_symbol,
            "tenant_id": tenant,
            "account": account,
            "_parsed": parsed,
        })

    outcomes = []
    for (tenant, account, trade_symbol), raw in groups.items():
        parsed = raw[0]["_parsed"]
        opens = [t for t in raw if t["action"] in _LOT_OPEN_ACTIONS]
        if not opens:
            continue
        open_dates = [t["trade_date"] for t in opens if t["trade_date"]]
        open_date = min(open_dates) if open_dates else (session or "")
        if session and open_date != session:
            continue
        sto = sum(t["quantity"] for t in opens if "sell" in t["action"])
        bto = sum(t["quantity"] for t in opens if "buy" in t["action"])
        direction = "Sold" if sto >= bto else "Bought"
        cp = parsed.get("cp") or ""
        expiry = f"20{parsed['yy']}-{int(parsed['mm']):02d}-{int(parsed['dd']):02d}"
        has_close = any(t["action"] in _LOT_CLOSE_ACTIONS for t in raw)
        # Opening cash is not P&L while the contract is still open.
        # Same-session closes and same-day expiries can be rebuilt from
        # fills. A later expiry opened today stays on the mart mark
        # (or off the card until the first snapshot), not an Expired tile.
        if not has_close and expiry != (session or ""):
            continue
        symbol = _option_root_match_key(parsed["root"])
        fees_by_symbol[symbol] = round(
            fees_by_symbol.get(symbol, 0.0)
            + sum(float(t.get("fees") or 0) for t in raw),
            2,
        )
        qty_by_symbol[symbol] = round(
            qty_by_symbol.get(symbol, 0.0)
            + sum(float(t.get("quantity") or 0) for t in raw),
            4,
        )
        outcomes.append({
            "type": "option",
            "strategy": "Call Spread" if cp == "C" else "Put Spread",
            "trade_symbol": trade_symbol,
            "direction": direction,
            "close_type": "Closed" if has_close else "Expired",
            "open_date": open_date,
            "close_date": session or open_date,
            "quantity": sum(t["quantity"] for t in opens),
            "pnl": round(sum(t["amount"] for t in raw), 2),
            "tenant_id": tenant,
            "account": account,
            "option_expiry": expiry,
            "raw_trades": [
                {k: v for k, v in t.items() if k != "_parsed"} for t in raw
            ],
        })
    if not outcomes:
        return [], fees_by_symbol, qty_by_symbol

    tiles = []
    for row in group_vertical_spreads(outcomes):
        status = str(row.get("outcome") or row.get("close_type") or "")
        if status not in _LOT_DONE:
            continue
        if session and str(row.get("open_date") or "")[:10] != session:
            continue
        raw = row.get("raw_trades") or []
        if not any(_fill_action_text(t) in _LOT_OPEN_ACTIONS for t in raw):
            continue
        try:
            pnl = round(float(row.get("pnl") or 0), 2)
        except (TypeError, ValueError):
            continue
        if abs(pnl) < 0.01:
            continue
        legs = row.get("legs") or [row]
        detail_rows = []
        symbol = ""
        for leg in legs:
            parsed = parse_occ(leg.get("trade_symbol"))
            if not parsed:
                continue
            symbol = symbol or parsed["root"]
            detail_rows.append({
                "symbol": parsed["root"],
                "tenant_id": leg.get("tenant_id") or row.get("tenant_id"),
                "option_type": "C" if parsed.get("cp") == "C" else "P",
                "option_strike": parsed.get("strike"),
                "option_expiry": f"20{parsed['yy']}-{int(parsed['mm']):02d}-{int(parsed['dd']):02d}",
                "quantity": leg.get("quantity"),
                "direction": leg.get("direction"),
                "trade_symbol": leg.get("trade_symbol"),
            })
        if not symbol or not detail_rows:
            continue
        caption = _lot_status_caption(status, pnl)
        tiles.append({
            "symbol": symbol,
            "dollar_impact": pnl,
            "open_impact": 0.0,
            "closed_impact": pnl,
            "contract_detail": option_contract_detail(detail_rows),
            "option_caption": caption,
        })
    return tiles, fees_by_symbol, qty_by_symbol


def _dedupe_lot_fills(records):
    """Drop exact copies of one fill.

    ``DAY_TRADES_QUERY`` joins contract realized P&L onto each fill.
    Two contract rows for the same OCC (a second user_id, a second
    account) repeat every fill. The copies double the lot cash, the
    gap check rejects the swap, and the fused 30× tile stays. Two
    partials that differ in quantity, price, or amount stay. Two
    separate orders with the same quantity, price, and fees stay when
    their ``source_id`` values differ.
    """
    seen = set()
    unique = []
    for row in records:
        try:
            qty = round(abs(float(_fill_field(row, "quantity", "Quantity", default=0) or 0)), 4)
            price = round(abs(float(_fill_field(row, "price", "Price", default=0) or 0)), 4)
            amount = round(float(_fill_field(row, "amount", "Amount", default=0) or 0), 2)
            fee = round(abs(float(
                _fill_field(row, "fees", "fees_and_comm", "fee", default=0) or 0
            )), 2)
        except (TypeError, ValueError):
            unique.append(row)
            continue
        source_id = str(_fill_field(row, "source_id", default="") or "").strip()
        ident = (
            str(_fill_field(row, "tenant_id", default="") or ""),
            str(_fill_field(row, "account", default="") or ""),
            str(_fill_field(row, "trade_symbol", "Symbol", default="") or ""),
            _fill_action_text(row),
            _iso_day(_fill_field(row, "trade_date", "Date", "date")),
            qty, price, amount, fee,
            source_id,
        )
        # Join copies of one fill share a source_id (or are both blank)
        # and still collapse. Two orders with distinct ids stay.
        if ident in seen:
            continue
        seen.add(ident)
        unique.append(row)
    return unique


def _option_tile_gap(opt, lot_sum):
    """Distance from the lot cash to the closer mart dollar.

    ``closed_impact`` of 0 is a real number. Comparing only that value
    rejects a lot total that matches ``dollar_impact``. A settlement
    whose mart dollar is the width (not the opening credit) is far
    from both, so the fused tile stays.
    """
    values = []
    closed = opt.get("closed_impact")
    if closed is not None:
        values.append(float(closed or 0))
    dollar = opt.get("dollar_impact")
    if dollar is not None:
        values.append(float(dollar or 0))
    if not values:
        values.append(0.0)
    return min(abs(round(value, 2) - lot_sum) for value in values)


_INDEX_ROOT_PAIRS = (
    frozenset({"SPX", "SPXW"}),
    frozenset({"NDX", "NDXP"}),
    frozenset({"RUT", "RUTW"}),
)


def _uniq_join(values, limit=4):
    seen = []
    for raw in values:
        text = str(raw or "").strip()
        if not text or text in seen:
            continue
        seen.append(text)
    shown = seen[:limit]
    extra = len(seen) - len(shown)
    body = ",".join(shown) if shown else "—"
    if extra:
        body += f",+{extra}"
    return body


def _tenant_tail(tenant_id):
    text = str(tenant_id or "").strip()
    if ":" in text:
        text = text.split(":", 1)[1]
    if len(text) > 8:
        text = text[-8:]
    return f"••{text}" if text else ""


def _lot_fill_census(fills_df, anchor):
    """Fill count, dates, OCC roots, and account labels on this frame.

    ``fills`` is session option opens and closes over every row, so a
    frame dated the next day reads ``0/6`` instead of a silent zero.
    Roots come from the OCC symbol. Account text is the warehouse
    label plus the tenant id tail, which is the isolation key.
    """
    from app.option_formatting import parse_occ

    session = _iso_day(anchor) or ""
    if fills_df is None or getattr(fills_df, "empty", True):
        return {"fills": "0", "dates": "—", "roots": "—", "accounts": "—"}
    records = fills_df.to_dict(orient="records")
    dates = []
    roots = []
    accounts = []
    session_fills = 0
    for row in records:
        iso = _iso_day(_fill_field(row, "trade_date", "Date", "date"))
        if iso:
            dates.append(iso)
        raw_symbol = str(_fill_field(row, "trade_symbol", "Symbol", default="") or "")
        parsed = parse_occ(raw_symbol)
        if parsed and parsed.get("root"):
            roots.append(str(parsed["root"]).upper())
        elif raw_symbol.strip():
            roots.append(raw_symbol.split()[0][:12].upper())
        account = str(_fill_field(row, "account", default="") or "").strip()
        tenant = str(_fill_field(row, "tenant_id", default="") or "").strip()
        if _privacy_amounts():
            from app.privacy import shown_account
            masked = shown_account(account, tenant or None)
            if masked:
                accounts.append(str(masked))
        else:
            tail = _tenant_tail(tenant)
            if account and tail:
                accounts.append(f"{account} {tail}")
            elif account or tail:
                accounts.append(account or tail)
        if not _fill_counts_for_session(iso, _fill_expiry_iso(row), session):
            continue
        action = _fill_action_text(row)
        if action in _LOT_SKIP_ACTIONS or action not in (_LOT_OPEN_ACTIONS | _LOT_CLOSE_ACTIONS):
            continue
        session_fills += 1
    fills = (
        str(session_fills) if session_fills == len(records)
        else f"{session_fills}/{len(records)}"
    )
    return {
        "fills": fills,
        "dates": _uniq_join(sorted(set(dates)), limit=6),
        "roots": _uniq_join(roots, limit=6),
        "accounts": _uniq_join(accounts, limit=4),
    }


def _privacy_amounts() -> bool:
    """True when the signed-in viewer has privacy mode on."""
    try:
        from app.privacy import privacy_mode_on
        return bool(privacy_mode_on())
    except Exception:
        return False


def _fmt_lot_money(value):
    if _privacy_amounts():
        return "••••"
    if value is None:
        return "—"
    try:
        number = float(value)
    except (TypeError, ValueError):
        return "—"
    if number != number:
        return "—"
    return f"{number:.2f}"


def _lot_split_line(reason, census, lot_sum=None, gap=None, budget=None):
    """One visible line: reason, lot cash, gap, fee budget, fills."""
    census = census or {}
    return (
        f"{reason} "
        f"lot_sum={_fmt_lot_money(lot_sum)} "
        f"gap={_fmt_lot_money(gap)} "
        f"budget={_fmt_lot_money(budget)} "
        f"fills={census.get('fills', 0)} "
        f"dates={census.get('dates') or '—'} "
        f"roots={census.get('roots') or '—'} "
        f"accts={census.get('accounts') or '—'}"
    )


def _emit_lot_split(symbol, reason, detail):
    """Log a skipped split. A successful split is not a log line."""
    if reason == "split":
        return
    _lot_log.info(
        "lot_split symbol=%s reason=%s detail=%s",
        symbol, reason, detail,
    )


def _note_lot_split(opt, reason, detail, census=None,
                    lot_sum=None, gap=None, budget=None):
    """Stamp one tile and log when the split was skipped."""
    stamped = dict(opt)
    stamped["lot_split_reason"] = reason
    stamped["lot_split_detail"] = detail
    stamped["lot_split_line"] = _lot_split_line(
        reason, census, lot_sum=lot_sum, gap=gap, budget=budget,
    )
    _emit_lot_split(stamped.get("symbol"), reason, detail)
    return stamped


def _note_lot_tiles(lots, reason, detail, census=None,
                    lot_sum=None, gap=None, budget=None):
    line = _lot_split_line(
        reason, census, lot_sum=lot_sum, gap=gap, budget=budget,
    )
    stamped = []
    for tile in lots:
        row = dict(tile)
        row["lot_split_reason"] = reason
        row["lot_split_detail"] = detail
        row["lot_split_line"] = line
        stamped.append(row)
    if lots:
        _emit_lot_split(lots[0].get("symbol"), reason, detail)
    return stamped


def _roots_look_like_one_index(mart_symbol, lot_keys):
    mart = str(mart_symbol or "").strip().upper()
    for key in lot_keys:
        pair = frozenset({mart, str(key or "").strip().upper()})
        if pair in _INDEX_ROOT_PAIRS and len(pair) == 2:
            return True
    return False


def _lot_skip_diagnosis(fills_df, anchor):
    """Why the lot builder produced no tiles for this session."""
    session = _iso_day(anchor) or ""
    if fills_df is None or getattr(fills_df, "empty", True):
        return "no_fills", f"anchor={session or 'none'} fills=0"
    records = fills_df.to_dict(orient="records")
    dates = []
    for row in records:
        iso = _iso_day(_fill_field(row, "trade_date", "Date", "date"))
        if iso:
            dates.append(iso)
    shown = ",".join(sorted(set(dates))[:8])
    session_hits = 0
    for row in records:
        iso = _iso_day(_fill_field(row, "trade_date", "Date", "date"))
        if _fill_counts_for_session(iso, _fill_expiry_iso(row), session):
            session_hits += 1
    if session and dates and session_hits == 0:
        return (
            "no_session_fills",
            f"anchor={session} fill_dates={shown} rows={len(records)}",
        )
    from app.option_formatting import parse_occ

    parsed = 0
    for row in records:
        iso = _iso_day(_fill_field(row, "trade_date", "Date", "date"))
        if not _fill_counts_for_session(iso, _fill_expiry_iso(row), session):
            continue
        action = _fill_action_text(row)
        if action in _LOT_SKIP_ACTIONS or action not in (_LOT_OPEN_ACTIONS | _LOT_CLOSE_ACTIONS):
            continue
        if parse_occ(_fill_field(row, "trade_symbol", "Symbol", default="")):
            parsed += 1
    if parsed == 0:
        return (
            "unparsed_symbol",
            f"anchor={session or 'none'} rows={len(records)} fill_dates={shown}",
        )
    return (
        "no_lots",
        f"anchor={session or 'none'} parsed={parsed} rows={len(records)}",
    )


# SPXW's broker fee is $1.222 a contract. $1.50 leaves that gap inside
# the budget and still rejects Oct 1's $5,000 settlement width.
_IMPLIED_FEE_PER_CONTRACT = 1.50


def _closer_mart_value(opt, lot_sum):
    """The mart dollar the lot total is closest to."""
    values = []
    if opt.get("closed_impact") is not None:
        values.append(float(opt.get("closed_impact") or 0))
    if opt.get("dollar_impact") is not None:
        values.append(float(opt.get("dollar_impact") or 0))
    if not values:
        values.append(0.0)
    return min(values, key=lambda value: abs(round(value, 2) - lot_sum))


def _gross_fee_rates(options, tiles, fees_by_symbol, qty_by_symbol):
    """Per-contract rate when the premium is gross and fees are blank.

    The lot cash is then the gross credit. The mart dollar is the net.
    The difference is the commission. Applying it per contract-fill
    (not as a wider accept of the gross tiles) keeps $902.24 and $975.56.
    """
    grouped = {}
    for tile in tiles or []:
        grouped.setdefault(_option_root_match_key(tile["symbol"]), []).append(tile)
    rates = {}
    for opt in options or []:
        symbol = _option_root_match_key(opt.get("symbol"))
        lots = grouped.get(symbol)
        if not lots or symbol in rates:
            continue
        lot_sum = round(sum(t["dollar_impact"] for t in lots), 2)
        gap = _option_tile_gap(opt, lot_sum)
        budget = float(fees_by_symbol.get(symbol) or 0)
        if budget >= 0.05 or gap <= max(1.0, budget + 1.0):
            continue
        qty = float(qty_by_symbol.get(symbol) or 0)
        if qty <= 0 or gap > _IMPLIED_FEE_PER_CONTRACT * qty + 1.0:
            continue
        target = _closer_mart_value(opt, lot_sum)
        if lot_sum <= target + 0.05:
            continue
        rates[symbol] = (lot_sum - target) / qty
    return rates


def _with_implied_option_fees(fills_df, rates):
    """Copy fills, setting a blank fee to ``rate × contracts``."""
    from app.option_formatting import parse_occ

    records = fills_df.to_dict(orient="records")
    for row in records:
        parsed = parse_occ(_fill_field(row, "trade_symbol", "Symbol", default=""))
        if not parsed:
            continue
        rate = rates.get(_option_root_match_key(parsed["root"]))
        if not rate:
            continue
        try:
            fee = abs(float(_fill_field(row, "fees", "fees_and_comm", "fee", default=0) or 0))
            qty = abs(float(_fill_field(row, "quantity", "Quantity", default=0) or 0))
        except (TypeError, ValueError):
            continue
        if fee >= 0.005 or qty <= 0:
            continue
        row["fees"] = round(rate * qty, 2)
    return pd.DataFrame(records)


def _fill_match_root(row) -> str:
    """OCC root for one fill, with SPX/NDX/RUT folded onto the weekly root."""
    from app.option_formatting import parse_occ

    parsed = parse_occ(_fill_field(row, "trade_symbol", "Symbol", default=""))
    if not parsed:
        return ""
    return _option_root_match_key(parsed["root"])


def _fills_for_root(fills_df, root):
    """Fills whose OCC root is this tile. Other symbols stay out.

    ``DAY_TRADES_QUERY`` orders by underlying, so ASTS and BE are built
    before SPXW. Pairing by contract count then nearest strike was
    handing SPXW's 20-lot and 10-lot longs to those earlier shorts.
    The SPXW tile then summed only the short legs (``lot_sum=10780.90``)
    and the gap was the missing long (``8903.10``).
    """
    if fills_df is None or getattr(fills_df, "empty", True):
        return fills_df
    want = _option_root_match_key(root)
    records = [
        row for row in fills_df.to_dict(orient="records")
        if _fill_match_root(row) == want
    ]
    if not records:
        return pd.DataFrame(columns=list(getattr(fills_df, "columns", [])))
    return pd.DataFrame(records)


def _ordered_lot_roots(options, fills_df):
    roots = []
    for opt in options or []:
        key = _option_root_match_key(opt.get("symbol"))
        if key and key not in roots:
            roots.append(key)
    if fills_df is not None and not getattr(fills_df, "empty", True):
        for row in fills_df.to_dict(orient="records"):
            key = _fill_match_root(row)
            if key and key not in roots:
                roots.append(key)
    return roots


def _built_lots_for_root(marts, scoped, anchor):
    """Lot tiles from this root's fills only. Cash is premiums minus fees."""
    census = _lot_fill_census(scoped, anchor)
    tiles, fees_by_symbol, qty_by_symbol = _same_day_option_lot_tiles(
        scoped, anchor,
    )
    if tiles:
        rates = _gross_fee_rates(marts, tiles, fees_by_symbol, qty_by_symbol)
        if rates:
            tiles, fees_by_symbol, qty_by_symbol = _same_day_option_lot_tiles(
                _with_implied_option_fees(scoped, rates), anchor,
            )
    return tiles, fees_by_symbol, census


def _apply_same_day_option_lots(options, fills_df, anchor):
    """Replace a fused symbol tile with one tile per same-day lot.

    The swap is kept when the lot cash matches the mart dollar, or
    differs from it only by the broker fees on those fills. A gross
    premium with an empty fees column is netted at the implied
    per-contract rate when that gap is within $1.50 a contract-fill.
    A settlement estimate (credit versus width) stays on the mart tile.

    Fills are scoped to the tile's root before the spread is paired, so
    another symbol's same-day calls cannot take a leg. Lot P&L is the
    net cash of those fills, including a non-zero expiry credit. The
    contract's fused ``realized_pnl`` is not used.

    Every option tile is stamped with ``lot_split_reason`` (``split``,
    ``no_fills``, ``no_session_fills``, ``unparsed_symbol``, ``no_lots``,
    ``root_mismatch``, ``total_mismatch``) and ``lot_split_line``. The
    line is the owner-visible diagnostic for ``?debug=lots``.
    """
    options = list(options or [])
    roots = _ordered_lot_roots(options, fills_df)
    if not roots:
        census = _lot_fill_census(fills_df, anchor)
        reason, detail = _lot_skip_diagnosis(fills_df, anchor)
        stamped = [
            _note_lot_split(opt, reason, detail, census) for opt in options
        ]
        impact = round(sum(float(o.get("dollar_impact") or 0) for o in stamped), 2)
        return stamped, impact, None

    built = {}
    for root in roots:
        marts = [
            opt for opt in options
            if _option_root_match_key(opt.get("symbol")) == root
        ]
        scoped = _fills_for_root(fills_df, root)
        tiles, fees_by_symbol, census = _built_lots_for_root(marts, scoped, anchor)
        built[root] = {
            "marts": marts,
            "tiles": tiles,
            "fees": fees_by_symbol,
            "census": census,
            "scoped": scoped,
        }

    kept = []
    used = set()
    produced = [root for root, row in built.items() if row["tiles"]]
    for root, row in built.items():
        tiles = row["tiles"]
        census = row["census"]
        fees_by_symbol = row["fees"]
        if not tiles:
            if not row["marts"]:
                continue
            frame = row["scoped"]
            if frame is None or getattr(frame, "empty", True):
                frame = fills_df
            if produced:
                lot_keys = ",".join(sorted(produced))
                for opt in row["marts"]:
                    if _roots_look_like_one_index(opt.get("symbol"), produced):
                        reason = "root_mismatch"
                    else:
                        reason = "no_lots"
                    kept.append(_note_lot_split(
                        opt, reason,
                        f"mart={opt.get('symbol')} lot_roots={lot_keys}",
                        census,
                    ))
                continue
            reason, detail = _lot_skip_diagnosis(frame, anchor)
            kept.extend(
                _note_lot_split(opt, reason, detail, census)
                for opt in row["marts"]
            )
            continue
        grouped = {}
        for tile in tiles:
            grouped.setdefault(
                _option_root_match_key(tile["symbol"]), [],
            ).append(tile)
        root_used = False
        for opt in row["marts"]:
            symbol = _option_root_match_key(opt.get("symbol"))
            lots = grouped.get(symbol)
            if not lots:
                lot_keys = ",".join(sorted(grouped))
                if _roots_look_like_one_index(opt.get("symbol"), grouped):
                    reason = "root_mismatch"
                else:
                    reason = "no_lots"
                kept.append(_note_lot_split(
                    opt, reason,
                    f"mart={opt.get('symbol')} lot_roots={lot_keys}",
                    census,
                ))
                continue
            if symbol in used:
                _lot_log.info(
                    "lot_split symbol=%s reason=already_split detail=dropped duplicate mart row",
                    opt.get("symbol"),
                )
                continue
            used.add(symbol)
            root_used = True
            lot_sum = round(sum(t["dollar_impact"] for t in lots), 2)
            gap = _option_tile_gap(opt, lot_sum)
            budget = float(fees_by_symbol.get(symbol) or 0)
            closed = opt.get("closed_impact")
            dollar = opt.get("dollar_impact")
            open_i = opt.get("open_impact")
            open_v = float(open_i or 0) if open_i is not None else 0.0
            if dollar is not None:
                mart_total = float(dollar or 0)
            elif closed is not None:
                mart_total = float(closed or 0) + open_v
            else:
                mart_total = lot_sum + open_v
            # Lot cash sometimes matches the mart's full day move and
            # sometimes only its closed component. Keep the separate open
            # mark only when adding it makes the replacement reconcile
            # more closely to the original total. Otherwise the open
            # mark is already inside the lot tiles and would be counted
            # twice (Oct 2 SPXW: $1,877.80 shown as $1,902.80).
            keep_open = (
                abs(open_v) >= 0.5
                and abs(mart_total - (lot_sum + open_v))
                < abs(mart_total - lot_sum)
            )
            detail = (
                f"lot_sum={lot_sum:.2f} gap={gap:.2f} budget={budget:.2f} "
                f"dollar={dollar} closed={closed} lots={len(lots)} "
                f"open_kept={keep_open} "
                f"anchor={_iso_day(anchor) or 'none'}"
            )
            if gap > max(1.0, budget + 1.0):
                kept.append(_note_lot_split(
                    opt, "total_mismatch", detail, census, lot_sum, gap, budget,
                ))
                continue
            if keep_open:
                kept.append(_note_lot_split({
                    **opt,
                    "dollar_impact": round(open_v, 2),
                    "closed_impact": 0.0,
                    "option_caption": option_mover_caption(open_v, 0),
                }, "split", f"open mark kept {detail}", census, lot_sum, gap, budget))
            kept.extend(_note_lot_tiles(
                lots, "split", detail, census, lot_sum, gap, budget,
            ))
        if not root_used:
            for symbol, lots in grouped.items():
                if symbol in used:
                    continue
                used.add(symbol)
                kept.extend(_note_lot_tiles(
                    lots, "split", f"no mart row for {symbol}", census,
                ))
    kept.sort(key=lambda o: abs(float(o.get("dollar_impact") or 0)), reverse=True)
    impact = round(sum(float(o.get("dollar_impact") or 0) for o in kept), 2)
    lot_as_of = _iso_day(anchor)
    if not lot_as_of and fills_df is not None and not getattr(fills_df, "empty", True):
        dates = [
            _iso_day(v) for v in fills_df.get("trade_date", [])
        ] if "trade_date" in getattr(fills_df, "columns", []) else []
        dates = [d for d in dates if d]
        lot_as_of = max(dates) if dates else None
    return kept, impact, lot_as_of


def _build_after_hours_movers(ah_df):
    """After-hours moves: broker mark (as of last sync) vs today's close.

    Reporting is close-based (the close is the price the trader decided on
    during the day); this section surfaces the after-hours drift separately
    so it informs without polluting the core numbers. Returns at most 8
    winners and 8 losers by absolute $ impact, plus the broker snapshot date
    ("as of last broker sync"). Empty until today's official close publishes.
    """
    empty = {"winners": [], "losers": [], "total_impact": 0.0, "as_of": None}
    if ah_df is None or ah_df.empty:
        return empty
    df = ah_df.copy()
    for col in ["shares", "broker_mark", "today_close", "price_change",
                "price_change_pct", "dollar_impact"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)

    total_impact = float(df["dollar_impact"].sum()) if "dollar_impact" in df.columns else 0.0
    items = []
    as_of = None
    for _, r in df.iterrows():
        sd = r.get("snapshot_date")
        if as_of is None and sd is not None:
            as_of = sd.isoformat() if hasattr(sd, "isoformat") else str(sd)[:10]
        items.append({
            "symbol": str(r.get("symbol") or ""),
            "shares": float(r.get("shares") or 0),
            "broker_mark": round(float(r.get("broker_mark") or 0), 2),
            "today_close": round(float(r.get("today_close") or 0), 2),
            "price_change": round(float(r.get("price_change") or 0), 2),
            "price_change_pct": round(float(r.get("price_change_pct") or 0), 2),
            "dollar_impact": round(float(r.get("dollar_impact") or 0), 2),
        })

    # Only surface meaningful drift (broker mark genuinely differs from close).
    items = [i for i in items if abs(i["dollar_impact"]) >= 0.01]
    winners = sorted([i for i in items if i["dollar_impact"] > 0],
                     key=lambda x: x["dollar_impact"], reverse=True)[:8]
    losers = sorted([i for i in items if i["dollar_impact"] < 0],
                    key=lambda x: x["dollar_impact"])[:8]
    if not winners and not losers:
        return {**empty, "as_of": as_of}
    return {
        "winners": winners,
        "losers": losers,
        "total_impact": round(total_impact, 2),
        "as_of": as_of,
    }


def _next_ex_div_on_or_after(last, spacing, today):
    """Advance ``last + n*spacing`` until the date is on or after ``today``.

    Monthly payers (JEPI/JEPQ) drop out of the watch list when the price
    feed misses the latest ex-div: a single last+median step lands in the
    past and Python used to discard the row. Rolling forward keeps the
    sibling on the same ~30d cadence instead of hiding it.
    """
    if last is None or today is None:
        return None
    try:
        spacing_i = int(spacing or 91) or 91
    except (TypeError, ValueError):
        spacing_i = 91
    if spacing_i < 1:
        spacing_i = 91
    if last >= today:
        return last
    days = (today - last).days
    periods = max(1, int(math.ceil(days / spacing_i)))
    return last + timedelta(days=periods * spacing_i)


def _build_upcoming_dividends(div_df, today=None, calendar_df=None):
    """Next ex-div dates for held dividend-paying symbols.

    Prefer a real yfinance calendar date (``calendar_df``) when it is
    on or after ``today``. Fall back to the last+median cadence
    heuristic — including rolling a stale last event forward — when
    the calendar is missing or already in the past.

    ``today`` is the user's profile-timezone date; the day count is computed
    here (not in SQL) because BigQuery's CURRENT_DATE() is UTC and the frame
    may be served from the query cache a day later.
    """
    today = today or date.today()
    calendar = {}
    if calendar_df is not None and not calendar_df.empty:
        for _, cr in calendar_df.iterrows():
            sym = str(cr.get("symbol") or "").strip().upper()
            raw = cr.get("next_ex_div_date")
            cal_d = raw.date() if hasattr(raw, "date") and not isinstance(raw, date) else raw
            if sym and cal_d is not None:
                calendar[sym] = cal_d

    if (div_df is None or div_df.empty) and not calendar:
        return []

    rows_in = []
    seen = set()
    if div_df is not None and not div_df.empty:
        for _, r in div_df.iterrows():
            rows_in.append(r)
            seen.add(str(r.get("symbol") or "").strip().upper())
    # Calendar-only symbols (heuristic query dropped them) still show.
    if calendar_df is not None and not calendar_df.empty:
        for _, cr in calendar_df.iterrows():
            sym = str(cr.get("symbol") or "").strip().upper()
            if sym and sym not in seen:
                rows_in.append(cr)
                seen.add(sym)

    out = []
    for r in rows_in:
        symbol = str(r.get("symbol") or "").strip()
        proj = r.get("projected_next_ex_div_date")
        last = r.get("last_ex_div_date")
        proj_date = proj.date() if hasattr(proj, "date") and not isinstance(proj, date) else proj
        last_date = last.date() if hasattr(last, "date") and not isinstance(last, date) else last
        spacing = r.get("median_spacing_days")
        source = "heuristic"
        cal_date = calendar.get(symbol.upper())
        if cal_date is not None and cal_date >= today:
            proj_date = cal_date
            source = "calendar"
        elif proj_date is None or proj_date < today:
            rolled = _next_ex_div_on_or_after(last_date or proj_date, spacing, today)
            if rolled is not None:
                proj_date = rolled
        if proj_date is None:
            continue
        try:
            d_until = (proj_date - today).days
        except TypeError:
            continue
        if d_until < 0 or d_until > 31:
            continue
        proj_s = (
            proj_date.isoformat() if hasattr(proj_date, "isoformat") and not isinstance(proj_date, str)
            else str(proj_date)[:10] if proj_date is not None else None
        )
        last_s = (
            last.isoformat() if hasattr(last, "isoformat") and not isinstance(last, str)
            else str(last)[:10] if last is not None else None
        )
        last_amount = float(r.get("last_amount_per_share") or 0)
        # Shares currently held (summed across this user's own accounts —
        # see the SQL comment in UPCOMING_DIVIDENDS_QUERY). Estimated
        # income is last-per-share × shares held: a projection off the
        # MOST RECENT declared amount, not a guarantee (issuers change
        # payouts) — labeled "est." in the UI for that reason. Zero when
        # either side is missing (calendar-only rows have no cadence
        # history yet, so no last_amount_per_share to project from).
        # Defense in depth for directly supplied/stale frames: short shares
        # are a dividend liability, never positive estimated income.
        shares_held = max(float(r.get("shares_held") or 0), 0.0)
        est_income = round(last_amount * shares_held, 2) if last_amount and shares_held else 0.0
        out.append({
            "symbol": symbol,
            "company": str(r.get("long_name") or "") or None,
            "sector": str(r.get("sector") or "") if r.get("sector") not in (None, "Unknown") else "",
            "subsector": str(r.get("subsector") or "") if r.get("subsector") not in (None, "Unknown") else "",
            "projected_date": proj_s,
            "last_ex_div_date": last_s,
            "last_amount_per_share": last_amount,
            "shares_held": shares_held,
            "est_income": est_income,
            "days_until": d_until,
            "median_spacing_days": int(r.get("median_spacing_days") or 0) or None,
            "source": source,
        })
    out.sort(key=lambda x: x.get("days_until") if x.get("days_until") is not None else 999)
    return out


# Warehouse trade_symbol is compact (SPXW261230C07650000). Schwab CSV
# pads the root (SPXW  261230C07650000). Whitespace is optional. The
# YYMMDD+C/P+strike tail is fixed width, so the root is whatever sits
# in front of it — letters, and digits when a root has them.
_OSI_RE = __import__("re").compile(
    r"^(?P<root>[A-Z][A-Z0-9]*)\s*(?P<y>\d{2})(?P<m>\d{2})(?P<d>\d{2})(?P<cp>[CP])(?P<strike>\d{8})$"
)


def _format_trade_contract(trade_symbol, symbol, anchor=None):
    """Human label for a trade group's ``trade_symbol``.

    Option contracts arrive as OSI-ish strings ("ASTS  260605C00102000")
    → "ASTS Jun 5 $102 Call". An expiry outside ``anchor``'s year keeps
    the year ("ASTS Jun 5, 2027 $102 Call"). Equity sessions arrive as
    "<SYM>_session_N" → just the underlying symbol. Anything we can't
    parse falls back to the raw trade_symbol so we never render an empty cell.
    """
    ts = (str(trade_symbol or "")).strip()
    if not ts:
        return str(symbol or "")
    compact = " ".join(ts.split())
    parsed = _parse_occ(ts)
    if parsed:
        exp_s = _session_date_label(parsed["expiry"], "short", anchor)
        strike_s = f"${parsed['strike']:,.2f}".rstrip("0").rstrip(".")
        kind = parsed["option_type"]
        parts = [parsed["root"]]
        if exp_s:
            parts.append(exp_s)
        parts.append(strike_s)
        parts.append(kind)
        return " ".join(parts)
    if ts.endswith(tuple(f"_session_{i}" for i in range(0, 10))) or "_session_" in ts:
        return str(symbol or ts.split("_session_")[0])
    return compact


def _parse_occ(trade_symbol):
    """OSI core → {root, option_type, strike, expiry, cp} or None.

    Accepts the compact warehouse form and the padded Schwab form.
    """
    ts = " ".join(str(trade_symbol or "").upper().split())
    m = _OSI_RE.match(ts)
    if not m:
        m = _OSI_RE.match(ts.replace(" ", ""))
    if not m:
        return None
    try:
        exp = date(2000 + int(m.group("y")), int(m.group("m")), int(m.group("d")))
    except ValueError:
        return None
    return {
        "root": m.group("root"),
        "cp": m.group("cp"),
        "option_type": "Call" if m.group("cp") == "C" else "Put",
        "strike": int(m.group("strike")) / 1000.0,
        "expiry": exp,
    }


def _close_is_settlement_not_trade(row) -> bool:
    """A cash settlement or expiry is not the closing leg of a roll.

    Schwab posts the Oct 1 SPXW settlement on Oct 2. Paired with that
    day's new short, it read as a roll from 7650 to 7730. A roll is a
    trade that closes one contract and opens another.
    """
    action = str((row or {}).get("action") or "")
    if action in (
        "option_expired", "option_assigned", "option_exercised",
        "option_settled_est",
    ):
        return True
    desc = str((row or {}).get("description") or "").lower()
    if "as of" in desc or "cash settlement" in desc or "settled at expiry" in desc:
        return True
    occ = _parse_occ((row or {}).get("trade_symbol"))
    trade_date = (row or {}).get("trade_date")
    if hasattr(trade_date, "date") and not isinstance(trade_date, date):
        try:
            trade_date = trade_date.date()
        except Exception:
            trade_date = None
    if occ and isinstance(trade_date, date) and occ["expiry"] < trade_date:
        return True
    return False


def _same_abs_qty(left, right):
    """True when two fill quantities are the same contract or share count."""
    try:
        left_qty = abs(float(left))
        right_qty = abs(float(right))
    except (TypeError, ValueError):
        return False
    if left_qty != left_qty or right_qty != right_qty:
        return False
    return abs(left_qty - right_qty) <= 1e-6


def _group_day_rolls(trade_rows, anchor=None):
    """Collapse same-day close+open of the same option type into one roll.

    Income traders (the Daily Review audience) read a BTC + STO of JPM
    as one reposition, not two unrelated fills. A short roll "meets the
    roll" when it is a credit (or flat) OR the strike moves in the
    covered direction — calls up, puts down. Unpaired fills pass through
    in their original order.
    """
    if not trade_rows:
        return trade_rows
    # A contract opened on its expiry date is a scalp. Closing it and
    # opening the next session's 0DTE is not a roll.
    same_day_symbols = set()
    for row in trade_rows:
        if str(row.get("action") or "") not in (
            "option_sell_to_open", "option_buy_to_open",
        ):
            continue
        occ = _parse_occ(row.get("trade_symbol"))
        trade_date = row.get("trade_date") or anchor
        if hasattr(trade_date, "date") and not isinstance(trade_date, date):
            try:
                trade_date = trade_date.date()
            except Exception:
                trade_date = None
        if occ and isinstance(trade_date, date) and occ["expiry"] == trade_date:
            same_day_symbols.add(str(row.get("trade_symbol") or ""))
    # Pair regardless of fill order (STO then BTC is still a roll).
    close_open = {
        "option_buy_to_close": ("option_sell_to_open", True),
        "option_sell_to_close": ("option_buy_to_open", False),
    }
    open_close = {v[0]: (k, v[1]) for k, v in close_open.items()}

    def _pair_info(row, cand):
        action = row.get("action")
        if action in close_open:
            pair_action, short_side = close_open[action]
            if cand.get("action") != pair_action:
                return None
            closing = row
        elif action in open_close:
            pair_action, short_side = open_close[action]
            if cand.get("action") != pair_action:
                return None
            closing = cand
        else:
            return None
        if _close_is_settlement_not_trade(closing):
            return None
        if (cand.get("symbol") or "").upper() != (row.get("symbol") or "").upper():
            return None
        ta = str(row.get("tenant_id") or "").strip()
        tb = str(cand.get("tenant_id") or "").strip()
        if ta and tb:
            if ta != tb:
                return None
        elif (cand.get("account") or "") != (row.get("account") or ""):
            return None
        occ = _parse_occ(row.get("trade_symbol"))
        other_occ = _parse_occ(cand.get("trade_symbol"))
        if not occ or not other_occ or other_occ["option_type"] != occ["option_type"]:
            return None
        if (
            str(row.get("trade_symbol") or "") in same_day_symbols
            or str(cand.get("trade_symbol") or "") in same_day_symbols
        ):
            return None
        if not _same_abs_qty(row.get("quantity"), cand.get("quantity")):
            return None
        if other_occ["strike"] == occ["strike"] and other_occ["expiry"] == occ["expiry"]:
            return None
        return short_side

    # The source has a session date, not a reliable order id. If several
    # closes can pair with several opens, choosing the first row fabricates
    # strike transitions and per-roll cash. Only reciprocal one-to-one
    # candidates are safe to collapse.
    candidates = {i: set() for i in range(len(trade_rows))}
    for i, row in enumerate(trade_rows):
        for j in range(i + 1, len(trade_rows)):
            if _pair_info(row, trade_rows[j]) is None:
                continue
            candidates[i].add(j)
            candidates[j].add(i)

    used = set()
    out = []
    for i, row in enumerate(trade_rows):
        if i in used:
            continue
        action = row.get("action")
        if action not in close_open and action not in open_close:
            out.append(row)
            continue
        matches = candidates.get(i) or set()
        if len(matches) != 1:
            out.append(row)
            continue
        match_idx = next(iter(matches))
        if match_idx in used or candidates.get(match_idx) != {i}:
            out.append(row)
            continue
        other = trade_rows[match_idx]
        short_side = _pair_info(row, other)
        if short_side is None:
            out.append(row)
            continue
        used.add(match_idx)
        if action in close_open:
            opened = other
            closed = row
        else:
            opened = row
            closed = other
        occ = _parse_occ(closed.get("trade_symbol"))
        row = closed  # labels / amounts read from the close below
        o_occ = _parse_occ(opened.get("trade_symbol"))
        cash_net = float(row.get("cash_amount") or 0) + float(opened.get("cash_amount") or 0)
        net = _finite_or_none(closed.get("realized_pnl"))
        if o_occ["strike"] > occ["strike"]:
            strike_dir = "up"
        elif o_occ["strike"] < occ["strike"]:
            strike_dir = "down"
        else:
            strike_dir = "same"
        if o_occ["expiry"] > occ["expiry"]:
            expiry_dir = "out"
        elif o_occ["expiry"] < occ["expiry"]:
            expiry_dir = "in"
        else:
            expiry_dir = "same"
        success_bits = []
        if cash_net >= -0.005:
            success_bits.append("credit")
        if short_side and occ["option_type"] == "Call" and strike_dir == "up":
            success_bits.append("strike")
        if short_side and occ["option_type"] == "Put" and strike_dir == "down":
            success_bits.append("strike")
        roll_qty = closed.get("quantity")
        if roll_qty is None:
            roll_qty = opened.get("quantity")
        out.append({
            "kind": "roll",
            "is_roll": True,
            "verb": "Rolled",
            "verb_short": "Roll",
            "action": "option_roll",
            "symbol": row.get("symbol") or "",
            "trade_symbol": "",
            "description": "",
            "quantity": roll_qty,
            "price": None,
            "amount": None if net is None else round(net, 2),
            "cash_amount": round(cash_net, 2),
            "realized_pnl": None if net is None else round(net, 2),
            "tenant_id": row.get("tenant_id") or opened.get("tenant_id") or "",
            "account": row.get("account") or "",
            "is_option": True,
            "short_side": short_side,
            "option_type": occ["option_type"],
            "close_label": _format_trade_contract(
                row.get("trade_symbol"), row.get("symbol"), anchor,
            ),
            "open_label": _format_trade_contract(
                opened.get("trade_symbol"), opened.get("symbol"), anchor,
            ),
            "strike_dir": strike_dir,
            "expiry_dir": expiry_dir,
            "successful": bool(success_bits) if short_side else None,
            "success_bits": success_bits,
            "leg_open_date": row.get("leg_open_date") or opened.get("leg_open_date"),
            "trade_date": row.get("trade_date") or opened.get("trade_date"),
        })
    return out


def _same_day_contract_key(row):
    """Tenant + underlying + OCC identity, or None if not a parseable option."""
    occ = _parse_occ(row.get("trade_symbol"))
    if not occ:
        return None
    tid = str(row.get("tenant_id") or "").strip()
    scope = ("t", tid) if tid else ("a", str(row.get("account") or ""))
    return (
        scope,
        (row.get("symbol") or "").upper(),
        occ["option_type"],
        occ["strike"],
        occ["expiry"],
    )


_OPEN_OPTION_ACTIONS = frozenset({
    "option_sell_to_open", "option_buy_to_open",
})


_CLOSE_OPTION_ACTIONS = frozenset({
    "option_buy_to_close", "option_sell_to_close",
})


def _contract_day_counts(trade_rows):
    """Open, close, and settlement counts per same-day contract."""
    counts = {}
    for row in trade_rows:
        key = _same_day_contract_key(row)
        if not key:
            continue
        slot = counts.setdefault(key, {"open": 0, "close": 0, "settle": 0})
        action = row.get("action")
        if action in _OPEN_OPTION_ACTIONS:
            slot["open"] += 1
        elif action in _CLOSE_OPTION_ACTIONS:
            slot["close"] += 1
        elif action in _SETTLEMENT_ACTIONS:
            slot["settle"] += 1
    return counts


def _group_day_open_and_settle(trade_rows):
    """Same-day open + expiry/assignment/exercise of one contract → one row.

    A Friday 0DTE covered call is one event (wrote it, it expired), not
    Sold-to-open then a second Expired line. Merge only when that contract
    has exactly one open and one settlement that day and no close. A
    reopen after a close stays its own open, so the expiry cannot attach
    to the wrong round. Rolls already grouped different-strike pairs;
    this catches the same-OCC remainder.
    """
    if not trade_rows:
        return trade_rows
    settle = _SETTLEMENT_ACTIONS
    day_counts = _contract_day_counts(trade_rows)
    used = set()
    out = []
    for i, row in enumerate(trade_rows):
        if i in used:
            continue
        action = row.get("action")
        if action in _OPEN_OPTION_ACTIONS:
            want = settle
        elif action in settle:
            want = _OPEN_OPTION_ACTIONS
        else:
            out.append(row)
            continue
        key = _same_day_contract_key(row)
        if not key:
            out.append(row)
            continue
        counts = day_counts.get(key) or {}
        if not (
            counts.get("open") == 1
            and counts.get("settle") == 1
            and counts.get("close") == 0
        ):
            out.append(row)
            continue
        match_idx = None
        for j in range(i + 1, len(trade_rows)):
            if j in used:
                continue
            cand = trade_rows[j]
            if cand.get("action") not in want:
                continue
            if _same_day_contract_key(cand) != key:
                continue
            if not _same_abs_qty(row.get("quantity"), cand.get("quantity")):
                # Opening 2 and expiring 1 is not one finished contract.
                continue
            match_idx = j
            break
        if match_idx is None:
            out.append(row)
            continue
        other = trade_rows[match_idx]
        used.add(match_idx)
        opened = row if action in _OPEN_OPTION_ACTIONS else other
        closed = other if action in _OPEN_OPTION_ACTIONS else row
        merged = dict(closed)
        # Settlement is not a fill price. Copying the open premium onto an
        # Expired / Assigned / Exercised row showed "@ $x.xx" on a contract
        # that had already finished.
        merged["price"] = None
        if merged.get("quantity") is None:
            merged["quantity"] = opened.get("quantity")
        merged["cash_amount"] = round(
            float(opened.get("cash_amount") or 0)
            + float(closed.get("cash_amount") or 0),
            2,
        )
        if not merged.get("leg_open_date"):
            merged["leg_open_date"] = opened.get("leg_open_date")
        # The settlement row copies the close, which has no side. The open
        # is the side, so a later spread pair can tell short from long.
        side = _option_fill_side(opened)
        if side == "short":
            merged["direction"] = "Sold"
        elif side == "long":
            merged["direction"] = "Bought"
        out.append(merged)
    return out


def _option_fill_side(row):
    """``short`` / ``long`` from warehouse direction, else the fill action.

    Settlement-only rows with no direction stay blank. Guessing short vs
    long would pair the wrong strikes.
    """
    direction = str((row or {}).get("direction") or "").strip()
    if direction == "Sold":
        return "short"
    if direction == "Bought":
        return "long"
    action = str((row or {}).get("action") or "")
    if action in ("option_sell_to_open", "option_buy_to_close"):
        return "short"
    if action in ("option_buy_to_open", "option_sell_to_close"):
        return "long"
    return ""


def _option_fill_phase(row):
    action = str((row or {}).get("action") or "")
    if action in _OPEN_OPTION_ACTIONS:
        return "open"
    if action in ("option_buy_to_close", "option_sell_to_close"):
        return "close"
    if action in _SETTLEMENT_ACTIONS:
        return "settle"
    return ""


def _occ_identity(trade_symbol):
    """OSI core plus root and C/P, or None."""
    parsed = _parse_occ(trade_symbol)
    if not parsed:
        return None
    return dict(parsed)


def _spread_leg_meta(row):
    """Pairing key for one vertical leg, or None when it cannot join a spread."""
    if not row or row.get("is_roll"):
        return None
    phase = _option_fill_phase(row)
    side = _option_fill_side(row)
    ident = _occ_identity(row.get("trade_symbol"))
    if not phase or not side or not ident:
        return None
    try:
        qty = abs(float(row.get("quantity")))
    except (TypeError, ValueError):
        return None
    if qty != qty or qty < 1e-6:
        return None
    tid = str(row.get("tenant_id") or "").strip()
    scope = ("t", tid) if tid else ("a", str(row.get("account") or ""))
    strategy = str(row.get("strategy") or "").strip()
    return {
        "side": side,
        "qty": qty,
        "strike": ident["strike"],
        "cp": ident["cp"],
        "expiry": ident["expiry"],
        "root": ident["root"],
        "strategy": strategy,
        "key": (
            scope,
            _option_root_match_key(ident["root"]),
            ident["cp"],
            ident["expiry"],
            phase,
        ),
    }


# Strategy-table labels that are one contract, not a vertical. A short
# call and a long call five points apart stay two scalps when the
# classification already named them that way.
_SINGLE_LEG_STRATEGIES = frozenset({
    "Long Call", "Long Put", "Naked Call", "Cash-Secured Put",
    "Covered Call", "Partially Covered Call", "Protective Put",
    "Poor Man Covered Call", "Poor Man's Covered Call",
})


def _spread_legs_may_pair(left, right):
    """False when classification already marked either leg as single-leg.

    A live fill the warehouse has not classified yet has a blank
    strategy. That blank may still pair with another blank or with a
    spread label, using the same strike and size rules. It may not pair
    with a leg the strategy table already called Long Call, Naked Call,
    or another single-leg trade.
    """
    for meta in (left, right):
        if (meta or {}).get("strategy") in _SINGLE_LEG_STRATEGIES:
            return False
    return True


def _spread_pair_cash(row, side):
    """Cash used to break a strike tie. Opens use fill cash; closes use realized."""
    realized = _finite_or_none((row or {}).get("realized_pnl"))
    cash = float((row or {}).get("cash_amount") or 0)
    figure = realized if realized is not None else cash
    if side == "short":
        return -figure
    return figure


_SPREAD_SETTLE_RANK = {
    "option_assigned": 4,
    "option_exercised": 3,
    "option_settled_est": 2,
    "option_expired": 1,
}


def _spread_detail_row(leg):
    ident = _occ_identity(leg.get("trade_symbol"))
    if not ident:
        return None
    side = _option_fill_side(leg)
    return {
        "symbol": ident["root"],
        "tenant_id": leg.get("tenant_id"),
        "option_type": ident["cp"],
        "option_strike": ident["strike"],
        "option_expiry": ident["expiry"].isoformat(),
        "quantity": leg.get("quantity"),
        "direction": "Sold" if side == "short" else "Bought",
        "trade_symbol": leg.get("trade_symbol"),
    }


def _make_spread_row(a, b):
    """One trade row for a short leg and its matching long."""
    short, long = (a, b) if _option_fill_side(a) == "short" else (b, a)
    phase = _option_fill_phase(short)
    cash = round(
        float(short.get("cash_amount") or 0) + float(long.get("cash_amount") or 0),
        2,
    )
    gls = [
        _finite_or_none(short.get("realized_pnl")),
        _finite_or_none(long.get("realized_pnl")),
    ]
    present = [g for g in gls if g is not None]
    # Opens have no warehouse G/L (em dash). A duplicate fill stores None
    # so the contract result is not counted twice; keep the number we have.
    realized = round(sum(present), 2) if present else None
    if phase == "open":
        verb = "Sold spread" if cash >= -0.005 else "Bought spread"
        action = (
            "option_sell_to_open" if verb == "Sold spread" else "option_buy_to_open"
        )
    elif phase == "close":
        verb = "Closed spread"
        action = "option_buy_to_close"
    else:
        stronger = max(
            (short, long),
            key=lambda r: _SPREAD_SETTLE_RANK.get(str(r.get("action") or ""), 0),
        )
        action = str(stronger.get("action") or "option_expired")
        verb = _DAY_ACTION_VERBS.get(action, "Expired")
    detail = option_contract_detail([
        _spread_detail_row(short),
        _spread_detail_row(long),
    ])
    return {
        "kind": "spread",
        "is_spread": True,
        "spread_label": detail,
        "verb": verb,
        "verb_short": verb,
        "action": action,
        "symbol": short.get("symbol") or long.get("symbol") or "",
        "trade_symbol": "",
        "description": "",
        "quantity": short.get("quantity"),
        "price": None,
        "amount": realized,
        "cash_amount": cash,
        "realized_pnl": realized,
        "tenant_id": short.get("tenant_id") or long.get("tenant_id") or "",
        "account": short.get("account") or long.get("account") or "",
        "is_option": True,
        "direction": "Sold" if _option_fill_side(short) == "short" else "Bought",
        "leg_open_date": short.get("leg_open_date") or long.get("leg_open_date"),
        "trade_date": short.get("trade_date") or long.get("trade_date"),
    }


def _group_day_spreads(trade_rows):
    """Pair opposite sides of one vertical into a single trade.

    A same-day short and long of the same call or put, same expiry, same
    size, different strikes, same account, is one spread. The globally
    closest unused short/long pair is joined first, so 7700/7750 beside
    7720/7725 cannot cross into 7700/7725. Tie-breaks use strikes and
    symbols, not fill order. Rolls stay rolls. A 20-lot does not pair
    with a 10-lot. An iron condor stays a call spread plus a put spread.
    Settlement rows with no side stay separate rather than guessing
    short vs long.
    """
    if not trade_rows:
        return trade_rows
    metas = [_spread_leg_meta(row) for row in trade_rows]
    candidates = []
    for i, meta in enumerate(metas):
        if not meta or meta["side"] != "short":
            continue
        for j, other in enumerate(metas):
            if not other or other["side"] != "long":
                continue
            if other["key"] != meta["key"]:
                continue
            if abs(other["qty"] - meta["qty"]) >= 0.01:
                continue
            if other["strike"] == meta["strike"]:
                continue
            if not _spread_legs_may_pair(meta, other):
                continue
            candidates.append((
                abs(other["strike"] - meta["strike"]),
                _spread_pair_cash(trade_rows[i], "short"),
                _spread_pair_cash(trade_rows[j], "long"),
                meta["strike"],
                other["strike"],
                str(trade_rows[i].get("trade_symbol") or ""),
                str(trade_rows[j].get("trade_symbol") or ""),
                i,
                j,
            ))
    candidates.sort()
    unused = set(range(len(trade_rows)))
    partner = {}
    for *_tie, i, j in candidates:
        if i not in unused or j not in unused:
            continue
        unused.remove(i)
        unused.remove(j)
        partner[i] = j
        partner[j] = i
    emitted = set()
    out = []
    for i, row in enumerate(trade_rows):
        if i in emitted:
            continue
        if i in partner:
            j = partner[i]
            emitted.add(i)
            emitted.add(j)
            out.append(_make_spread_row(row, trade_rows[j]))
            continue
        out.append(row)
    return out


def _build_trades_this_week(trades_df, week_start, week_end, label_map=None,
                            tag_rows=None, anchor=None):
    """Build ONE unified list of trade groups touched this week for the
    Daily Review "Trades this week" section.

    Source: ``mart_weekly_trades`` already filtered to ``week_start`` and
    tenant-scoped. Each df row is one trade group (one row per group in
    ``int_strategy_classification``); the mart keys ``week_start`` on
    ``coalesce(close_date, open_date)``. A group is shown when:

      - it CLOSED this week  (status Closed AND close_date in the ISO week), OR
      - it OPENED this week   (open_date in the ISO week AND num_trades > 0;
        num_trades == 0 is a snapshot-only synthetic open the mart says to hide)

    A group that opened AND closed in the same week is a SINGLE row (it's
    one trade group), tagged ``is_closed`` so the table shows its realized
    P&L. This replaces the old Opened/Closed two-table split, which
    rendered the same same-week round trip in both tables. Account display
    uses the disambiguated tenant label map so several "Schwab Account"s
    read as their nicknames.

    Rows are grouped to ONE line per ``(tenant_id, symbol)`` within the
    account. Traders write a fresh weekly covered call on each underlying,
    so per-contract rows read as duplicates ("ASTS again?"). We net every
    contract/session on the same symbol this week into a single row:

      - ``realized_pnl``   = Σ ``total_pnl`` of legs that CLOSED this week
      - ``unrealized_pnl`` = Σ ``current_unrealized_pnl`` of legs still OPEN
      - ``result_pnl``     = realized + unrealized (the one number shown)
      - ``status``         = "Open" if ANY leg is still open, else "Closed"
      - ``result_kind``    = "realized" (all closed) / "unrealized" (all
        open) / "net" (a mix of closed + open legs this week)

    ``contract`` shows the single contract name when the symbol has one leg
    this week, otherwise an "N contracts" summary. Mixed strategies across a
    symbol's legs render as "Mixed".

    Returns a dict with a unified ``trades`` list plus summary counters
    (``closed_count`` / ``opened_count`` / ``realized_pnl`` /
    ``unrealized_pnl``) for the header.
    """
    empty = {
        "trades": [], "count": 0, "opened_count": 0, "closed_count": 0,
        "realized_pnl": 0.0, "unrealized_pnl": 0.0,
        "realized_display": 0, "unrealized_display": 0, "result_display": 0,
        "has_any": False,
    }
    if trades_df is None or trades_df.empty:
        return empty
    label_map = label_map or {}

    def _as_date(v):
        if v is None or v == "" or (isinstance(v, float) and pd.isna(v)):
            return None
        if hasattr(v, "isoformat") and not isinstance(v, str):
            try:
                return v.date() if hasattr(v, "date") else v
            except Exception:
                return None
        try:
            return pd.to_datetime(v).date()
        except Exception:
            return None

    # Index stored leg tags by (tenant_id, SYMBOL) → list of (anchor_date, tag)
    # so each trade row can attach the tags whose anchor falls within the range
    # of the legs active this week.
    tag_index = {}
    for tr in (tag_rows or []):
        tid = str(tr.get("tenant_id") or "")
        sym = str(tr.get("symbol") or "").upper()
        anchor = _as_date(tr.get("leg_open_date"))
        if anchor is None:
            continue
        tag_index.setdefault((tid, sym), []).append((anchor, tr.get("tag")))

    # Aggregate every qualifying leg (option contract or equity session
    # that opened or closed this week) into one bucket per (tenant, symbol).
    groups = {}
    order = []
    for _, r in trades_df.iterrows():
        tid = str(r.get("tenant_id") or "")
        status = str(r.get("status") or "")
        od = _as_date(r.get("open_date"))
        cd = _as_date(r.get("close_date"))
        num_trades = int(float(r.get("num_trades") or 0))

        closed_this_week = (
            status == "Closed" and cd is not None and week_start <= cd <= week_end
        )
        opened_this_week = (
            od is not None and week_start <= od <= week_end and num_trades > 0
        )
        if not (closed_this_week or opened_this_week):
            continue

        symbol = str(r.get("symbol") or "")
        total_pnl = float(r.get("total_pnl") or 0)
        unrealized = float(r.get("current_unrealized_pnl") or 0)
        leg_closed = bool(closed_this_week)

        key = (tid, symbol)
        g = groups.get(key)
        if g is None:
            g = {
                "symbol": symbol,
                "tenant_id": tid,
                "account_display": _privacy_account_label(
                    label_map.get(tid) or str(r.get("account") or ""), tid,
                ),
                "strategies": set(),
                "contracts": [],
                "realized": 0.0,
                "unrealized": 0.0,
                "num_legs": 0,
                "has_open": False,
                "has_closed": False,
                "opened_this_week": False,
                "open_dates": [],
                "close_dates": [],
            }
            groups[key] = g
            order.append(key)

        g["num_legs"] += 1
        strat = str(r.get("strategy") or "").strip()
        if strat:
            g["strategies"].add(strat)
        g["contracts"].append(_format_trade_contract(
            r.get("trade_symbol"), r.get("symbol"), anchor,
        ))
        if od is not None:
            g["open_dates"].append(od)
        if opened_this_week:
            g["opened_this_week"] = True
        if leg_closed:
            g["has_closed"] = True
            g["realized"] += total_pnl
            if cd is not None:
                g["close_dates"].append(cd)
        else:
            g["has_open"] = True
            g["unrealized"] += unrealized

    trades = []
    for key in order:
        g = groups[key]
        is_closed = not g["has_open"]
        strategies = sorted(g["strategies"])
        if len(strategies) == 1:
            strategy = strategies[0]
        elif strategies:
            strategy = "Mixed"
        else:
            strategy = "Uncategorized"
        realized = round(g["realized"], 2)
        unrealized = round(g["unrealized"], 2)
        realized_display = _whole_dollars(realized) or 0
        unrealized_display = _whole_dollars(unrealized) or 0
        result_display = realized_display + unrealized_display
        if is_closed:
            result_kind = "realized"
        elif g["has_closed"]:
            result_kind = "net"
        else:
            result_kind = "unrealized"
        # Attach user leg tags: any tag for this (tenant_id, symbol) whose
        # anchor date falls within the range of legs active this week
        # ([earliest open this week .. latest close this week or week_end]).
        row_tags = []
        _cand = tag_index.get((g["tenant_id"], str(g["symbol"]).upper()))
        if _cand:
            _lo = min(g["open_dates"]) if g["open_dates"] else None
            _hi = max(g["close_dates"]) if g["close_dates"] else week_end
            for _anchor, _tag in _cand:
                if _lo is not None and _anchor < _lo:
                    continue
                if _hi is not None and _anchor > _hi:
                    continue
                if _tag:
                    row_tags.append(_tag)
            row_tags = sorted(set(row_tags))
        trades.append({
            "symbol": g["symbol"],
            "tenant_id": g["tenant_id"],
            "account_display": g["account_display"],
            "strategy": strategy,
            "num_legs": g["num_legs"],
            "contract": (
                g["contracts"][0] if g["num_legs"] == 1
                else f"{g['num_legs']} contracts"
            ),
            "status": "Closed" if is_closed else "Open",
            "is_closed": is_closed,
            "opened_this_week": g["opened_this_week"],
            "open_date": min(g["open_dates"]) if g["open_dates"] else None,
            "close_date": max(g["close_dates"]) if (is_closed and g["close_dates"]) else None,
            "realized_pnl": realized,
            "unrealized_pnl": unrealized,
            "result_pnl": round(realized + unrealized, 2),
            "realized_display": realized_display,
            "unrealized_display": unrealized_display,
            "result_display": result_display,
            "result_kind": result_kind,
            "tags": row_tags,
        })

    realized_pnl = sum(r["realized_pnl"] for r in trades)
    unrealized_pnl = sum(r["unrealized_pnl"] for r in trades)
    realized_display = sum(r["realized_display"] for r in trades)
    unrealized_display = sum(r["unrealized_display"] for r in trades)
    closed_count = sum(1 for r in trades if r["is_closed"])
    opened_count = sum(1 for r in trades if not r["is_closed"])

    # Group by account (alphabetical, case-insensitive) so the table reads
    # account-by-account; within an account keep most-recent activity first
    # (close date for closed symbols, open date for still-open symbols).
    # Python's sort is stable, so sort by the secondary key first.
    trades.sort(
        key=lambda x: (x["close_date"] if x["is_closed"] else x["open_date"]) or week_start,
        reverse=True,
    )
    trades.sort(key=lambda x: (x["account_display"] or "").lower())
    return {
        "trades": trades,
        "count": len(trades),
        "opened_count": opened_count,
        "closed_count": closed_count,
        "realized_pnl": round(realized_pnl, 2),
        "unrealized_pnl": round(unrealized_pnl, 2),
        "realized_display": realized_display,
        "unrealized_display": unrealized_display,
        "result_display": realized_display + unrealized_display,
        "has_any": bool(trades),
    }


def _pick_trades_week_frame(df, this_week):
    """Prefer this ISO week's groups; if none, last week.

    Monday of a new week used to blank Trades this week (and its +tag
    controls) even though Friday's closes were still the trades worth
    tagging. Last-week fallback keeps that table until this week has a
    row of its own.
    """
    if df is None or df.empty:
        return df, this_week, False
    if "week_start" not in df.columns:
        return df, this_week, False
    ws = pd.to_datetime(df["week_start"], errors="coerce")
    ws = ws.dt.date
    this = df[ws == this_week]
    if not this.empty:
        return this, this_week, False
    prior = this_week - timedelta(days=7)
    prev = df[ws == prior]
    if not prev.empty:
        return prev, prior, True
    return df.iloc[0:0], this_week, False


def _today_headline(today_pulse, today_movers, equity_snapshot):
    """One-liner that anchors Overview: ``"Thu Aug 27: -$2,134 (-0.11%)"``.

    Falls back gracefully when the broker snapshot isn't there yet
    (cold-start, mid-day, weekend). Never says "today" — that word lives
    on the live ``/today`` page.
    """
    if not today_pulse:
        return None
    delta = float(today_pulse.get("delta") or 0)
    sign = "+" if delta >= 0 else "-"
    pct = None
    if equity_snapshot and equity_snapshot.get("account_value"):
        base = float(equity_snapshot["account_value"]) - delta
        if base > 0:
            pct = round(delta / base * 100, 2)
    pct_str = f" ({'+' if pct is not None and pct >= 0 else ''}{pct:.2f}%)" if pct is not None else ""
    label = today_pulse.get("date_label") or "Last close"
    return f"{label}: {sign}${abs(delta):,.0f}{pct_str}"


def _moves_job_config(as_of):
    return bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("as_of", "DATE", as_of),
    ])


def _day_trades_spec(tenant_filter, day):
    """Cached-query spec for one settled session's fills."""
    return (
        DAY_TRADES_QUERY.format(tenant_filter=tenant_filter),
        bigquery.QueryJobConfig(query_parameters=[
            bigquery.ScalarQueryParameter("day", "DATE", day),
        ]),
    )


def _dividends_spec(tenant_filter, as_of):
    """Dividends paid in the 10-day window ending on the movers' session."""
    return (
        TODAY_DIVIDENDS_QUERY.format(tenant_filter=tenant_filter),
        _moves_job_config(as_of),
    )


def _review_session_cutoff_and_trade_query(
        tenant_filter, user_today, market_session, initial_session_date,
        batch, *, et_today=None):
    """Final Overview session date and queries that must follow a rewind.

    Movers are the first batch result that proves which official close is
    actually available. If that date rewinds the recap, the fill query from
    the initial batch is now for the wrong session and must be replaced. A
    cross-week rewind also changes the scorecard's "closed since Monday"
    window, so attribution must be rebound to the displayed session's week.
    """
    close_as_of = (
        _frame_as_of_date((batch or {}).get("today_moves"))
        or _frame_as_of_date((batch or {}).get("today_options_moves"))
    )
    cutoff = _snapshot_as_of_date(
        user_today, market_session, close_as_of=close_as_of,
        et_today=et_today,
    )
    trade_query = (
        _day_trades_spec(tenant_filter, cutoff)
        if cutoff != initial_session_date
        else None
    )
    scorecard_week = _iso_week_start(cutoff)
    attribution_query = (
        POSITION_ATTRIBUTION_QUERY.format(
            tenant_filter=tenant_filter,
            week_start=scorecard_week.isoformat(),
        )
        if scorecard_week != _iso_week_start(initial_session_date)
        else None
    )
    return cutoff, trade_query, scorecard_week, attribution_query


def build_daily_review_batch(tenant_filter, today, this_week, trades_as_of=None,
                             moves_as_of=None, attribution_week=None):
    """The tenant-scoped core of the Overview (close-based) parallel batch.

    Shared by the ``weekly_review`` view and the post-rebuild cache warmer
    (``app/cache_ops.py``). The warmer replays EXACTLY these SQL strings and
    job configs so the cache keys it populates are the ones a real page
    load will look up — any drift between the two and warming silently
    stops helping. After-hours and live in-session movers live on ``/today``
    (``build_today_batch``), not here.

    ``trades_as_of`` / ``moves_as_of`` are the last completed session
    (snapshot cutoff). Defaults to ``today`` so existing callers/tests keep
    their meaning.

    ``attribution_week`` is the Monday of that session, used only by the
    Performance-by-Account scorecard. It is not calendar today's ISO
    Monday — on Monday morning that Monday is still ahead of Friday's
    close, and the scorecard copy would name a future date. Weekly
    trades and the calendar stay on ``this_week``; market context follows
    the displayed close.
    """
    scorecard_week = attribution_week or this_week
    cal_start = this_week - timedelta(days=(DAILY_CALENDAR_WEEKS - 1) * 7)
    cal_end = this_week + timedelta(days=4)

    cal_cfg = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("start_date", "DATE", cal_start),
        bigquery.ScalarQueryParameter("end_date", "DATE", cal_end),
    ])

    week_cfg = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("week_start", "DATE", this_week),
    ])

    as_of = moves_as_of or trades_as_of or today
    moves_cfg = _moves_job_config(as_of)
    market_context_specs = _market_context_query_specs(as_of)

    return {
        "account_value": ACCOUNT_VALUE_QUERY.format(tenant_filter=tenant_filter),
        "close_sleeve": (
            CLOSE_SLEEVE_QUERY.format(tenant_filter=tenant_filter),
            _moves_job_config(as_of),
        ),
        "snapshots": TODAY_SNAPSHOT_ENRICHED_QUERY.format(tenant_filter=tenant_filter),
        "positions": OPEN_POSITIONS_QUERY.format(tenant_filter=tenant_filter),
        "style_snapshot": OVERVIEW_STYLE_QUERY.format(tenant_filter=tenant_filter),
        "calendar": (DAILY_CALENDAR_QUERY.format(tenant_filter=tenant_filter), cal_cfg),
        "earnings": EARNINGS_UPCOMING_QUERY.format(tenant_filter=tenant_filter),
        "today_moves": (
            TODAY_MOVES_QUERY.format(tenant_filter=tenant_filter), moves_cfg),
        "today_options_moves": (
            TODAY_OPTIONS_MOVES_QUERY.format(tenant_filter=tenant_filter),
            _moves_job_config(as_of),
        ),
        "today_dividends": _dividends_spec(tenant_filter, as_of),
        "upcoming_divs": UPCOMING_DIVIDENDS_QUERY.format(tenant_filter=tenant_filter),
        "ex_div_calendar": EX_DIV_CALENDAR_QUERY.format(tenant_filter=tenant_filter),
        "weekly_trades": (WEEKLY_TRADES_MART_QUERY.format(tenant_filter=tenant_filter), week_cfg),
        # Same-day fills from stg_history (DAY_TRADES_QUERY, shared with
        # /daily-review/day/<date>). "Trades this week" only lists groups
        # that OPENED or CLOSED this ISO week — adds/trims on a long-held
        # position never appear there. This query is the fill-level answer
        # to "what did I trade today?".
        "today_trades": _day_trades_spec(
            tenant_filter, trades_as_of or today),
        "attribution": POSITION_ATTRIBUTION_QUERY.format(
            tenant_filter=tenant_filter, week_start=scorecard_week.isoformat()),
        **market_context_specs,
        # Execution verdicts (int_option_exit_quality): every early close
        # whose expiry has passed, plus the pending open loop. Windowing
        # happens in Python; the frame is small. The weekly email keeps
        # its own last-7-days slice.
        "exit_verdicts": _EXECUTION_REVIEW_QUERY.format(
            tenant_filter=tenant_filter),
    }


# Hero / snapshot / session trades / movers / strip — what the first screen
# needs. Watch list, heatmap, scorecards, and trades-this-week wait on a
# second request when the skeleton's X-HT-Full fetch is in flight so that
# round-trip is not gated on attribution / upcoming_divs / calendar.
OVERVIEW_CORE_KEYS = frozenset({
    "account_value", "close_sleeve", "snapshots", "positions", "style_snapshot",
    "today_moves", "today_options_moves", "today_dividends",
    "today_trades", "benchmark_snapshot", "market_perf",
})
OVERVIEW_BELOW_KEYS = frozenset({
    "calendar", "earnings", "upcoming_divs", "ex_div_calendar",
    "weekly_trades", "attribution", "exit_verdicts",
})


def _slice_daily_review_batch(batch, keys):
    return {k: batch[k] for k in keys if k in batch}


def build_today_batch(tenant_filter, today):
    """Live-session queries for ``/today``.

    Caps price pairs at calendar ``today`` (includes in-session last-trade
    bars). Cache warmer must call this with the same ``today`` the view
    uses. After-hours is session-gated in the view, not here.
    """
    moves_cfg = _moves_job_config(today)
    return {
        "today_moves": (
            TODAY_MOVES_QUERY.format(tenant_filter=tenant_filter), moves_cfg),
        "today_options_moves": (
            TODAY_OPTIONS_MOVES_QUERY.format(tenant_filter=tenant_filter),
            _moves_job_config(today),
        ),
        "today_dividends": _dividends_spec(tenant_filter, today),
        "today_trades": (
            DAY_TRADES_QUERY.format(tenant_filter=tenant_filter),
            bigquery.QueryJobConfig(query_parameters=[
                bigquery.ScalarQueryParameter("day", "DATE", today),
            ]),
        ),
        "open_options": _OPEN_OPTION_RECORD_QUERY.format(
            tenant_filter=tenant_filter),
        "cc_unwritten": COVERED_CALL_UNWRITTEN_QUERY.format(
            tenant_filter=tenant_filter),
        # Open positions feed the since-you-last-looked card (moves vs
        # prior close + newly ITM / near-expiry). Same query Overview
        # uses for its strip; warmer stays in lockstep because it calls
        # this builder.
        "positions": OPEN_POSITIONS_QUERY.format(tenant_filter=tenant_filter),
    }


def _today_delay_copy(market_session):
    """Always-on disclaimer for the live /today page."""
    state = (market_session or {}).get("state") or "open"
    if not _session_is_live({"state": state}):
        shared = (
            "There is no live U.S. session right now. "
            "The official close is on Overview."
        )
        if state == "pre_market":
            extra = "This page fills in once the regular session starts (9:30 ET)."
        else:
            extra = "U.S. market is closed for the weekend."
        return {"shared": shared, "extra": extra, "state": state}
    shared = (
        "These numbers are from the current session and can lag your broker. "
        "They are not the official close."
    )
    if state == "open":
        extra = "U.S. market is open. Last-trade prices and the last sync may be minutes behind."
    else:
        extra = (
            "Regular session has closed. After-hours marks can keep moving "
            "until the next open."
        )
    return {"shared": shared, "extra": extra, "state": state}


def _apply_overview_below(context, batch, *, today, this_week, market_today,
                          snap_cutoff, tenant_ids, scorecard_week=None):
    """Watch list / execution / heatmap / scorecards / trades-this-week.

    Shared by the full Overview render and the deferred ``overview_below``
    fragment so the two cannot drift.

    ``this_week`` is calendar today's ISO Monday (trades-this-week, with
    the prior-week fallback). ``scorecard_week`` is the Monday of the
    close on screen. The scorecard copy reads ``context['week_start']``,
    which this function sets to ``scorecard_week``.
    """
    if scorecard_week is None:
        scorecard_week = this_week
    context["week_start"] = scorecard_week
    from app.routes import _tenant_label_map_for_user

    try:
        earn_df = batch.get("earnings", pd.DataFrame())
        if earn_df is not None and not earn_df.empty:
            for _, row in earn_df.iterrows():
                ed = row.get("next_earnings_date")
                if ed is None or (hasattr(ed, "__float__") and pd.isna(ed)):
                    continue
                ed_date = ed.date() if hasattr(ed, "date") and not isinstance(ed, date) else ed
                try:
                    days_until = (ed_date - today).days
                except TypeError:
                    days_until = None
                if days_until is not None and days_until < 0:
                    continue
                item = {
                    "symbol": str(row["symbol"]),
                    "company": str(row.get("long_name") or ""),
                    "sector": str(row.get("sector") or "") if row.get("sector") not in (None, "Unknown") else "",
                    "subsector": str(row.get("subsector") or "") if row.get("subsector") not in (None, "Unknown") else "",
                    "earnings_date": ed_date.strftime("%Y-%m-%d") if hasattr(ed_date, "strftime") else str(ed_date)[:10],
                    "earnings_date_display": (
                        _session_date_label(ed_date, "dow", today)
                        if hasattr(ed_date, "strftime") else str(ed_date)[:10]
                    ),
                    "days_until": days_until,
                }
                if days_until is not None and days_until <= 7:
                    context["upcoming_earnings_this_week"].append(item)
                else:
                    context["upcoming_earnings_next_week"].append(item)
    except Exception as e:
        app.logger.warning("Earnings processing failed: %s", e)

    try:
        ud_df = batch.get("upcoming_divs", pd.DataFrame())
        cal_df = batch.get("ex_div_calendar", pd.DataFrame())
        context["upcoming_ex_dividends"] = _build_upcoming_dividends(
            ud_df, today=today, calendar_df=cal_df)
    except Exception as e:
        app.logger.warning("Upcoming ex-div processing failed: %s", e)

    try:
        ev_df = batch.get("exit_verdicts", pd.DataFrame())
        landed, total = _overview_graded_verdicts(ev_df, market_today)
        context["exit_verdicts_landed"] = landed
        context["exit_verdicts_total"] = total
        context["exit_verdicts_pending"] = _verdicts_pending(
            ev_df, market_today)
    except Exception as e:
        app.logger.warning("Execution verdicts processing failed: %s", e)
    context["open_option_record"] = None

    _wk_tag_rows, context["all_user_tags"] = _user_leg_tags(
        current_user.id, tenant_ids)
    context["_wk_tag_rows"] = _wk_tag_rows
    try:
        label_map = _tenant_label_map_for_user(current_user.id)
        wt_df, tw_start, tw_is_prior = _pick_trades_week_frame(
            batch.get("weekly_trades", pd.DataFrame()), this_week)
        context["trades_week_is_prior"] = tw_is_prior
        context["trades_week_start"] = tw_start
        context["trades_this_week"] = _build_trades_this_week(
            wt_df, tw_start, tw_start + timedelta(days=6),
            label_map=label_map,
            tag_rows=_wk_tag_rows,
            anchor=today,
        )
    except Exception as e:
        app.logger.warning("Trades-this-week processing failed: %s", e)

    try:
        attr_df = batch.get("attribution", pd.DataFrame())
        label_map = _tenant_label_map_for_user(current_user.id)
        ab = _build_account_breakdown(
            attr_df, label_map=label_map, week_start=scorecard_week,
        )
        basis = ab.get("basis")
        if basis and basis.get("days"):
            bench_start = today - timedelta(days=int(basis["days"]))
            ab["benchmarks"] = _build_benchmark_rows(
                basis, _get_benchmark_returns(bench_start)
            )
            ab["benchmark_start"] = bench_start
        context["account_breakdown"] = ab
    except Exception as e:
        app.logger.warning("Account breakdown processing failed: %s", e)

    daily_changes_map = {}
    try:
        cal_df = batch.get("calendar", pd.DataFrame())
        if cal_df is not None and not cal_df.empty:
            daily_changes_map = _calendar_display_changes(cal_df, snap_cutoff)
            context["daily_calendar_no_query_rows"] = False
        else:
            context["daily_calendar_no_query_rows"] = True
        context["calendar_grid"] = _build_calendar_grid(daily_changes_map, today)
    except Exception as e:
        app.logger.warning("Calendar grid failed: %s", e)
        context["daily_calendar_no_query_rows"] = True
        context["calendar_grid"] = _build_calendar_grid({}, today)
    context["overview_radar"] = _overview_radar(
        market_today,
        (context.get("upcoming_earnings_this_week") or [])
        + (context.get("upcoming_earnings_next_week") or []),
        context.get("expiring_options"),
        context.get("upcoming_ex_dividends"),
        context.get("exit_verdicts_pending"),
    )
    return daily_changes_map


class _SkippedConnect(Exception):
    """No brokerage, and the user chose to open Overview anyway.

    Rendering that empty page must not open a warehouse client.
    """


# Decorator order is intentional: ``/overview`` is the innermost (applied
# first) so ``url_for('weekly_review')`` returns ``/overview``.
# ``/daily-review`` and ``/weekly-review`` stay as aliases for bookmarks.
@app.route("/weekly-review")
@app.route("/daily-review")
@app.route("/overview")
@login_required
@limiter.limit("120 per minute; 2000 per hour")
@skeleton_page
@_with_overview_cache_epoch
def weekly_review():
    """Overview — close-based recap of the last completed session.

    Endpoint name kept as ``weekly_review`` so the 30+ ``url_for()``
    callsites continue to work. Canonical URL is ``/overview``;
    ``/daily-review`` and ``/weekly-review`` are aliases. Live / in-session
    numbers live on ``today_view`` (``/today``).
    """
    user_accounts = _user_account_list()

    # Account focus (multi-account support). Regular users can only
    # restrict to accounts they own; admins can ad-hoc any label.
    selected_account = request.args.get("account", "")
    tenant_ids = _tenants_for_scope(selected_account)
    tenant_filter = _tenant_sql_and(tenant_ids)

    prof = get_user_profile(current_user.id) or {}
    user_tz = (prof.get("timezone") or "America/New_York").strip() or "America/New_York"
    today = _date_in_user_tz(user_tz)
    this_week = _iso_week_start(today)
    week_end = this_week + timedelta(days=6)

    from_upload = request.args.get("from_upload") == "1"

    # Brand-new accounts with zero linked broker accounts → bounce to
    # /get-started so they don't sit on a "still calculating" banner
    # forever. _redirect_if_no_accounts also short-circuits on the
    # post-upload / post-sync flows so the processing screen still works.
    from app.routes import _redirect_if_no_accounts
    bounce = _redirect_if_no_accounts()
    if bounce:
        return bounce

    context = {
        "title": "Overview",
        # `mode` stays in the context so legacy templates that reference
        # it during the rebuild don't KeyError. Always "daily" now.
        "mode": "daily",
        "week_start": this_week,
        "week_end": week_end,
        "user_timezone": user_tz,
        "today": today,
        "review_date": today,
        "review_is_today": True,
        "overview_pending_date": None,
        "overview_pending_banner": None,
        "overview_prior_date": None,
        "accounts": user_accounts or [],
        "selected_account": selected_account,
        # Preserve broker-stable URL scope when a heatmap cell opens the
        # day-detail time machine. account is only a display-label alias.
        "selected_tenant": request.args.get("tenant") or None,
        "selected_tenants": request.args.get("tenants") or None,
        "error": None,
        "equity_snapshot": None,
        "today_snapshots_by_account": [],
        "today_strip": [],
        "expiring_options": [],
        "upcoming_earnings_this_week": [],
        "upcoming_earnings_next_week": [],
        "upcoming_ex_dividends": [],
        "today_movers": None,
        "after_hours_movers": None,
        "today_pulse": None,
        "today_snapshots_total": None,
        "today_headline": None,
        "from_upload": from_upload,
        "market": None,
        "market_session": None,
        "market_neutral_line": None,
        "calendar_grid": [],
        "calendar_weeks_back": DAILY_CALENDAR_WEEKS,
        "calendar_default_weeks": DAILY_CALENDAR_DEFAULT_WEEKS,
        "calendar_extra_weeks": max(0, DAILY_CALENDAR_WEEKS - DAILY_CALENDAR_DEFAULT_WEEKS),
        "daily_calendar_no_query_rows": True,
        "trades_this_week": {"trades": [], "count": 0, "opened_count": 0,
                             "closed_count": 0, "realized_pnl": 0.0,
                             "unrealized_pnl": 0.0, "has_any": False},
        "trades_week_is_prior": False,
        "trades_week_start": this_week,
        "trades_today": {"trades": [], "cash": [], "count": 0, "net_cash": 0.0,
                         "net_gl": 0.0, "symbols": [], "has_any": False},
        # Distinct user tags for the "Trades this week" tag autocomplete.
        "all_user_tags": [],
        "account_breakdown": {"rows": [], "totals": None, "benchmarks": []},
        "benchmark_snapshot": [],
        "exit_verdicts_landed": [],
        "exit_verdicts_total": None,
        "exit_verdicts_pending": None,
        "open_option_record": None,
        "overview_below_deferred": False,
        "overview_below_url": None,
        # The full page includes Daily change after Accounts. Only the
        # lazy /overview/below response also embeds that partial.
        "overview_daily_in_fragment": False,
        # Performance by account renders under the hero. The lazy
        # fragment includes the partial so it can be moved into that slot.
        "overview_performance_in_fragment": False,
        "debug_lots": request.args.get("debug") == "lots",
    }

    daily_changes_map = {}
    paper_known = []

    try:
        from app.models import get_tenant_ids_for_user
        if (
            session.get("ht_skipped_broker_connect")
            and not get_tenant_ids_for_user(current_user.id)
        ):
            # No brokerage yet. The empty card explains that. Do not open
            # a warehouse client for a page that has nothing to read.
            raise _SkippedConnect()
        client = get_bigquery_client()

        # Compute the market session up front so we can skip queries whose
        # results are only meaningful once the regular session has closed.
        market_session = _us_market_session()
        # Overview is close-based: last *settled* session, never
        # calendar-today (a same-evening warehouse row can mix a full
        # prior close with a partial broker sync). During Friday's open
        # AND after the bell that is Thursday until Saturday.
        # Option expiries and U.S. session facts are dated in New York, not
        # the viewer's profile timezone. A Tokyo user is already on
        # Saturday during Friday's U.S. session; using ``today`` would hide
        # every still-live Friday expiry before the closing bell.
        market_today = _date_in_user_tz("America/New_York")
        session_date = _snapshot_as_of_date(
            today, market_session, et_today=market_today)
        # Scorecard window is the Monday of the close on screen, not
        # calendar today's ISO Monday. On Monday morning ``this_week`` is
        # still ahead of Friday's close ("closed since Mon 21" under a
        # Friday Sep 18 header).
        scorecard_week = _iso_week_start(session_date)
        context["review_date"] = session_date
        context["review_is_today"] = False
        context["week_start"] = scorecard_week

        full_batch = build_daily_review_batch(
            tenant_filter, today, this_week,
            trades_as_of=session_date, moves_as_of=session_date,
            attribution_week=scorecard_week)
        # The skeleton's X-HT-Full fetch is the round-trip the user stares
        # at. Drop watch/heatmap/scorecards/week-trades from that request
        # and fill them in via /overview/below (same query-cache keys the
        # warmer already populated). Test clients / curl get everything
        # in one response (no X-HT-Full).
        defer_below = request.headers.get("X-HT-Full") == "1"
        context["overview_below_deferred"] = defer_below
        if defer_below:
            context["overview_below_url"] = url_for(
                "overview_below", **request.args.to_dict())
            batch_queries = _slice_daily_review_batch(
                full_batch, OVERVIEW_CORE_KEYS)
        else:
            batch_queries = full_batch

        try:
            batch = _bq_parallel(client, batch_queries)
        except Exception as e:
            app.logger.warning("Daily review parallel batch failed: %s", e)
            batch = {}

        # Defense in depth: every BQ DataFrame goes through the tenant
        # filter before we touch it. The SQL also carries the predicate,
        # but the rule (and 2026 incident history) says "both layers".
        for k in ("account_value", "snapshots", "positions", "calendar",
                 "today_moves", "today_options_moves", "weekly_trades",
                 "today_trades", "attribution", "exit_verdicts"):
            df = batch.get(k)
            if df is not None and not df.empty and "account" in df.columns:
                batch[k] = _filter_df_by_tenant_ids(df, tenant_ids)
        # close_sleeve is a one-row SUM with no tenant_id column. The
        # {tenant_filter} in CLOSE_SLEEVE_QUERY is the scope. The
        # DataFrame filter would fail-close that aggregate to empty.
        # style_snapshot has no ``account`` column (tenant_id only) — filter
        # unconditionally rather than gating on the "account" column check
        # above.
        if "style_snapshot" in batch:
            batch["style_snapshot"] = _filter_df_by_tenant_ids(
                batch["style_snapshot"], tenant_ids)
        # today_trades always has tenant_id (pinned in
        # test_tenant_filtered_queries_carry_tenant_id); filter even when
        # the account-column gate above skipped an empty/odd frame.
        if "today_trades" in batch:
            batch["today_trades"] = _filter_df_by_tenant_ids(
                batch["today_trades"], tenant_ids)

        # Official-close as-of (movers) + session heuristic: the latest
        # date whose snapshot/calendar cell is a real session, not a UTC
        # spine forward-fill with a $0 delta.
        (
            snap_cutoff,
            rewound_trade_query,
            rewound_scorecard_week,
            rewound_attribution_query,
        ) = (
            _review_session_cutoff_and_trade_query(
                tenant_filter,
                today,
                market_session,
                session_date,
                batch,
                et_today=market_today,
            )
        )
        if rewound_trade_query is not None:
            # The first batch queried the nominal prior weekday. Movers can
            # prove that the latest published close is older (for example,
            # Monday prices are missing on Tuesday). Never render Monday
            # fills under a Friday recap header: replace the frame, failing
            # closed to an empty session-trades section if this query fails.
            rewound = _bq_parallel(
                client, {"today_trades": rewound_trade_query})
            batch["today_trades"] = _filter_df_by_tenant_ids(
                rewound.get("today_trades", pd.DataFrame()), tenant_ids)
        if (
            rewound_attribution_query is not None
            and "attribution" in batch_queries
        ):
            # The displayed close crossed into the prior ISO week. The first
            # batch's "closed since Monday" attribution belongs to the nominal
            # session and would omit positions closed during the week now on
            # screen.
            rewound = _bq_parallel(
                client, {"attribution": rewound_attribution_query})
            batch["attribution"] = _filter_df_by_tenant_ids(
                rewound.get("attribution", pd.DataFrame()), tenant_ids)
        if snap_cutoff and snap_cutoff != session_date:
            # SPY/QQQ must follow the same settled close. The first batch was
            # capped to the nominal session; movers can prove that close is
            # missing and rewind Overview farther.
            rewound_market = _bq_parallel(
                client, _market_context_query_specs(snap_cutoff))
            batch["benchmark_snapshot"] = rewound_market.get(
                "benchmark_snapshot", pd.DataFrame())
            batch["market_perf"] = rewound_market.get(
                "market_perf", pd.DataFrame())
            # Invested % must use the same settled date as the hero.
            try:
                rewound_sleeve = _bq_parallel(client, {
                    "close_sleeve": (
                        CLOSE_SLEEVE_QUERY.format(tenant_filter=tenant_filter),
                        _moves_job_config(snap_cutoff),
                    ),
                })
                batch["close_sleeve"] = rewound_sleeve.get(
                    "close_sleeve", pd.DataFrame())
            except Exception as exc:
                app.logger.warning("close sleeve rewind failed: %s", exc)
                batch["close_sleeve"] = pd.DataFrame()
        session_date = snap_cutoff
        context["review_date"] = snap_cutoff
        if snap_cutoff:
            # Keep both copy and attribution on the Monday of the close the
            # hero actually names.
            scorecard_week = rewound_scorecard_week
            context["week_start"] = scorecard_week
        context["overview_pending_date"] = _overview_pending_session(
            today, market_session, snap_cutoff, et_today=market_today)
        context["overview_pending_banner"] = _overview_pending_banner(
            today, market_session, snap_cutoff, et_today=market_today)
        context["overview_prior_date"] = (
            _adjacent_weekday(snap_cutoff, -1) if snap_cutoff else None
        )
        context["close_sleeve"] = _close_sleeve_from_frame(
            batch.get("close_sleeve"))

        # Market context — neutral framing line ("SPY +1.2% · QQQ +0.8%"),
        # NOT a "you outperformed" badge (manifesto: framing, not scoring).
        # The SPY/QQQ frame was fetched in the parallel batch above; pass it
        # through so we don't issue a second serial round trip.
        context["market"] = _get_market_performance(
            this_week, today, prefetched_df=batch.get("market_perf"))
        context["market_session"] = market_session
        context["market_open_today"] = context["market_session"]["state"] == "open"

        # Benchmark snapshot (index 1d / 1w / 1m %) — sits under the account
        # snapshot Total so each period's account move has a market baseline.
        # The hero line uses this trailing-week % (same number as the
        # S&P 500 / Nasdaq 100 row). The ISO-week MIN(close) query is
        # 0.0% on a Monday with one bar and on any down week.
        try:
            context["benchmark_snapshot"] = _build_benchmark_snapshot(
                batch.get("benchmark_snapshot", pd.DataFrame())
            )
        except Exception as e:
            app.logger.warning("Benchmark snapshot processing failed: %s", e)
        context["market_neutral_line"] = _neutral_market_line(
            _market_line_source(
                context.get("market"), context.get("benchmark_snapshot"))
        )

        # ── Account value (cash / invested split) ─────────────────────
        # ``live_av_by_label`` is the per-account live total used as a
        # fallback in the snapshot placeholder fill below, so a freshly
        # connected account shows its broker balance immediately instead
        # of "—" until the daily-snapshot mart catches up. Keyed by the
        # SAME disambiguated label the placeholder rows use (tenant_label_map)
        # so the lookup matches.
        live_av_by_label = {}
        try:
            from app.routes import _tenant_label_map_for_user
            _tenant_label_map = _tenant_label_map_for_user(current_user.id)
        except Exception:
            _tenant_label_map = {}
        try:
            av_df = batch.get("account_value", pd.DataFrame())
            if not av_df.empty:
                total_account_value = 0.0
                total_cash = 0.0
                for _, row in av_df.iterrows():
                    av = float(row.get("account_value", 0) or 0)
                    cb = float(row.get("cash_balance", 0) or 0)
                    total_account_value += av
                    total_cash += cb
                    tid = row.get("tenant_id")
                    label = _tenant_label_map.get(tid) or row.get("account") or tid
                    if label is not None:
                        live_av_by_label[label] = live_av_by_label.get(label, 0.0) + av
                invested_value = total_account_value - total_cash
                pct_invested = round(invested_value / total_account_value * 100, 1) if total_account_value > 0 else None
                context["equity_snapshot"] = {
                    "account_value": total_account_value,
                    "cash_balance": total_cash,
                    "invested_value": invested_value,
                    "pct_invested": pct_invested,
                }
        except Exception as e:
            app.logger.warning("Equity snapshot failed: %s", e)

        # ── Account snapshots per account (day / week / month deltas) ─
        try:
            snap_df = batch.get("snapshots", pd.DataFrame())
            seen_accounts = set()
            if not snap_df.empty and "date" in snap_df.columns and "tenant_id" in snap_df.columns:
                if hasattr(snap_df["date"].iloc[0], "date"):
                    snap_df["date"] = snap_df["date"].dt.date
                elif snap_df["date"].dtype == object:
                    snap_df["date"] = pd.to_datetime(snap_df["date"]).dt.date

                # Drop UTC-tomorrow / same-morning forward-fill rows so
                # "vs yesterday" is last-session vs prior, not $0.
                snap_df = snap_df[snap_df["date"] <= snap_cutoff]

                # v2: group by the broker-stable ``tenant_id`` (not the
                # display ``account`` label) so several physical accounts
                # that share a label — e.g. multiple "Schwab Account"s —
                # render as distinct rows. The display label is resolved
                # per tenant via the disambiguating label map (nickname >
                # broker label, with a stable suffix when labels collide).
                tenant_label_map = _tenant_label_map

                def _round_opt(val):
                    if val is None or (hasattr(val, "__float__") and pd.isna(val)):
                        return None
                    try:
                        return round(float(val), 2)
                    except (TypeError, ValueError):
                        return None

                latest_per_account = (
                    snap_df.sort_values("date", ascending=False)
                    .groupby("tenant_id").first().reset_index()
                )
                for _, row in latest_per_account.iterrows():
                    tid = row["tenant_id"]
                    acct = tenant_label_map.get(tid) or row.get("account") or tid
                    seen_accounts.add(acct)
                    today_date = row["date"]
                    today_value = float(row.get("account_value") or 0)
                    comps = {
                        "day": {
                            "label": "vs 1 day ago",
                            "base_date": row.get("base_1d_date"),
                            "delta": _round_opt(row.get("delta_1d")),
                            "delta_pct": _round_opt(row.get("delta_1d_pct")),
                            "has_data": row.get("base_1d_value") is not None and pd.notna(row.get("base_1d_value")),
                        },
                        "week": {
                            "label": "vs 1 week ago",
                            "base_date": row.get("base_1w_date"),
                            "delta": _round_opt(row.get("delta_1w")),
                            "delta_pct": _round_opt(row.get("delta_1w_pct")),
                            "has_data": row.get("base_1w_value") is not None and pd.notna(row.get("base_1w_value")),
                        },
                        "month": {
                            "label": "vs 1 month ago",
                            "base_date": row.get("base_1m_date"),
                            "delta": _round_opt(row.get("delta_1m")),
                            "delta_pct": _round_opt(row.get("delta_1m_pct")),
                            "has_data": row.get("base_1m_value") is not None and pd.notna(row.get("base_1m_value")),
                        },
                    }
                    # vs week start: derived from week comparison's base_date matching this Monday
                    vs_week_start = {"delta": None, "delta_pct": None, "has_data": False, "base_date": this_week}
                    context["today_snapshots_by_account"].append({
                        "account": acct,
                        # Carry tenant_id so the Account snapshot table can
                        # deep-link the account name to /accounts?tenant=<id>,
                        # mirroring the Performance by Account rows.
                        "tenant_id": tid,
                        "today_date_label": _format_session_date(today_date),
                        "today_value": today_value,
                        "live_value": None,
                        "today_date": today_date,
                        "today_is_live": False,
                        "comparisons": comps,
                        "vs_week_start": vs_week_start,
                    })

            # Fill placeholder rows for any account with no snapshot row yet.
            # ``seen_accounts`` holds display labels from the mart's ``account``
            # column ("Alpaca Paper Account", "Interactive Brokers ••••7930"),
            # so the placeholder fill must iterate display labels too.
            # Iterating raw ``tenant_ids`` ("snaptrade:<uuid>") would never
            # match and would produce phantom rows beside the real ones —
            # the bug visible on Daily Review when two accounts rendered
            # as four rows (two raw tenant_id labels + two real labels).
            display_labels = user_accounts or []
            # Reverse map (disambiguated label -> tenant_id) for deep-linking
            # placeholder rows. _tenant_label_map values are unique by
            # construction (colliding broker labels get a ••<uuid tail>
            # suffix), so this inversion is safe.
            label_to_tid = {v: k for k, v in (_tenant_label_map or {}).items()}
            # Only accounts in the resolved scope. Filling every owned
            # label listed all 7 accounts after a group or account Apply.
            placeholders = _snapshot_placeholder_labels(
                display_labels, label_to_tid, tenant_ids, seen_accounts)
            for label in placeholders:
                # Fallback to the live broker balance so a freshly
                # connected account shows its value immediately
                # instead of "—" until the snapshot mart captures
                # its first daily row. Deltas stay blank (no history
                # yet); today_is_live flags the UI to label it.
                live_val = live_av_by_label.get(label)
                context["today_snapshots_by_account"].append({
                    "account": label,
                    "tenant_id": label_to_tid.get(label),
                    "today_value": live_val,
                    "live_value": None,
                    "today_date": None,
                    "today_is_live": live_val is not None,
                    "comparisons": {
                        "day": {"base_date": None, "delta": None, "delta_pct": None, "has_data": False},
                        "week": {"base_date": None, "delta": None, "delta_pct": None, "has_data": False},
                        "month": {"base_date": None, "delta": None, "delta_pct": None, "has_data": False},
                    },
                    "vs_week_start": {"delta": None, "delta_pct": None, "has_data": False, "base_date": this_week},
                })
            if display_labels:
                acct_order = {a: i for i, a in enumerate(display_labels)}
                context["today_snapshots_by_account"].sort(
                    key=lambda s: acct_order.get(s["account"], 999)
                )
        except Exception as e:
            app.logger.warning("Snapshots processing failed: %s", e)

        # ── Open positions: today strip + expiring options ────────────
        try:
            strip, expiring = _build_open_position_strip(
                batch.get("positions", pd.DataFrame()),
                market_today,
                open_contracts_df=batch.get("open_options"),
            )
            context["today_strip"] = strip
            context["expiring_options"] = expiring
        except Exception as e:
            app.logger.warning("Open positions processing failed: %s", e)

        # ── Today's stock movers (held symbols) ───────────────────────
        # Now includes option P&L day-moves and dividends paid today, so
        # "today's $ impact" is the whole story, not just equity closes.
        try:
            tm_df = batch.get("today_moves", pd.DataFrame())
            context["today_movers"] = _build_today_movers(
                tm_df,
                account_total_value=(context.get("equity_snapshot") or {}).get("account_value"),
                options_moves_df=batch.get("today_options_moves", pd.DataFrame()),
                dividends_df=batch.get("today_dividends", pd.DataFrame()),
                option_fills_df=batch.get("today_trades", pd.DataFrame()),
                session_date=snap_cutoff,
            )
            # DATE-HONEST LABELING: the movers pair is anchored on the
            # latest close in the warehouse, which is FRIDAY all weekend
            # and Monday pre-close (real complaint 2026-08-10: options
            # closed Friday showed as "Options P&L today" Monday morning).
            # When the as-of date isn't the user's today, the template
            # renders the actual date instead of the word "today".
            _tm = context["today_movers"]
            # Overview never uses the word "today" — always the session date.
            _tm["is_today"] = False
            if _tm.get("as_of"):
                _tm["as_of_label"] = _mover_as_of_label(_tm["as_of"], today)
        except Exception as e:
            app.logger.warning("Session movers processing failed: %s", e)

        context["after_hours_movers"] = None

        # Session-trade tags always; week-trades / watch / heatmap / scorecards
        # are either in this response (test clients) or /overview/below.
        _wk_tag_rows, context["all_user_tags"] = _user_leg_tags(
            current_user.id, tenant_ids)
        try:
            label_map = _tenant_label_map_for_user(current_user.id)
            fills = _split_day_fills(
                batch.get("today_trades", pd.DataFrame()),
                label_map=label_map,
                tag_rows=_wk_tag_rows,
                anchor=today,
            )
            context["trades_today"] = fills
        except Exception as e:
            app.logger.warning("Trades-today processing failed: %s", e)
            fills = context.get("trades_today") or {}

        if not defer_below:
            daily_changes_map = _apply_overview_below(
                context, batch,
                today=today, this_week=this_week,
                market_today=market_today, snap_cutoff=snap_cutoff,
                tenant_ids=tenant_ids,
                scorecard_week=scorecard_week,
            )
            today_syms = {s.upper() for s in (fills.get("symbols") or []) if s}
            for row in (context.get("trades_this_week") or {}).get("trades") or []:
                row["traded_today"] = str(row.get("symbol") or "").upper() in today_syms
        else:
            daily_changes_map = {}

        # First-week framing from the snapshot frame (already in the core
        # batch) so a deferred Overview still shows the banner without
        # waiting on the calendar query.
        try:
            snap_df = batch.get("snapshots", pd.DataFrame())
            snapshot_days = len(daily_changes_map)
            if snapshot_days == 0 and snap_df is not None and not snap_df.empty and "date" in snap_df.columns:
                snapshot_days = int(snap_df["date"].nunique())
            has_any_accounts = bool(user_accounts)
            if has_any_accounts and snapshot_days < 5 and not context.get("error"):
                context["building_history"] = {
                    "days": snapshot_days,
                    "day_number": max(snapshot_days, 0) + 1,
                    "facts": _build_this_is_you_facts(
                        context.get("today_strip") or [],
                        context.get("expiring_options") or [],
                        batch.get("style_snapshot"),
                    ),
                }
        except Exception:
            pass

        paper_known = _paper_known_symbols(batch)

    except _SkippedConnect:
        pass
    except Exception as e:
        context["error"] = str(e)

    if context.get("market_session") is None:
        context["market_session"] = _us_market_session()
        context["market_open_today"] = context["market_session"]["state"] == "open"

    context["today_snapshots_by_account"] = _separate_live_placeholders(
        context.get("today_snapshots_by_account") or [])
    context["today_pulse"] = _today_pulse(context.get("today_snapshots_by_account", []))
    context["today_snapshots_total"] = _today_totals(context.get("today_snapshots_by_account", []))

    # Hero "total" must anchor on the SAME close-based account value the
    # Account snapshot table totals to. Otherwise the page shows two
    # different totals: equity_snapshot.account_value is the LIVE broker
    # balance (latest sync — an after-hours mark when the page is opened
    # after the bell), while the snapshot table sums the close-based daily
    # snapshot. Close-based wins for the core number (pricing-precedence
    # rule: after-hours drift is surfaced only in After-hours movers, never
    # in core numbers). Falls back to the live equity_snapshot when no daily
    # snapshot exists yet (cold-start / freshly connected account).
    _snaps = context.get("today_snapshots_by_account") or []
    _total_row = context.get("today_snapshots_total")
    _hero_av = None
    if _total_row and _total_row.get("today_value") is not None:
        _hero_av = _total_row["today_value"]
    elif len(_snaps) == 1 and _snaps[0].get("today_value") is not None:
        _hero_av = _snaps[0]["today_value"]
    if _hero_av is None:
        _hero_av = (context.get("equity_snapshot") or {}).get("account_value")
    else:
        # Hero is the settled close. Live cash / invested % from
        # stg_account_balances is a different clock (intraday marks).
        # Replace that split with the equity-daily sleeve on the same
        # date, or blank it when the sleeve is missing or disagrees.
        _cash, _invested, _pct = _invested_from_close_sleeve(
            _hero_av,
            (context.get("close_sleeve") or {}).get("account_value"),
            (context.get("close_sleeve") or {}).get("cash_value"),
        )
        _eq = dict(context.get("equity_snapshot") or {})
        _eq["cash_balance"] = _cash
        _eq["invested_value"] = _invested
        _eq["pct_invested"] = _pct
        context["equity_snapshot"] = _eq
    context.pop("close_sleeve", None)
    context["hero_account_value"] = _hero_av
    _hero_display = None
    if _total_row and _total_row.get("display_value") is not None:
        _hero_display = _total_row["display_value"]
    elif len(_snaps) == 1 and _snaps[0].get("display_value") is not None:
        _hero_display = _snaps[0]["display_value"]
    elif _hero_av is not None:
        _hero_display = _whole_dollars(_hero_av)
    context["hero_display_value"] = _hero_display
    context["paper_only"] = False
    context["paper_aside"] = None
    context["paper_fills"] = []
    try:
        from app.paper_practice import paper_fill_notices
        context["paper_fills"] = paper_fill_notices(
            current_user.id, paper_known, scope_ids=tenant_ids,
        )
    except Exception as exc:
        app.logger.warning("overview paper fill notices failed: %s", exc)
    try:
        context["paper_only"], context["paper_aside"] = _paper_book_aside(
            current_user.id, tenant_ids,
        )
    except Exception as exc:
        app.logger.warning("paper aside failed: %s", exc)
    _book_row = _total_row or (_snaps[0] if len(_snaps) == 1 else None)
    _day = ((_book_row or {}).get("comparisons") or {}).get("day") or {}
    _week = ((_book_row or {}).get("comparisons") or {}).get("week") or {}
    context["overview_takeaway"] = _overview_takeaway(
        _day.get("delta_pct") if _day.get("has_data") else None,
        _week.get("delta_pct") if _week.get("has_data") else None,
        context.get("benchmark_snapshot"),
    )

    context["today_headline"] = _today_headline(
        context.get("today_pulse"),
        context.get("today_movers"),
        context.get("equity_snapshot"),
    )

    # NB: "Broker data as of" is now a GLOBAL freshness strip (base.html, fed
    # by `_inject_broker_data_freshness` in app/snaptrade.py) so it shows on
    # every page — no per-page context needed here.

    return render_template("weekly_review.html", **context)


@app.route("/overview/below")
@login_required
@_with_overview_cache_epoch
def overview_below():
    """Deferred Overview sections (watch, heatmap, scorecards, week trades).

    Same tenant-scoped SQL as ``build_daily_review_batch``'s below-fold
    keys so the query cache populated by the core page / warmer is reused.
    """
    from app.routes import _redirect_if_no_accounts, _tenant_label_map_for_user

    bounce = _redirect_if_no_accounts()
    if bounce:
        return bounce

    selected_account = request.args.get("account", "")
    tenant_ids = _tenants_for_scope(selected_account)
    tenant_filter = _tenant_sql_and(tenant_ids)
    user_accounts = _user_account_list()

    prof = get_user_profile(current_user.id) or {}
    user_tz = (prof.get("timezone") or "America/New_York").strip() or "America/New_York"
    today = _date_in_user_tz(user_tz)
    this_week = _iso_week_start(today)
    market_session = _us_market_session()
    market_today = _date_in_user_tz("America/New_York")
    session_date = _snapshot_as_of_date(today, market_session, et_today=market_today)
    scorecard_week = _iso_week_start(session_date)

    context = {
        "today": today,
        "review_date": session_date,
        "week_start": scorecard_week,
        "accounts": user_accounts or [],
        "selected_account": selected_account,
        "selected_tenant": request.args.get("tenant") or None,
        "selected_tenants": request.args.get("tenants") or None,
        "upcoming_earnings_this_week": [],
        "upcoming_earnings_next_week": [],
        "upcoming_ex_dividends": [],
        "expiring_options": [],
        "exit_verdicts_landed": [],
        "exit_verdicts_total": None,
        "exit_verdicts_pending": None,
        "open_option_record": None,
        "trades_this_week": {"trades": [], "count": 0, "opened_count": 0,
                             "closed_count": 0, "realized_pnl": 0.0,
                             "unrealized_pnl": 0.0, "has_any": False},
        "trades_week_is_prior": False,
        "trades_week_start": this_week,
        "all_user_tags": [],
        "account_breakdown": {"rows": [], "totals": None, "benchmarks": []},
        "calendar_grid": [],
        "calendar_weeks_back": DAILY_CALENDAR_WEEKS,
        "calendar_default_weeks": DAILY_CALENDAR_DEFAULT_WEEKS,
        "calendar_extra_weeks": max(0, DAILY_CALENDAR_WEEKS - DAILY_CALENDAR_DEFAULT_WEEKS),
        "daily_calendar_no_query_rows": True,
        "today_strip": [],
        "building_history": None,
        "overview_below_deferred": False,
        "overview_daily_in_fragment": True,
        "overview_performance_in_fragment": True,
    }

    try:
        client = get_bigquery_client()
        full = build_daily_review_batch(
            tenant_filter, today, this_week,
            trades_as_of=session_date, moves_as_of=session_date,
            attribution_week=scorecard_week)
        # positions is a core key; include it here so expiring-options on
        # the watch list can rebuild. The mover frames are also core keys and
        # prove the latest official close that is actually available. They
        # must be present here so the deferred fragment uses the same
        # movers-driven session rewind as the hero instead of letting the
        # heatmap / traded-session highlights advance to a newer nominal
        # weekday. These are L2 hits from the core request.
        keys = set(OVERVIEW_BELOW_KEYS) | {
            "positions", "today_trades",
            "today_moves", "today_options_moves",
        }
        batch = _bq_parallel(client, _slice_daily_review_batch(full, keys))
        for k in ("calendar", "weekly_trades", "attribution", "exit_verdicts",
                  "positions", "today_trades", "today_moves",
                  "today_options_moves"):
            df = batch.get(k)
            if df is not None and not df.empty and "account" in df.columns:
                batch[k] = _filter_df_by_tenant_ids(df, tenant_ids)
        if "today_trades" in batch:
            batch["today_trades"] = _filter_df_by_tenant_ids(
                batch["today_trades"], tenant_ids)

        try:
            strip, expiring = _build_open_position_strip(
                batch.get("positions", pd.DataFrame()),
                market_today,
            )
            context["today_strip"] = strip
            context["expiring_options"] = expiring
        except Exception as e:
            app.logger.warning("Overview below positions failed: %s", e)

        (
            snap_cutoff,
            rewound_trade_query,
            rewound_scorecard_week,
            rewound_attribution_query,
        ) = (
            _review_session_cutoff_and_trade_query(
                tenant_filter,
                today,
                market_session,
                session_date,
                batch,
                et_today=market_today,
            )
        )
        if rewound_trade_query is not None:
            rewound = _bq_parallel(
                client, {"today_trades": rewound_trade_query})
            batch["today_trades"] = _filter_df_by_tenant_ids(
                rewound.get("today_trades", pd.DataFrame()), tenant_ids)
        if rewound_attribution_query is not None:
            rewound = _bq_parallel(
                client, {"attribution": rewound_attribution_query})
            batch["attribution"] = _filter_df_by_tenant_ids(
                rewound.get("attribution", pd.DataFrame()), tenant_ids)
        scorecard_week = rewound_scorecard_week
        context["review_date"] = snap_cutoff
        context["week_start"] = scorecard_week
        _apply_overview_below(
            context, batch,
            today=today, this_week=this_week,
            market_today=market_today, snap_cutoff=snap_cutoff,
            tenant_ids=tenant_ids,
            scorecard_week=scorecard_week,
        )
        fills = _split_day_fills(
            batch.get("today_trades", pd.DataFrame()),
            label_map=_tenant_label_map_for_user(current_user.id),
            tag_rows=context.get("_wk_tag_rows") or [],
            anchor=today,
        )
        today_syms = {s.upper() for s in (fills.get("symbols") or []) if s}
        for row in (context.get("trades_this_week") or {}).get("trades") or []:
            row["traded_today"] = str(row.get("symbol") or "").upper() in today_syms
    except Exception as e:
        app.logger.warning("Overview below fragment failed: %s", e)

    return render_template("_overview_below.html", **context)


@app.route("/today")
@login_required
@skeleton_page
def today_view():
    """Live session: last-trade / last-sync numbers with a delay disclaimer.

    Official close lives on Overview (``weekly_review``). This page is the
    only surface that may describe an unfinished session as "today".
    """
    from app.routes import _redirect_if_no_accounts
    from app.snaptrade import post_close_broker_tenant_ids

    bounce = _redirect_if_no_accounts()
    if bounce:
        return bounce

    user_accounts = _user_account_list()
    selected_account = request.args.get("account", "")
    tenant_ids = _tenants_for_scope(selected_account)
    tenant_filter = _tenant_sql_and(tenant_ids)

    prof = get_user_profile(current_user.id) or {}
    user_tz = (prof.get("timezone") or "America/New_York").strip() or "America/New_York"
    today = _date_in_user_tz(user_tz)
    market_session = _us_market_session()

    from_upload = request.args.get("from_upload") == "1"
    from_sync = request.args.get("from_sync") == "1"
    # Stamp on Today, not Overview — home redirects to Overview, and
    # bumping there would zero the catch-up gap before this page loads.
    prior_visit = bump_review_visit(current_user.id, datetime.now(ZoneInfo("UTC")))
    since_anchor_dt = prior_visit.get("last_visit_at") if prior_visit else None

    context = {
        "title": "Today",
        "today": today,
        "review_date": today,
        "review_is_today": True,
        "user_timezone": user_tz,
        "accounts": user_accounts or [],
        "selected_account": selected_account,
        "selected_tenant": request.args.get("tenant") or None,
        "selected_tenants": request.args.get("tenants") or None,
        "error": None,
        "market_session": market_session,
        "session_is_live": _session_is_live(market_session),
        "last_close_date": _snapshot_as_of_date(today, market_session),
        "delay": _today_delay_copy(market_session),
        "today_movers": None,
        "after_hours_movers": None,
        "trades_today": {
            "trades": [], "cash": [], "count": 0, "net_cash": 0.0,
            "net_gl": 0.0, "symbols": [], "has_any": False,
        },
        "open_option_record": None,
        "covered_call_unwritten": None,
        "all_user_tags": [],
        "since_last_looked": None,
        "debug_lots": request.args.get("debug") == "lots",
    }

    try:
        client = get_bigquery_client()
        live = context["session_is_live"]
        if live:
            batch_queries = build_today_batch(tenant_filter, today)
            ah_tenants = post_close_broker_tenant_ids(current_user.id)
            if tenant_ids is not None:
                ah_tenants = {t for t in ah_tenants if t in set(tenant_ids)}
            after_hours_ready = (
                market_session.get("state") == "after_hours"
                and bool(ah_tenants)
            )
            if after_hours_ready:
                batch_queries["after_hours"] = AFTER_HOURS_MOVERS_QUERY.format(
                    tenant_filter=_tenant_sql_and(sorted(ah_tenants)))
        else:
            # Weekend / pre-market: do not replay last session as "today".
            # Positions + open options still feed the catch-up card.
            after_hours_ready = False
            batch_queries = {
                "today_trades": (
                    DAY_TRADES_QUERY.format(tenant_filter=tenant_filter),
                    bigquery.QueryJobConfig(query_parameters=[
                        bigquery.ScalarQueryParameter("day", "DATE", today),
                    ]),
                ),
                "positions": OPEN_POSITIONS_QUERY.format(
                    tenant_filter=tenant_filter),
                "open_options": _OPEN_OPTION_RECORD_QUERY.format(
                    tenant_filter=tenant_filter),
            }

        batch = _bq_parallel(client, batch_queries)

        for k in ("today_trades", "open_options", "cc_unwritten", "positions",
                  "today_options_moves"):
            df = batch.get(k)
            if df is not None and not df.empty:
                batch[k] = _filter_df_by_tenant_ids(df, tenant_ids)

        if live:
            context["today_movers"] = _build_today_movers(
                batch.get("today_moves", pd.DataFrame()),
                options_moves_df=batch.get("today_options_moves", pd.DataFrame()),
                dividends_df=batch.get("today_dividends", pd.DataFrame()),
                option_fills_df=batch.get("today_trades", pd.DataFrame()),
                session_date=today,
            )
            _tm = context["today_movers"]
            if _tm.get("as_of"):
                _tm["is_today"] = (_tm["as_of"] == today.isoformat())
                _tm["as_of_label"] = _mover_as_of_label(_tm["as_of"], today)
            else:
                _tm["is_today"] = True

            if after_hours_ready:
                context["after_hours_movers"] = _build_after_hours_movers(
                    batch.get("after_hours", pd.DataFrame()))
            context["open_option_record"] = _open_option_record(
                batch.get("open_options", pd.DataFrame()),
                _date_in_user_tz("America/New_York"))

        label_map = _tenant_label_map_for_user(current_user.id)
        _tag_rows, context["all_user_tags"] = _user_leg_tags(
            current_user.id, tenant_ids)
        context["trades_today"] = _split_day_fills(
            batch.get("today_trades", pd.DataFrame()),
            label_map=label_map, tag_rows=_tag_rows, anchor=today)
        if live:
            context["covered_call_unwritten"] = _covered_calls_without_short(
                batch.get("cc_unwritten", pd.DataFrame()), label_map)

        try:
            market_today = _date_in_user_tz("America/New_York")
            strip, expiring = _build_open_position_strip(
                batch.get("positions", pd.DataFrame()),
                market_today,
                open_contracts_df=batch.get("open_options"),
            )
            context["since_last_looked"] = _since_last_looked(
                client=client,
                tenant_filter=tenant_filter,
                prev_visit_dt=since_anchor_dt,
                today=today,
                today_strip=strip,
                expiring_options=expiring,
                user_tz=user_tz,
                force_show=from_upload or from_sync,
            )
        except Exception as e:
            app.logger.warning("Since-last-looked failed: %s", e)
    except Exception as e:
        app.logger.warning("Today page failed: %s", e)
        context["error"] = str(e)

    return render_template("today.html", **context)


# ═════════════════════════════════════════════════════════════════════════
# Time-machine: day detail (/daily-review/day/<YYYY-MM-DD>)
#
# The Daily Review answers "what happened TODAY" — including the fills
# placed today, not just mark-to-market on holdings. The heatmap already
# shows the day-over-day account swing for the last 12 weeks — but a red
# Tuesday three weeks ago was a dead pixel: no way to ask "what actually
# happened that day?". Every heatmap cell now links here. Today's cell
# redirects to Daily Review, which lists the same fill query for today.
#
# Scope decision (documented for the operator): the day page reports what
# the warehouse can answer PER-DAY with full fidelity —
#   • per-account value + day delta (mart_account_snapshots_enriched —
#     the same source as the heatmap cell, so the numbers always agree)
#   • every fill executed that day (stg_history)
#   • per-symbol OPTION P&L day moves (mart_daily_pnl delta, same
#     realize-on-close + MTM-while-open attribution as the charts)
#   • dividends paid that day (int_dividend_events)
#   • SPY / QQQ context for that session (public market data)
# It does NOT attempt per-symbol EQUITY $ impact for historical days: the
# warehouse has no per-day running share count per symbol (documented gap
# in mart_daily_pnl), and reconstructing FIFO holdings in a request
# handler is exactly the class of Flask-side computation AGENTS.md bans.
# The account-value delta already folds equity MTM into the total.
# ═════════════════════════════════════════════════════════════════════════

DAY_ACCOUNTS_QUERY = """
SELECT
    tenant_id, account, user_id, date,
    account_value,
    ROUND(delta_1d, 2) AS delta_1d
FROM `ccwj-dbt.analytics.mart_account_snapshots_enriched`
WHERE date = @day
  {tenant_filter}
"""

# Covered Call / Partially Covered Call names that currently hold ≥100
# shares with no open short call. Observation for Today's fill list —
# not a prompt to write. Friday expiry leaves stock on Monday with the
# CC label still on the books (NVDA) or a Closed CC + remaining shares
# (BE). Stock-only Buy and Hold with no CC history is excluded.
COVERED_CALL_UNWRITTEN_QUERY = """
WITH equity AS (
    SELECT
        tenant_id,
        ANY_VALUE(account) AS account,
        underlying_symbol AS symbol,
        SUM(quantity) AS shares
    FROM `ccwj-dbt.analytics.int_enriched_current`
    WHERE UPPER(TRIM(COALESCE(instrument_type, ''))) = 'EQUITY'
      AND quantity IS NOT NULL
      {tenant_filter}
    GROUP BY tenant_id, underlying_symbol
    HAVING SUM(quantity) >= 100
),
cc AS (
    SELECT DISTINCT tenant_id, symbol
    FROM `ccwj-dbt.analytics.positions_summary`
    WHERE strategy IN ('Covered Call', 'Partially Covered Call')
      {tenant_filter}
),
shorts AS (
    SELECT DISTINCT tenant_id, underlying_symbol AS symbol
    FROM `ccwj-dbt.analytics.int_option_contracts`
    WHERE status = 'Open'
      AND direction = 'Sold'
      AND UPPER(CAST(option_type AS STRING)) IN ('C', 'CALL')
      {tenant_filter}
)
SELECT
    e.tenant_id,
    e.account,
    e.symbol,
    ROUND(e.shares, 4) AS shares
FROM equity e
INNER JOIN cc
    ON (e.tenant_id IS NOT DISTINCT FROM cc.tenant_id)
   AND UPPER(TRIM(e.symbol)) = UPPER(TRIM(cc.symbol))
LEFT JOIN shorts s
    ON (e.tenant_id IS NOT DISTINCT FROM s.tenant_id)
   AND UPPER(TRIM(e.symbol)) = UPPER(TRIM(s.symbol))
WHERE s.symbol IS NULL
"""

# Fill-level trades for one calendar day. Shared by the time-machine
# day page AND Daily Review (`today_trades` in build_daily_review_batch)
# so today's fills and a past day's page can never drift.
#
# ``trade_date`` here is ``stg_history.trade_date`` after the dated
# step, which caps a close at the contract expiry. A cash settlement
# posted the next morning (seed Date 10/02, expiry 10/01) is the Oct 1
# session on Today, the day page, and the story — not the raw post.
def _select_contract_realized(rows):
    """One realized P&L per direction on an OCC.

    ``int_option_contracts`` emits a second grain row with
    ``realized_pnl`` 0 when the contract was opened before the history
    window. MAX() of that 0 and a real loss is 0. Grouping without
    ``direction`` drops a genuine long or short on the same OCC.
    Rank matches ``option_gl`` in ``DAY_TRADES_QUERY``: prefer the row
    that was not opened before history, then the larger absolute P&L.
    """
    best = {}
    for row in rows or []:
        realized = row.get("realized_pnl")
        try:
            if realized is None or pd.isna(realized):
                realized_n = None
            else:
                realized_n = float(realized)
        except (TypeError, ValueError):
            realized_n = None
        opened = bool(row.get("opened_before_history"))
        # Smaller wins: real history before the placeholder, then larger |pnl|.
        rank = (
            1 if opened else 0,
            0.0 if realized_n is None else -abs(realized_n),
        )
        key = (
            str(row.get("tenant_id") or ""),
            str(row.get("account") or ""),
            str(row.get("user_id") if row.get("user_id") is not None else ""),
            str(row.get("trade_symbol") or ""),
            str(row.get("direction") or ""),
        )
        prev = best.get(key)
        if prev is None or rank < prev[0]:
            best[key] = (rank, row)
    return [item[1] for item in best.values()]


# Option expiry / assignment / exercise date to option_expiry
# (int_option_contracts.realized_close_date = least(broker fill, expiry),
# plus OTM-at-expiry inference on Friday). Schwab posts the matching
# option_expired line T+1 (Friday expiry → Monday). Those Monday rows
# must not inflate Today's fill count: drop them from history-by-
# trade_date and UNION the contract rows onto the expiry session so
# Friday Overview / the Friday day page show them before Monday's sync.
DAY_TRADES_QUERY = """
WITH raw AS (
    -- Filter history first so {tenant_filter} stays unambiguous (the
    -- DRIP join also has tenant_id).
    SELECT
        tenant_id, account, user_id, trade_date, action, trade_symbol,
        underlying_symbol, description, quantity, price, amount, fees,
        instrument_type, option_expiry, source_id
    FROM `ccwj-dbt.analytics.stg_history`
    WHERE (
        trade_date = @day
        -- A same-day expiry's open has no close to cap back onto the
        -- session. The next one or two calendar days are the UTC date
        -- or the posting date of that expiry, not a new trade.
        OR (
            option_expiry = @day
            AND trade_date > @day
            AND trade_date <= DATE_ADD(@day, INTERVAL 2 DAY)
            AND action IN (
                'option_buy_to_open', 'option_sell_to_open',
                'option_buy_to_close', 'option_sell_to_close'
            )
        )
    )
      AND action != 'dividend'  -- dividends render from int_dividend_events
      -- Lifecycle settlements are attributed on expiry, not the T+1 post.
      AND action NOT IN (
          'option_expired', 'option_assigned', 'option_exercised')
      {tenant_filter}
),
fills AS (
    -- DRIP reinvestments are not trades the user placed. Quantity is
    -- in the join so a same-day real buy next to a fractional DRIP
    -- is not dropped.
    SELECT r.*
    FROM raw r
    LEFT JOIN `ccwj-dbt.analytics.int_drip_fills` d
        ON  (r.tenant_id IS NOT DISTINCT FROM d.tenant_id)
        AND r.account = d.account
        AND (r.user_id IS NOT DISTINCT FROM d.user_id)
        AND r.trade_date = d.trade_date
        AND r.underlying_symbol = d.underlying_symbol
        AND ABS(COALESCE(r.quantity, 0) - COALESCE(d.quantity, 0)) < 1e-9
    WHERE d.matched_ex_div_date IS NULL
),
equity_gl AS (
    SELECT
        tenant_id, account, user_id, symbol,
        quantity AS sell_qty, sell_proceeds, realized_pnl
    FROM `ccwj-dbt.analytics.int_closed_equity_legs`
    WHERE close_date = @day
      AND description = 'Equity Sold'
      {tenant_filter}
),
option_realized_day AS (
    -- Incremental realized result for this session. A contract reduced on
    -- several dates has one daily row per date; int_option_contracts holds
    -- only the cumulative result and latest close date.
    SELECT
        tenant_id, account, user_id, trade_symbol,
        SUM(pnl_today) AS realized_pnl
    FROM `ccwj-dbt.analytics.int_option_contract_daily_pnl`
    WHERE date = @day
      AND is_realized_close
      {tenant_filter}
    GROUP BY 1, 2, 3, 4
),
active_option_closed AS (
    -- Lifetime BTC/STC quantity.  A contract can be partially closed and
    -- have only the remainder expire or settle on @day; contracts_closed
    -- includes both kinds and would label the entire opening quantity as
    -- Expired without subtracting these active closes.
    SELECT
        tenant_id, account, user_id, trade_symbol,
        SUM(ABS(COALESCE(quantity, 0))) AS active_closed_qty
    FROM `ccwj-dbt.analytics.stg_history`
    WHERE action IN ('option_buy_to_close', 'option_sell_to_close')
      AND trade_date <= @day
      {tenant_filter}
    GROUP BY 1, 2, 3, 4
),
contract_rows AS (
    -- int_option_contracts can emit more than one row for an OCC/direction
    -- (for example, a real contract beside an opened-before-history
    -- placeholder). Joining all of them repeats every close fill and
    -- settlement. Keep the same winner used by
    -- ``_select_contract_realized`` while retaining both directions when
    -- a genuine long and short share one OCC.
    SELECT * EXCEPT (rn)
    FROM (
        SELECT
            c.*,
            ROW_NUMBER() OVER (
                PARTITION BY
                    c.tenant_id, c.account, c.user_id,
                    c.trade_symbol, c.direction
                ORDER BY
                    IF(COALESCE(c.opened_before_history, FALSE), 1, 0),
                    ABS(COALESCE(c.realized_pnl, 0)) DESC
            ) AS rn
        FROM `ccwj-dbt.analytics.int_option_contracts` c
        WHERE TRUE
          {tenant_filter}
    )
    WHERE rn = 1
),
option_gl AS (
    -- Active closes (BTC/STC) only. Expiry/assignment/exercise come
    -- from the settlements UNION. The fill join picks the direction.
    SELECT
        d.tenant_id, d.account, d.user_id, d.trade_symbol,
        c.direction, d.realized_pnl
    FROM option_realized_day d
    JOIN contract_rows c
      ON (d.tenant_id IS NOT DISTINCT FROM c.tenant_id)
     AND d.account = c.account
     AND (d.user_id IS NOT DISTINCT FROM c.user_id)
     AND d.trade_symbol = c.trade_symbol
),
history_rows AS (
    SELECT
        f.tenant_id, f.account, f.user_id, f.trade_date, f.action,
        f.trade_symbol, f.underlying_symbol, f.description, f.quantity,
        f.price, f.amount, f.fees, f.instrument_type, f.option_expiry,
        f.source_id,
        CASE
            WHEN f.action IN ('equity_sell', 'equity_sell_short')
                THEN e.realized_pnl
            WHEN f.action IN (
                'option_buy_to_close', 'option_sell_to_close')
                THEN o.realized_pnl
            ELSE CAST(NULL AS FLOAT64)
        END AS realized_pnl,
        CASE
            WHEN f.action IN ('option_sell_to_open', 'option_buy_to_close')
                THEN 'Sold'
            WHEN f.action IN ('option_buy_to_open', 'option_sell_to_close')
                THEN 'Bought'
            ELSE CAST(NULL AS STRING)
        END AS direction
    FROM fills f
    LEFT JOIN equity_gl e
        ON (f.tenant_id IS NOT DISTINCT FROM e.tenant_id)
        AND f.account = e.account
        AND (f.user_id IS NOT DISTINCT FROM e.user_id)
        AND f.underlying_symbol = e.symbol
        AND ABS(COALESCE(f.quantity, 0) - COALESCE(e.sell_qty, 0)) < 0.011
        AND ABS(COALESCE(f.amount, 0) - COALESCE(e.sell_proceeds, 0)) < 1.0
    LEFT JOIN option_gl o
        ON (f.tenant_id IS NOT DISTINCT FROM o.tenant_id)
        AND f.account = o.account
        AND (f.user_id IS NOT DISTINCT FROM o.user_id)
        AND f.trade_symbol = o.trade_symbol
        AND (
            (f.action = 'option_buy_to_close' AND o.direction = 'Sold')
            OR (f.action = 'option_sell_to_close' AND o.direction = 'Bought')
        )
),
settlements AS (
    -- Closed via expiry / assignment / exercise (including OTM
    -- inference and calendar-close before the Monday broker line).
    -- close_type 'Closed' is a BTC/STC — already in history_rows.
    SELECT
        c.tenant_id,
        c.account,
        c.user_id,
        c.realized_close_date AS trade_date,
        CASE
            WHEN c.close_type = 'Assigned' THEN 'option_assigned'
            WHEN c.close_type = 'Exercised' THEN 'option_exercised'
            WHEN c.close_type = 'Settled at expiry (est.)' THEN 'option_settled_est'
            ELSE 'option_expired'
        END AS action,
        c.trade_symbol,
        c.underlying_symbol,
        CAST(NULL AS STRING) AS description,
        GREATEST(
            COALESCE(
                NULLIF(
                    CASE
                        WHEN c.direction = 'Sold'
                            THEN c.contracts_sold_to_open
                        ELSE c.contracts_bought_to_open
                    END,
                    0
                ),
                NULLIF(c.contracts_closed, 0),
                0
            ) - COALESCE(a.active_closed_qty, 0),
            0
        ) AS quantity,
        CAST(NULL AS FLOAT64) AS price,
        CAST(0 AS FLOAT64) AS amount,
        CAST(0 AS FLOAT64) AS fees,
        CASE
            WHEN UPPER(CAST(c.option_type AS STRING)) IN ('P', 'PUT')
                THEN 'Put'
            ELSE 'Call'
        END AS instrument_type,
        c.option_expiry,
        CAST(NULL AS STRING) AS source_id,
        d.realized_pnl,
        c.direction
    FROM contract_rows c
    JOIN option_realized_day d
      ON (c.tenant_id IS NOT DISTINCT FROM d.tenant_id)
     AND c.account = d.account
     AND (c.user_id IS NOT DISTINCT FROM d.user_id)
     AND c.trade_symbol = d.trade_symbol
    LEFT JOIN active_option_closed a
      ON (c.tenant_id IS NOT DISTINCT FROM a.tenant_id)
     AND c.account = a.account
     AND (c.user_id IS NOT DISTINCT FROM a.user_id)
     AND c.trade_symbol = a.trade_symbol
    WHERE c.realized_close_date = @day
      AND c.status = 'Closed'
      AND (
            c.close_type IN (
                'Expired', 'ExpiredOTM', 'Assigned', 'Exercised',
                'Settled at expiry (est.)')
            OR (
                c.close_type IS NULL
                AND c.option_expiry = c.realized_close_date
            )
          )
),
combined AS (
    SELECT * FROM history_rows
    UNION ALL
    SELECT * FROM settlements
),
-- Chapter open_date so session fills can carry the same +tag control as
-- Trades this week (tags are keyed on tenant + symbol + leg_open_date).
-- last_activity_date is today for Open legs, so a Friday fill still
-- matches the live chapter when Overview is rendered on Monday.
legs AS (
    SELECT
        tenant_id,
        symbol,
        open_date,
        ROW_NUMBER() OVER (
            PARTITION BY tenant_id, symbol
            ORDER BY open_date DESC
        ) AS rn
    FROM `ccwj-dbt.analytics.int_position_legs`
    WHERE open_date <= @day
      AND last_activity_date >= @day
      {tenant_filter}
)
SELECT
    c.tenant_id, c.account, c.user_id, c.trade_date, c.action, c.trade_symbol,
    c.underlying_symbol, c.description, c.quantity, c.price, c.amount,
    c.fees, c.instrument_type, c.option_expiry, c.source_id, c.realized_pnl,
    c.direction,
    l.open_date AS leg_open_date,
    s.strategy
FROM combined c
LEFT JOIN legs l
    ON (c.tenant_id IS NOT DISTINCT FROM l.tenant_id)
   AND UPPER(TRIM(c.underlying_symbol)) = UPPER(TRIM(l.symbol))
   AND l.rn = 1
LEFT JOIN (
    SELECT
        tenant_id,
        trade_symbol,
        ANY_VALUE(strategy) AS strategy
    FROM `ccwj-dbt.analytics.int_strategy_classification`
    WHERE trade_symbol IS NOT NULL
      {tenant_filter}
    GROUP BY 1, 2
) s
    ON (c.tenant_id IS NOT DISTINCT FROM s.tenant_id)
   AND c.trade_symbol = s.trade_symbol
ORDER BY c.underlying_symbol, ABS(c.amount) DESC
"""

# Same contract grain as TODAY_OPTIONS_MOVES_QUERY, but only rows whose
# latest date IS @day. A stale last row before a gap is not this day.
DAY_OPTIONS_MOVES_QUERY = _option_moves_sql("@day", on_exact_day=True)

DAY_DIVIDENDS_QUERY = """
SELECT
    symbol,
    ROUND(SUM(amount), 2) AS amount
FROM `ccwj-dbt.analytics.int_dividend_events`
WHERE trade_date = @day
  {tenant_filter}
GROUP BY symbol
HAVING ABS(amount) >= 0.01
ORDER BY amount DESC
"""

# Public market data (SPY/QQQ session context) — no tenant column exists and
# none is needed; do NOT run this frame through the tenant filter (it would
# fail closed to empty — see bigquery-tenant-isolation rule, point 4).
DAY_MARKET_QUERY = """
WITH px AS (
    SELECT symbol, date, ANY_VALUE(close_price) AS close_price
    FROM `ccwj-dbt.analytics.stg_daily_prices`
    WHERE symbol IN ('SPY', 'QQQ')
      AND close_price IS NOT NULL AND close_price > 0
      AND date BETWEEN DATE_SUB(@day, INTERVAL 10 DAY) AND @day
    GROUP BY symbol, date
),
ranked AS (
    SELECT *,
        ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY date DESC) AS rn
    FROM px
)
SELECT
    cur.symbol,
    cur.close_price,
    prev.close_price AS prev_close,
    ROUND(SAFE_DIVIDE(cur.close_price - prev.close_price, prev.close_price) * 100, 2) AS pct_change
FROM ranked cur
LEFT JOIN ranked prev ON cur.symbol = prev.symbol AND prev.rn = 2
WHERE cur.rn = 1 AND cur.date = @day
"""

_DAY_ACTION_VERBS = {
    "equity_buy": "Bought",
    "equity_sell": "Sold",
    "equity_sell_short": "Sold short",
    "option_sell_to_open": "Sold to open",
    "option_buy_to_open": "Bought to open",
    "option_buy_to_close": "Bought to close",
    "option_sell_to_close": "Sold to close",
    "option_expired": "Expired",
    "option_settled_est": "Settled at expiry (est.)",
    "option_assigned": "Assigned",
    "option_exercised": "Exercised",
    "margin_interest": "Margin interest",
    "credit_interest": "Interest",
    "adr_fee": "ADR fee",
    "cash_transfer": "Cash transfer",
}

_DAY_ACTION_SHORT = {
    "equity_buy": "Buy",
    "equity_sell": "Sell",
    "equity_sell_short": "Short",
    "option_sell_to_open": "STO",
    "option_buy_to_open": "BTO",
    "option_buy_to_close": "BTC",
    "option_sell_to_close": "STC",
    "option_expired": "Expired",
    "option_settled_est": "Settled",
    "option_assigned": "Assigned",
    "option_exercised": "Exercised",
    "margin_interest": "Interest",
    "credit_interest": "Interest",
    "adr_fee": "Fee",
    "cash_transfer": "Cash",
}

_TRADE_ACTIONS = {
    "equity_buy", "equity_sell", "equity_sell_short",
    "option_sell_to_open", "option_buy_to_open",
    "option_buy_to_close", "option_sell_to_close",
    "option_expired", "option_assigned", "option_exercised",
    "option_settled_est",
}

_CLOSE_ACTIONS = {
    "equity_sell", "equity_sell_short",
    "option_buy_to_close", "option_sell_to_close",
    "option_expired", "option_assigned", "option_exercised",
    "option_settled_est",
}


def _finite_or_none(val):
    if val is None:
        return None
    try:
        if pd.isna(val):
            return None
    except (TypeError, ValueError):
        pass
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


_SETTLEMENT_ACTIONS = frozenset({
    "option_expired", "option_assigned", "option_exercised",
    "option_settled_est",
})
_OPTION_RESULT_ACTIONS = frozenset({
    "option_buy_to_close", "option_sell_to_close",
}) | _SETTLEMENT_ACTIONS


def _option_close_result_key(row):
    action = str(row.get("action") or "")
    trade_symbol = str(row.get("trade_symbol") or "").strip().upper()
    if action not in _OPTION_RESULT_ACTIONS or not trade_symbol:
        return None
    return (
        str(row.get("tenant_id") or "").strip(),
        str(row.get("account") or ""),
        trade_symbol,
        _coerce_date(row.get("trade_date")),
    )


def _option_close_result_owners(trades_df):
    """One display owner for a contract's daily realized result.

    The mart's result is contract/day grain, while the activity table can
    contain several partial fills plus an expiry/assignment row.  Prefer the
    settlement row, then the first active close, independent of query order.
    """
    owners = {}
    represented = set()
    if trades_df is None or getattr(trades_df, "empty", True):
        return owners, represented
    ranks = {}
    for ordinal, (_, row) in enumerate(trades_df.iterrows()):
        if _is_late_option_settlement(row):
            continue
        key = _option_close_result_key(row)
        if key is None or _finite_or_none(row.get("realized_pnl")) is None:
            continue
        represented.add(key)
        action = str(row.get("action") or "")
        rank = (0 if action in _SETTLEMENT_ACTIONS else 1, ordinal)
        if key not in ranks or rank < ranks[key]:
            ranks[key] = rank
            owners[key] = ordinal
    return owners, represented


def _is_drip_fill(row):
    """True when this fill is a broker dividend reinvestment, not a placed trade."""
    if str(row.get("action") or "") == "dividend_reinvest":
        return True
    flag = row.get("is_dividend_reinvestment")
    try:
        if pd.isna(flag):
            return False
    except (TypeError, ValueError):
        pass
    return bool(flag)


def _is_late_option_settlement(row):
    """True when this is a T+1 broker expiry/assignment/exercise line.

    Friday OTM/assignment is already realized on ``option_expiry`` (warehouse
    ``realized_close_date``). Schwab posts the matching ``option_expired``
    (etc.) on Monday. That Monday row is bookkeeping, not a new session
    event — drop it so Today does not count Friday's expiry as today's fill.
    """
    if str(row.get("action") or "") not in _SETTLEMENT_ACTIONS:
        return False
    expiry = _coerce_date(row.get("option_expiry"))
    trade_date = _coerce_date(row.get("trade_date"))
    if expiry is None or trade_date is None:
        return False
    return expiry < trade_date


_CC_UNWRITTEN_LIMIT = 8


def _covered_calls_without_short(df, label_map=None, limit=_CC_UNWRITTEN_LIMIT):
    """Covered Call names holding ≥100 shares with no open short call.

    Observational only — Today uses this under Trades to note stock that
    is no longer covered, not to suggest writing a call. Collapses to
    one row per symbol (shares summed) so a shared ticker across
    accounts is one name.
    """
    if df is None or df.empty:
        return None
    label_map = label_map or {}
    by_sym = {}
    for _, r in df.iterrows():
        sym = str(r.get("symbol") or "").strip().upper()
        if not sym:
            continue
        try:
            shares = float(r.get("shares") or 0)
        except (TypeError, ValueError):
            shares = 0.0
        if shares < 100:
            continue
        tid = str(r.get("tenant_id") or "").strip()
        acct = label_map.get(tid, str(r.get("account") or "").strip())
        slot = by_sym.setdefault(
            sym, {"symbol": sym, "shares": 0.0, "accounts": []})
        slot["shares"] += shares
        if acct and acct not in slot["accounts"]:
            slot["accounts"].append(acct)
    rows = sorted(by_sym.values(), key=lambda x: -x["shares"])[:limit]
    if not rows:
        return None
    for row in rows:
        sh = row["shares"]
        row["shares"] = int(round(sh)) if abs(sh - round(sh)) < 1e-6 else round(sh, 2)
    return {"rows": rows}


def _user_leg_tags(user_id, tenant_ids):
    """Postgres leg tags + distinct names for the +tag autocomplete."""
    try:
        from app.models import (
            get_all_leg_tags_for_user,
            get_distinct_tags_for_user,
        )
        return (
            get_all_leg_tags_for_user(user_id, tenant_ids) or [],
            get_distinct_tags_for_user(user_id) or [],
        )
    except Exception:
        return [], []


def _attach_fill_tags(trades, tag_rows):
    """Stamp each fill with tags on the matching position chapter."""
    from app.routes import _tags_for_leg_range
    for row in trades or []:
        od = row.get("leg_open_date")
        if not od or not row.get("tenant_id") or not row.get("symbol"):
            row["tags"] = []
            continue
        hi = row.get("trade_date") or od
        row["tags"] = _tags_for_leg_range(
            tag_rows or [], row.get("tenant_id"), od, hi,
            symbol=row.get("symbol"))


def _split_day_fills(trades_df, label_map=None, tag_rows=None, anchor=None):
    """Turn a ``DAY_TRADES_QUERY`` frame into fill rows.

    Shared by Daily Review (today) and the time-machine day page. Trade
    actions (buys/sells/option lifecycle) go in ``trades``; interest,
    fees, and cash transfers go in ``cash``. ``count`` / ``net_cash``
    cover the trade fills only — a deposit shouldn't look like a trade.
    The dollar column is realized G/L (sale vs cost), not fill cash.
    Opens and unmatched closes render as ``None`` (em dash).

    ``net_gl`` is always the sum of known rows. ``gl_complete`` is true
    only when every close matched, so callers never present that subtotal
    as a complete session result.

    Returns ``{trades, cash, count, net_cash, net_gl, gl_complete,
    symbols, has_any}``.
    """
    empty = {
        "trades": [], "cash": [], "count": 0, "fill_count": 0, "roll_count": 0,
        "net_cash": 0.0, "net_gl": 0.0, "has_gl": False,
        "gl_complete": False, "has_unmatched_gl": False,
        "symbols": [], "has_any": False,
    }
    if trades_df is None or trades_df.empty:
        return empty
    label_map = label_map or {}
    trade_rows, cash_rows = [], []
    symbols = []
    seen_sym = set()
    # DAY_TRADES_QUERY joins one incremental daily option result to every
    # close row for that contract.  Keep every activity row, but assign the
    # result once.  When a partial BTC/STC and the residual settlement share
    # the day, the lifecycle row owns the result: it is the event that
    # completes realize-on-close for the contract.
    option_result_owners, represented_option_results = (
        _option_close_result_owners(trades_df)
    )
    has_unmatched_gl = False
    net_cash = 0.0
    for row_ordinal, (_, r) in enumerate(trades_df.iterrows()):
        if _is_drip_fill(r):
            continue
        if _is_late_option_settlement(r):
            continue
        action = str(r.get("action") or "")
        qty = r.get("quantity")
        price = r.get("price")
        if action in (
            "option_expired", "option_assigned", "option_exercised",
            "option_settled_est",
        ):
            price = None
        amount = float(r.get("amount") or 0)
        realized = (
            _finite_or_none(r.get("realized_pnl"))
            if action in _CLOSE_ACTIONS else None
        )
        symbol = str(r.get("underlying_symbol") or "").strip()
        tenant_id = str(r.get("tenant_id") or "").strip()
        trade_symbol = str(r.get("trade_symbol") or "").strip()
        trade_date = _coerce_date(r.get("trade_date"))
        realized_deduped = False
        option_close_key = _option_close_result_key(r)
        if option_close_key is not None:
            owner = option_result_owners.get(option_close_key)
            if owner is not None and owner != row_ordinal:
                realized = None
                realized_deduped = True
            elif realized is None and option_close_key in represented_option_results:
                # This row's result is deliberately shown on another close
                # row for the same contract/day, not missing from the mart.
                realized_deduped = True
        # Opens legitimately have no realized result. A close with no
        # matching warehouse result is different: its em dash means any
        # aggregate would be only a partial subtotal. Duplicate partial
        # option fills are already represented by the first contract row.
        if (
            action in (_CLOSE_ACTIONS - {"equity_sell_short"})
            and realized is None
            and not realized_deduped
        ):
            has_unmatched_gl = True
        direction = ""
        if "direction" in r.index:
            raw_dir = r.get("direction")
            try:
                if pd.isna(raw_dir):
                    raw_dir = None
            except (TypeError, ValueError):
                pass
            if raw_dir:
                direction = str(raw_dir).strip()
        row = {
            "verb": _DAY_ACTION_VERBS.get(action, "Activity"),
            "verb_short": _DAY_ACTION_SHORT.get(
                action, _DAY_ACTION_VERBS.get(action, "Activity")
            ),
            "action": action,
            "symbol": symbol,
            "trade_symbol": trade_symbol,
            "description": str(r.get("description") or "").strip(),
            "quantity": float(qty) if pd.notna(qty) else None,
            "price": float(price) if pd.notna(price) else None,
            "cash_amount": amount,
            "realized_pnl": realized,
            "amount": realized if action in _TRADE_ACTIONS else amount,
            "tenant_id": tenant_id,
            "account": label_map.get(tenant_id, str(r.get("account") or "")),
            "is_option": action.startswith("option_"),
            "direction": direction,
            "strategy": (
                ""
                if "strategy" not in getattr(r, "index", ())
                or pd.isna(r.get("strategy"))
                else str(r.get("strategy") or "").strip()
            ),
            "leg_open_date": _coerce_date(r.get("leg_open_date")),
            "trade_date": trade_date,
        }
        if action in _TRADE_ACTIONS:
            trade_rows.append(row)
            net_cash += amount
            key = symbol.upper()
            if key and key not in seen_sym:
                seen_sym.add(key)
                symbols.append(symbol)
        else:
            cash_rows.append(row)
    grouped = _group_day_spreads(
        _group_day_open_and_settle(_group_day_rolls(trade_rows, anchor=anchor))
    )
    _attach_fill_tags(grouped, tag_rows)
    net_gl = 0.0
    has_gl = False
    for row in grouped:
        gl = _finite_or_none(row.get("realized_pnl"))
        if gl is not None:
            net_gl += gl
        if row.get("amount") is not None:
            has_gl = True
    return {
        "trades": grouped,
        "cash": cash_rows,
        "count": len(grouped),
        "fill_count": len(trade_rows),
        "roll_count": sum(1 for r in grouped if r.get("is_roll")),
        "net_cash": round(net_cash, 2),
        "net_gl": round(net_gl, 2),
        "has_gl": has_gl,
        "gl_complete": has_gl and not has_unmatched_gl,
        "has_unmatched_gl": has_unmatched_gl,
        "symbols": symbols,
        "has_any": bool(trade_rows or cash_rows),
    }


def _day_option_rows(options_df, fills_df, day):
    """Option mover tiles for one past session, in Overview's units.

    Same lot split and open/closed caption as the Overview movers card.
    ``display_impact`` is the whole-dollar tile. ``total`` is the sum of
    those tiles, so a total row matches the cells and the header.
    """
    rolled = []
    if options_df is not None and not getattr(options_df, "empty", True):
        rolled, _opt_as_of = _rollup_option_moves(options_df)
    iso = day.isoformat()
    opts = []
    for row in rolled:
        if row.get("_iso") != iso:
            continue
        item = dict(row)
        item.pop("_iso", None)
        opts.append(item)
    adjusted, _impact, _as_of = _apply_same_day_option_lots(opts, fills_df, day)
    rows = []
    for tile in adjusted or []:
        shown = _whole_dollars(tile.get("dollar_impact"))
        # Same floor as the mover card: a tile that rounds to $0 is noise.
        if not shown:
            continue
        rows.append({
            "symbol": tile.get("symbol") or "",
            "impact": tile.get("dollar_impact"),
            "display_impact": shown,
            "detail": tile.get("contract_detail") or "",
            "caption": tile.get("option_caption") or "",
        })
    total = sum(row["display_impact"] for row in rows) if rows else None
    return rows, total


def _adjacent_weekday(d, step):
    """Next/previous Mon-Fri date from ``d`` (step = +1 / -1)."""
    d = d + timedelta(days=step)
    while d.weekday() >= 5:
        d = d + timedelta(days=step)
    return d


@app.route("/daily-review/day/<day_str>")
@login_required
def day_detail(day_str):
    """Time-machine drill-down: everything that happened on one past day."""
    from app.routes import _redirect_if_no_accounts

    bounce = _redirect_if_no_accounts()
    if bounce:
        return bounce

    try:
        day = date.fromisoformat(day_str)
    except ValueError:
        abort(404)

    prof = get_user_profile(current_user.id) or {}
    user_tz = (prof.get("timezone") or "America/New_York").strip() or "America/New_York"
    today = _date_in_user_tz(user_tz)
    if day >= today:
        # Calendar today (and the future) belong on the live /today page.
        return redirect(url_for(
            "today_view",
            account=request.args.get("account") or None,
            tenant=request.args.get("tenant") or None,
            tenants=request.args.get("tenants") or None,
        ))

    selected_account = request.args.get("account", "")
    selected_tenant = request.args.get("tenant") or None
    selected_tenants = request.args.get("tenants") or None
    tenant_ids = _tenants_for_scope(selected_account)
    tenant_filter = _tenant_sql_and(tenant_ids)

    client = get_bigquery_client()
    cfg = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("day", "DATE", day),
    ])
    batch = _bq_parallel(client, {
        "accounts": (DAY_ACCOUNTS_QUERY.format(tenant_filter=tenant_filter), cfg),
        "trades": (DAY_TRADES_QUERY.format(tenant_filter=tenant_filter), cfg),
        "options": (DAY_OPTIONS_MOVES_QUERY.format(tenant_filter=tenant_filter), cfg),
        "dividends": (DAY_DIVIDENDS_QUERY.format(tenant_filter=tenant_filter), cfg),
        "market": (DAY_MARKET_QUERY, cfg),
    })

    # ── Per-account value + delta ─────────────────────────────────────
    accounts_df = _filter_df_by_tenant_ids(batch["accounts"], tenant_ids)
    label_map = _tenant_label_map_for_user(current_user.id)
    account_rows = []
    total_value = 0.0
    total_delta = 0.0
    delta_seen = False
    for _, r in accounts_df.sort_values("account_value", ascending=False).iterrows():
        value = float(r.get("account_value") or 0)
        raw_delta = r.get("delta_1d")
        try:
            delta = None if raw_delta is None or pd.isna(raw_delta) else float(raw_delta)
        except (TypeError, ValueError):
            delta = None
        prev_value = (value - delta) if delta is not None else None
        account_rows.append({
            "tenant_id": str(r.get("tenant_id") or ""),
            "label": _privacy_account_label(
                label_map.get(str(r.get("tenant_id") or ""), str(r.get("account") or "")),
                str(r.get("tenant_id") or ""),
            ),
            "value": value,
            "delta": delta,
            "display_value": _whole_dollars(value),
            "display_delta": _whole_dollars(delta),
            "delta_pct": (
                (delta / prev_value * 100)
                if delta is not None and prev_value
                else None
            ),
        })
        total_value += value
        if delta is not None:
            total_delta += delta
            delta_seen = True
    if not delta_seen:
        total_delta = None
        total_delta_pct = None
    else:
        prev_total = total_value - total_delta
        total_delta_pct = (total_delta / prev_total * 100) if prev_total else None
    display_total_value = _sum_ints(row.get("display_value") for row in account_rows)
    display_total_delta = _sum_ints(row.get("display_delta") for row in account_rows)

    # ── Fills that day ────────────────────────────────────────────────
    trades_df = _filter_df_by_tenant_ids(batch["trades"], tenant_ids)
    fills = _split_day_fills(trades_df, label_map, anchor=today)
    trade_rows = fills["trades"]
    cash_rows = fills["cash"]

    # ── Option day moves / dividends ──────────────────────────────────
    # Same lot split and open/closed caption as Overview movers. SQL is
    # already tenant-scoped; the frame filter is the second layer.
    # Dividends are a symbol aggregate (no tenant_id to filter again);
    # {tenant_filter} in DAY_DIVIDENDS_QUERY is the scope.
    options_df = _filter_df_by_tenant_ids(batch["options"], tenant_ids)
    option_rows, option_total = _day_option_rows(options_df, trades_df, day)

    dividends_df = batch["dividends"]
    dividend_rows = [
        {"symbol": str(r.get("symbol") or ""), "amount": float(r.get("amount") or 0)}
        for _, r in dividends_df.iterrows()
    ] if dividends_df is not None and not dividends_df.empty else []
    dividend_total = (
        round(sum(row["amount"] for row in dividend_rows), 2)
        if dividend_rows else None
    )

    market_rows = []
    market_df = batch["market"]
    if not market_df.empty:
        for _, r in market_df.iterrows():
            market_rows.append({
                "symbol": str(r.get("symbol") or ""),
                "close": float(r.get("close_price") or 0),
                "pct": float(r.get("pct_change")) if pd.notna(r.get("pct_change")) else None,
            })

    prev_day = _adjacent_weekday(day, -1)
    next_day = _adjacent_weekday(day, +1)
    has_any = bool(account_rows or trade_rows or cash_rows or option_rows or dividend_rows)

    return render_template(
        "day_detail.html",
        title=_session_date_label(day, "long", today),
        day=day,
        today=today,
        day_label=day.strftime("%A, %B %-d, %Y"),
        is_weekend=day.weekday() >= 5,
        prev_day=prev_day,
        next_day=next_day if next_day < today else None,
        selected_account=selected_account,
        selected_tenant=selected_tenant,
        selected_tenants=selected_tenants,
        user_accounts=_user_account_list(),
        account_rows=account_rows,
        total_value=total_value,
        total_delta=total_delta,
        display_total_value=display_total_value,
        display_total_delta=display_total_delta,
        total_delta_pct=total_delta_pct,
        trade_rows=trade_rows,
        cash_rows=cash_rows,
        net_cash=fills.get("net_cash") or 0,
        net_gl=fills.get("net_gl") or 0,
        has_gl=bool(fills.get("has_gl")),
        gl_complete=bool(fills.get("gl_complete")),
        option_rows=option_rows,
        option_total=option_total,
        dividend_rows=dividend_rows,
        dividend_total=dividend_total,
        market_rows=market_rows,
        has_any=has_any,
    )
