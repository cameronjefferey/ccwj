"""
Strategies — are you getting better or worse?

Process-focused view: trend over time, DTE/moneyness sweet spots, execution
consistency. Reads from dbt marts; Flask does light assembly, not computation.
"""
from flask import render_template, request
from flask_login import login_required, current_user
from google.cloud import bigquery
import pandas as pd

from app import app
from app.bigquery_client import get_bigquery_client
from app.extensions import limiter
from app.query_cache import cached_query_df
from app.models import is_admin


def _user_account_list():
    from app.routes import _user_account_list as _routes_user_account_list
    return _routes_user_account_list()


from app.routes import (  # noqa: E402
    _tenants_for_scope,
    _tenant_sql_and,
    _filter_df_by_tenant_ids,
)


# Same grain as /positions (positions_summary), including blank strategy.
# The performance mart drops those rows, so the hero must not be the
# sum of the cards. Filtered in Python like every other tenant frame.
BOOK_TOTALS_QUERY = """
SELECT
  tenant_id,
  realized_pnl,
  unrealized_pnl,
  total_dividend_income,
  total_return
FROM `ccwj-dbt.analytics.positions_summary`
WHERE 1=1 {tenant_filter}
"""

# A holding is not an options strategy. Cards keep the dollars and drop
# the "New" / avg-hold treatment that belongs on round-trip trades.
HOLDING_STRATEGIES = frozenset({"Buy and Hold", "Dividend", "Crypto"})
# These cards count the share round as well as the calls. A days-to-
# expiration bucket is option-only, so its win rate is not "this strategy"
# unless the two trade counts happen to match.
SHARE_ROUND_STRATEGIES = frozenset({
    "Covered Call",
    "Partially Covered Call",
    "Wheel",
})


STRATEGY_PERFORMANCE_QUERY = """
SELECT
  account,
  tenant_id,
  strategy,
  total_pnl,
  realized_pnl,
  unrealized_pnl,
  premium_received,
  premium_paid,
  num_trades,
  num_winners,
  num_losers,
  win_rate,
  dividend_income,
  total_return,
  num_symbols,
  first_trade_date,
  last_trade_date,
  avg_days_in_trade
FROM `ccwj-dbt.analytics.mart_strategy_performance`
WHERE 1=1 {tenant_filter}
ORDER BY total_return DESC
"""

# Unique tickers per strategy. mart_strategy_performance.num_symbols is
# distinct symbols inside ONE account; summing it across accounts counts
# position groups (account × symbol × strategy) — the grain /positions
# calls "Positions", not unique symbols.
STRATEGY_SYMBOL_GRAIN_QUERY = """
SELECT
  strategy,
  symbol,
  account,
  tenant_id
FROM `ccwj-dbt.analytics.positions_summary`
WHERE strategy IS NOT NULL AND TRIM(strategy) != ''
  {tenant_filter}
"""

STRATEGY_TREND_QUERY = """
SELECT
  account,
  tenant_id,
  strategy,
  month_start,
  trades_closed,
  num_winners,
  num_losers,
  win_rate_pct,
  total_pnl,
  avg_pnl_per_trade,
  avg_days_in_trade,
  premium_collected,
  premium_paid,
  win_rate_3m_pct,
  avg_pnl_3m,
  baseline_months,
  trend_signal
FROM `ccwj-dbt.analytics.mart_strategy_trend`
WHERE 1=1 {tenant_filter}
ORDER BY strategy, month_start
"""

STRATEGY_POSITIONS_QUERY = """
SELECT
  account,
  tenant_id,
  symbol,
  status,
  total_pnl,
  realized_pnl,
  unrealized_pnl,
  total_premium_received,
  total_dividend_income,
  total_return,
  num_individual_trades,
  num_winners,
  num_losers,
  win_rate,
  avg_pnl_per_trade,
  avg_days_in_trade
FROM `ccwj-dbt.analytics.positions_summary`
WHERE strategy = @strategy
  {tenant_filter}
ORDER BY total_return DESC
"""

# Settlement pending stays in the read. A spread is not a finished trade
# while any leg is still waiting on a cash settlement; the Python
# grouping drops that whole structure. Filtering it out here used to
# leave the other leg looking like its own win.
DTE_MONEYNESS_QUERY = """
SELECT
  tenant_id,
  account,
  strategy,
  UPPER(TRIM(underlying_symbol)) AS symbol,
  trade_symbol,
  direction,
  open_date,
  close_date,
  option_expiry,
  option_type,
  dte_bucket,
  status,
  total_pnl,
  num_trades,
  -- Same contract count the spread pairing uses. A missing size made a
  -- 20-lot and a 10-lot look equal when fills were unavailable.
  (
    SELECT MAX(GREATEST(
      COALESCE(c.contracts_sold_to_open, 0),
      COALESCE(c.contracts_bought_to_open, 0)
    ))
    FROM `ccwj-dbt.analytics.int_option_contracts` c
    WHERE c.tenant_id IS NOT DISTINCT FROM int_option_trade_kinds.tenant_id
      AND c.account = int_option_trade_kinds.account
      AND c.user_id IS NOT DISTINCT FROM int_option_trade_kinds.user_id
      AND c.trade_symbol = int_option_trade_kinds.trade_symbol
  ) AS quantity
FROM `ccwj-dbt.analytics.int_option_trade_kinds` AS int_option_trade_kinds
-- Settlement pending stays in this read so a partner leg is still visible.
WHERE strategy = @strategy
  {tenant_filter}
"""


STRATEGY_TYPE_BREAKDOWN_QUERY = """
WITH matched AS (
  SELECT
    c.tenant_id AS tenant_id,
    c.trade_group_type,
    c.realized_pnl,
    c.unrealized_pnl,
    c.status,
    c.total_fees
  FROM `ccwj-dbt.analytics.int_strategy_classification` c
  INNER JOIN `ccwj-dbt.analytics.positions_summary` p
    ON (c.tenant_id IS NOT DISTINCT FROM p.tenant_id)
   AND c.account = p.account
   AND (c.user_id IS NOT DISTINCT FROM p.user_id)
   AND c.symbol = p.symbol
   AND (
        c.strategy = p.strategy
        OR (
          p.strategy = 'Dividend'
          AND c.strategy = 'Buy and Hold'
          AND NOT EXISTS (
            SELECT 1
            FROM `ccwj-dbt.analytics.positions_summary` held
            WHERE (held.tenant_id IS NOT DISTINCT FROM c.tenant_id)
              AND held.symbol = c.symbol
              AND held.strategy = 'Buy and Hold'
          )
        )
      )
  WHERE p.strategy = @strategy
    {tenant_filter}
)
SELECT
  tenant_id,
  trade_group_type,
  ROUND(SUM(realized_pnl), 2) AS realized_sum,
  ROUND(SUM(unrealized_pnl), 2) AS unrealized_sum,
  -- Settlement pending is not a closed group. Counting it made an
  -- unsettled ITM contract look like a finished $0 round.
  COUNTIF(status != 'Settlement pending') AS num_groups,
  COUNTIF(status = 'Open') AS num_open_groups,
  -- Real broker fees (informational — already netted into realized_pnl
  -- above via net_cash_flow, NOT an additional deduction). Sep 2026.
  ROUND(SUM(IFNULL(total_fees, 0)), 2) AS fees_sum
FROM matched
GROUP BY 1, 2
"""

STRATEGY_DIVIDEND_ROLLUP_QUERY = """
SELECT
  ROUND(SUM(IFNULL(total_dividend_income, 0)), 2) AS dividend_total,
  SUM(IFNULL(dividend_count, 0)) AS dividend_events
FROM `ccwj-dbt.analytics.positions_summary`
WHERE strategy = @strategy
  {tenant_filter}
"""


TYPE_LABEL_FOR_GROUP = {
    "equity_session": "Equity",
    "option_contract": "Options",
}


def trend_signal_for_strategy(rows) -> str:
    """Latest-month badge. A long record is never New.

    ``mart_strategy_trend`` marks one account ``new`` when that account
    has fewer than two baseline months. Reading the first account's
    signal then badges a 200-fill Buy and Hold as New. New survives only
    when every account's latest month says so and the strategy has fewer
    than 8 closed trades in the trend.
    """
    if rows is None:
        return "stable"
    frame = rows if isinstance(rows, pd.DataFrame) else pd.DataFrame(rows)
    if frame.empty or "trend_signal" not in frame.columns or "month_start" not in frame.columns:
        return "stable"
    work = frame.copy()
    work["month_start"] = pd.to_datetime(work["month_start"], errors="coerce")
    work = work.dropna(subset=["month_start"])
    if work.empty:
        return "stable"
    last = work["month_start"].max()
    month = work[work["month_start"] == last]
    signals = [str(s).strip() for s in month["trend_signal"].tolist() if str(s).strip() and str(s) != "nan"]
    trades = 0.0
    if "trades_closed" in work.columns:
        trades = float(pd.to_numeric(work["trades_closed"], errors="coerce").fillna(0).sum())
    non_new = [s for s in signals if s != "new"]
    if non_new:
        if "declining" in non_new and "improving" not in non_new:
            return "declining"
        if "improving" in non_new and "declining" not in non_new:
            return "improving"
        return "stable"
    if not signals:
        return "stable"
    if trades >= 8:
        return "stable"
    return "new"


def roll_strategy_months(trend_df: pd.DataFrame) -> pd.DataFrame:
    """One row per (strategy, month). Win rate is pooled, not averaged.

    Averaging each account's ``win_rate_pct`` made a one-trade 100%
    account count the same as a hundred-trade 40% account. Average P&L
    is total dollars over closed trades, not the mean of per-account
    averages.
    """
    columns = [
        "strategy", "month_start", "trades_closed", "num_winners",
        "num_losers", "total_pnl", "win_rate_pct", "avg_pnl",
    ]
    if trend_df is None or getattr(trend_df, "empty", True):
        return pd.DataFrame(columns=columns)
    if "strategy" not in trend_df.columns or "month_start" not in trend_df.columns:
        return pd.DataFrame(columns=columns)
    work = trend_df.copy()
    work["month_start"] = pd.to_datetime(work["month_start"], errors="coerce")
    for col in ("trades_closed", "num_winners", "num_losers", "total_pnl"):
        if col not in work.columns:
            work[col] = 0
        work[col] = pd.to_numeric(work[col], errors="coerce").fillna(0)
    grouped = (
        work.groupby(["strategy", "month_start"], dropna=False)
        .agg(
            trades_closed=("trades_closed", "sum"),
            num_winners=("num_winners", "sum"),
            num_losers=("num_losers", "sum"),
            total_pnl=("total_pnl", "sum"),
        )
        .reset_index()
        .sort_values(["strategy", "month_start"])
    )
    decided = grouped["num_winners"] + grouped["num_losers"]
    grouped["win_rate_pct"] = grouped["num_winners"] / decided.replace(0, pd.NA) * 100
    trades = grouped["trades_closed"].replace(0, pd.NA)
    grouped["avg_pnl"] = grouped["total_pnl"] / trades
    return grouped


def reconcile_grouped_strategy_months(
    rolled_trend: pd.DataFrame,
    grouped_months: pd.DataFrame,
    *,
    dividend_moved: bool,
) -> pd.DataFrame:
    """Align mart months with grouped trades and display strategy names."""
    from app.grouped_trades import overlay_month_counts, replace_month_pnl

    out = rolled_trend
    if grouped_months is not None and not grouped_months.empty:
        out = overlay_month_counts(
            out,
            grouped_months,
            preserve_missing=("Dividend",) if dividend_moved else (),
        )
    if dividend_moved:
        out = replace_month_pnl(
            out, grouped_months, ("Buy and Hold", "Dividend"),
            preserve_missing=("Dividend",),
        )
    return out


def dte_breakdown(df: pd.DataFrame, fills=None) -> list:
    """Win rate by days-to-expiration bucket.

    When the frame names the contract, a spread is one trade and the
    bucket is the short leg's. Without a contract symbol, each row is
    one trade — a fill count on the row is not a trade. Open marks and
    a closed $0 are neither a win nor a loss. A structure with any
    settlement-pending leg is left out.
    """
    from app.grouped_trades import group_book_trades
    from app.outcome_units import decided_win_loss

    if df is None or getattr(df, "empty", True) or "dte_bucket" not in df.columns:
        return []
    work = df.copy()
    can_group = (
        "trade_symbol" in work.columns
        and "strategy" in work.columns
        and work["trade_symbol"].fillna("").astype(str).str.strip().ne("").any()
    )
    if can_group:
        units = group_book_trades(work.to_dict("records"), fills)
        buckets: dict[str, dict] = {}
        for unit in units:
            if not unit.get("counts_as_trade"):
                continue
            bucket = str(unit.get("dte_bucket") or "Unknown")
            slot = buckets.setdefault(bucket, {
                "num_trades": 0, "total_pnl": 0.0, "winners": 0, "losers": 0,
            })
            slot["num_trades"] += 1
            slot["total_pnl"] += float(unit.get("pnl") or 0)
            slot["winners"] += int(unit.get("num_winners") or 0)
            slot["losers"] += int(unit.get("num_losers") or 0)
        rows = []
        for bucket, slot in buckets.items():
            decided = slot["winners"] + slot["losers"]
            rows.append({
                "dte_bucket": bucket,
                "num_trades": slot["num_trades"],
                "num_winners": slot["winners"],
                "num_losers": slot["losers"],
                "num_decided": decided,
                "total_pnl": round(slot["total_pnl"], 2),
                "win_rate_pct": round(slot["winners"] / decided * 100, 1) if decided else None,
            })
        rows.sort(key=lambda r: r["num_trades"], reverse=True)
        return rows

    if "status" in work.columns:
        work = work[work["status"].astype(str) != "Settlement pending"]
    if work.empty:
        return []
    work["total_pnl"] = pd.to_numeric(work["total_pnl"], errors="coerce").fillna(0)
    rows = []
    for bucket, chunk in work.groupby("dte_bucket", dropna=False):
        winners = losers = 0
        statuses = chunk["status"].tolist() if "status" in chunk.columns else [""] * len(chunk)
        for status, amount in zip(statuses, chunk["total_pnl"].tolist()):
            won, lost = decided_win_loss(status, amount)
            winners += won
            losers += lost
        decided = winners + losers
        rows.append({
            "dte_bucket": str(bucket),
            "num_trades": int(len(chunk)),
            "num_winners": winners,
            "num_losers": losers,
            "num_decided": decided,
            "total_pnl": round(float(chunk["total_pnl"].sum()), 2),
            "win_rate_pct": round(winners / decided * 100, 1) if decided else None,
        })
    rows.sort(key=lambda r: r["num_trades"], reverse=True)
    return rows


def _weighted_avg_days(df: pd.DataFrame) -> dict:
    """Trade-weighted average hold, per strategy. An unweighted mean of
    per-account averages made a dividend book read as 357 days."""
    out = {}
    if df is None or df.empty or "strategy" not in df.columns:
        return out
    if "avg_days_in_trade" not in df.columns or "num_trades" not in df.columns:
        return out
    for strat, group in df.groupby("strategy"):
        weights = pd.to_numeric(group["num_trades"], errors="coerce").fillna(0)
        days = pd.to_numeric(group["avg_days_in_trade"], errors="coerce").fillna(0)
        total_w = float(weights.sum())
        out[strat] = float((days * weights).sum() / total_w) if total_w else 0.0
    return out


def _focus_breakdown_rows(
    breakdown_df: pd.DataFrame,
    dividend_total: float,
    dividend_events: int,
    count_word: str = "group",
):
    """Build Breakdown-by-Type rows for the focused strategy drill-in.
    Inputs are tenant-scoped DataFrames / scalars."""
    buckets = {}

    def _accum(label: str, rsum, usum, ng, og):
        d = buckets.setdefault(
            label,
            {"realized": 0.0, "unrealized": 0.0, "groups": 0, "open_groups": 0},
        )
        rs = pd.to_numeric(rsum, errors="coerce")
        us = pd.to_numeric(usum, errors="coerce")
        d["realized"] += float(0 if rs is None or pd.isna(rs) else rs)
        d["unrealized"] += float(0 if us is None or pd.isna(us) else us)
        d["groups"] += int(ng or 0)
        d["open_groups"] += int(og or 0)

    if breakdown_df is not None and not breakdown_df.empty:
        for _, crow in breakdown_df.iterrows():
            tg = str(crow.get("trade_group_type") or "").strip()
            lbl = TYPE_LABEL_FOR_GROUP.get(tg, "Other")
            _accum(
                lbl,
                crow.get("realized_sum"),
                crow.get("unrealized_sum"),
                crow.get("num_groups"),
                crow.get("num_open_groups"),
            )

    xdiv = pd.to_numeric(dividend_total, errors="coerce")
    div_tot = round(float(0 if xdiv is None or pd.isna(xdiv) else xdiv), 2)
    div_ev_raw = pd.to_numeric(dividend_events if dividend_events is not None else 0, errors="coerce")
    div_ev = int(0 if div_ev_raw is None or pd.isna(div_ev_raw) else div_ev_raw)

    if not buckets and div_tot == 0.0:
        return []

    out_rows = []
    preferred = ["Equity", "Options", "Other"]

    for lbl in preferred:
        st = buckets.get(lbl)
        if not st:
            continue
        grp = int(st["groups"])
        open_g = int(st["open_groups"])
        suf_parts = []
        if grp > 0:
            word = count_word if grp == 1 else f"{count_word}s"
            suf_parts.append(f"{grp} {word}")
        if open_g > 0:
            suf_parts.append(f"{open_g} still open" if count_word == "trade" else f"{open_g} open")

        total = round(st["realized"] + st["unrealized"], 2)
        # Options that are only settlement-pending have no counted groups
        # and no dollars. A $0 Options row looked like a finished round.
        # Equity still renders a $0 line when the sums are missing, so a
        # NaN equity bucket does not disappear.
        if lbl == "Options" and grp == 0 and abs(total) < 0.005:
            continue

        out_rows.append(
            {
                "type": lbl,
                "total": total,
                "realized": round(float(st["realized"]), 2),
                "unrealized": round(float(st["unrealized"]), 2),
                "suffix": "(" + "; ".join(suf_parts) + ")" if suf_parts else "",
            }
        )

    if div_tot != 0.0 or div_ev > 0:
        ev_sfx = ""
        if div_ev > 0:
            ev_sfx = f"({div_ev} event{'s' if div_ev != 1 else ''})"
        out_rows.append(
            {
                "type": "Dividends",
                "total": div_tot,
                "realized": div_tot,
                "unrealized": None,
                "suffix": ev_sfx,
            }
        )

    # Equity / Options first, Dividends always last after Other
    return out_rows


def _strategy_concentration(pos_df, top_n=5):
    """Which symbols drive this strategy's P&L — one row per name.

    Positions already lists every (account, symbol, strategy) lot. This
    answers a different question: how concentrated is the book. Duplicate
    QTUM rows collapse; share is % of this strategy's net P&L.
    """
    empty = {
        "contributors": [], "drags": [], "symbol_count": 0, "book_total": 0.0,
    }
    if pos_df is None or pos_df.empty or "symbol" not in pos_df.columns:
        return empty
    work = pos_df.copy()
    work["total_return"] = pd.to_numeric(work["total_return"], errors="coerce").fillna(0)
    trade_col = (
        "num_individual_trades" if "num_individual_trades" in work.columns
        else "num_trades" if "num_trades" in work.columns
        else None
    )
    if "grouped_trades" in work.columns:
        work["grouped_trades"] = pd.to_numeric(work["grouped_trades"], errors="coerce").fillna(0)
    elif trade_col:
        work[trade_col] = pd.to_numeric(work[trade_col], errors="coerce").fillna(0)
    work["symbol"] = work["symbol"].fillna("").astype(str).str.strip()
    work = work[work["symbol"] != ""]
    if work.empty:
        return empty
    if "status" not in work.columns:
        work["status"] = ""

    rows = []
    for sym, chunk in work.groupby("symbol", sort=False):
        pnl = float(chunk["total_return"].sum())
        if "grouped_trades" in chunk.columns:
            trades = int(chunk["grouped_trades"].max())
        else:
            trades = int(chunk[trade_col].sum()) if trade_col else 0
        open_any = (chunk["status"].astype(str) == "Open").any()
        rows.append({
            "symbol": sym,
            "total_return": round(pnl, 2),
            "num_trades": trades,
            "status": "Open" if open_any else "Closed",
        })
    book = sum(r["total_return"] for r in rows)
    for r in rows:
        r["share_pct"] = (
            round(r["total_return"] / book * 100.0, 1) if abs(book) > 1e-6 else None
        )
    contributors = sorted(
        [r for r in rows if r["total_return"] > 0],
        key=lambda r: r["total_return"],
        reverse=True,
    )[:top_n]
    drags = sorted(
        [r for r in rows if r["total_return"] < 0],
        key=lambda r: r["total_return"],
    )[:top_n]
    return {
        "contributors": contributors,
        "drags": drags,
        "symbol_count": len(rows),
        "book_total": round(book, 2),
    }


def _population_label(num_symbols, num_positions) -> str:
    """Label unique tickers vs position groups so the two counts never share a word.

    ``num_positions`` is the sum of per-account distinct symbols from
    ``mart_strategy_performance`` — one per account × symbol × strategy,
    the same grain /positions calls "Positions". ``num_symbols`` is unique
    tickers across those accounts (None when that count isn't available).
    When they match, one number is enough.
    """
    positions = int(num_positions or 0)
    pos_word = "position" if positions == 1 else "positions"
    if num_symbols is None:
        return f"{positions} {pos_word}"
    symbols = int(num_symbols)
    sym_word = "symbol" if symbols == 1 else "symbols"
    if symbols == positions:
        return f"{symbols} {sym_word}"
    return f"{symbols} {sym_word} · {positions} {pos_word}"


def _unique_symbols_by_strategy(symbol_df):
    """``{strategy: n_unique_symbols}``, or None when the frame can't be trusted.

    An empty / column-less frame means the lookup failed. Returning None
    keeps the page from claiming every strategy has 0 symbols.
    """
    if symbol_df is None or "symbol" not in getattr(symbol_df, "columns", []):
        return None
    if "strategy" not in symbol_df.columns or symbol_df.empty:
        return None
    work = symbol_df.copy()
    work["symbol"] = work["symbol"].fillna("").astype(str).str.strip()
    work["strategy"] = work["strategy"].fillna("").astype(str).str.strip()
    work = work[(work["symbol"] != "") & (work["strategy"] != "")]
    if work.empty:
        return None
    return work.groupby("strategy")["symbol"].nunique().astype(int).to_dict()


def _apply_focus_symbol_count(focus: dict, symbol_count) -> None:
    """Prefer the focus drill-in's unique-symbol count over the card grain.

    The concentration list is one row per ticker. Its count is the number
    the detail page is already showing, so the hero must use it too.
    """
    if not focus or symbol_count is None:
        return
    focus["num_symbols"] = int(symbol_count)
    focus["population_label"] = _population_label(
        focus["num_symbols"], focus.get("num_positions")
    )


def _strategy_narrative(summary, strategies_list, trend_data):
    """Process-focused narrative: trend-aware, not just lifetime scoreboard."""
    if not summary or not strategies_list:
        return None
    count = summary["strategies_count"]
    parts = []
    if count == 1:
        parts.append("You have one strategy in your history.")
    else:
        parts.append(f"You've used {count} strategies.")

    # Find strategies with clear trends
    improving = [s for s in strategies_list if s.get("trend_signal") == "improving"]
    declining = [s for s in strategies_list if s.get("trend_signal") == "declining"]

    if improving:
        best = max(improving, key=lambda s: s.get("num_trades", 0))
        parts.append(f"{best['strategy']} is improving — win rate trending up.")
    elif declining:
        worst = max(declining, key=lambda s: s.get("num_trades", 0))
        parts.append(
            f"{worst['strategy']} win rate is lower than its prior months."
        )
    else:
        best = summary.get("best")
        if best and best["total_return"] > 0 and count > 1:
            parts.append(f"Your most profitable strategy is {best['strategy']}.")

    return " ".join(parts)


def _focus_insights(focus_strategy, overall_win_rate, trend_months, dte_data):
    """Generate multiple insights for the drill-down view."""
    insights = []
    if not focus_strategy:
        return insights

    wr = focus_strategy.get("win_rate")
    trades = focus_strategy.get("num_trades", 0)
    wr_diff = focus_strategy.get("wr_vs_overall")

    if trades < 3:
        insights.append({
            "type": "neutral",
            "text": f"Only {trades} trade{'s' if trades != 1 else ''} so far — not enough history to read patterns.",
        })
        return insights

    # Trend insight
    trend_signal = focus_strategy.get("trend_signal")
    if trend_signal == "improving":
        insights.append({
            "type": "positive",
            "text": "Win rate is higher than the prior three months.",
        })
    elif trend_signal == "declining":
        insights.append({
            "type": "negative",
            "text": "Win rate is lower than the prior three months.",
        })

    # Win rate vs overall
    if wr_diff is not None:
        if wr_diff >= 15:
            insights.append({
                "type": "positive",
                "text": f"Win rate of {wr:.0f}% — {wr_diff:.0f} points above your overall average.",
            })
        elif wr_diff <= -15:
            insights.append({
                "type": "negative",
                "text": f"Win rate of {wr:.0f}% — {abs(wr_diff):.0f} points below your overall average.",
            })

    # DTE sweet spot / weak spot. Covered Call, Partially Covered Call,
    # and Wheel cards also count the share round, so an option-only
    # bucket is not "above this strategy" unless the trade counts match.
    # Option-only cards such as Put Spread keep the note even when the
    # bucket sum is one trade off the card.
    if dte_data:
        dte_trades = sum(int(bucket.get("num_trades") or 0) for bucket in dte_data)
        strategy_name = str(focus_strategy.get("strategy") or "")
        mixed_book = strategy_name in SHARE_ROUND_STRATEGIES
        comparable = wr is not None and (
            not mixed_book or dte_trades == int(trades or 0)
        )
        for bucket in dte_data:
            if comparable and bucket["num_trades"] >= 3:
                bucket_wr = bucket.get("win_rate_pct")
                if bucket_wr is not None:
                    gap = bucket_wr - wr
                    if gap >= 20:
                        from app.grouped_trades import plain_label
                        insights.append({
                            "type": "positive",
                            "text": (
                                f"{plain_label(bucket['dte_bucket'])}: {bucket_wr:.0f}% win rate "
                                f"on {bucket['num_trades']} trades, "
                                f"{gap:.0f} points above this strategy."
                            ),
                        })
                        break
                    elif gap <= -20:
                        from app.grouped_trades import plain_label
                        insights.append({
                            "type": "negative",
                            "text": (
                                f"{plain_label(bucket['dte_bucket'])}: {bucket_wr:.0f}% win rate "
                                f"on {bucket['num_trades']} trades, "
                                f"{abs(gap):.0f} points below this strategy."
                            ),
                        })
                        break

    return insights[:3]


@app.route("/strategies")
@login_required
@limiter.limit("120 per minute; 2000 per hour")
def strategies():
    """Strategy performance — process-focused, trend-aware."""
    from app.paper_accounts import simple_view_hold
    held = simple_view_hold()
    if held:
        return held
    # One "Strategies" surface, two views (Aug 2026 surface audit):
    # Performance (this function, default) and Fit matrix (the former
    # /strategy-fit page — win-rate/expectancy by strategy x sector/DTE/
    # moneyness). Deferred import avoids a load-order cycle.
    if (request.args.get("view") or "").strip().lower() == "fit":
        from app.strategy_fit import render_strategy_fit_view
        return render_strategy_fit_view()

    from app.routes import _redirect_if_no_accounts
    bounce = _redirect_if_no_accounts()
    if bounce:
        return bounce
    user_accounts = _user_account_list()

    selected_account = request.args.get("account", "")
    selected_strategy = request.args.get("strategy", "")

    tenant_ids = _tenants_for_scope(selected_account)
    tenant_filter = _tenant_sql_and(tenant_ids)

    context = {
        "title": "Strategies",
        "strategies": [],
        "error": None,
        "summary": None,
        "narrative": None,
        "overall_win_rate": None,
        "focus_strategy": None,
        "focus_insights": [],
        "focus_accounts": None,
        "focus_concentration": None,
        "focus_breakdown_rows": [],
        "focus_trend_months": [],
        "focus_dte_breakdown": [],
        "accounts": [],
        "auth_accounts": sorted(user_accounts) if user_accounts else [],
        "selected_account": selected_account,
        "selected_strategy": selected_strategy,
        "book_hero": None,
        "unclassified_return": None,
    }

    try:
        client = get_bigquery_client()
        df = cached_query_df(
            client,
            STRATEGY_PERFORMANCE_QUERY.format(tenant_filter=tenant_filter)
        )

        df = _filter_df_by_tenant_ids(df, tenant_ids)

        if df.empty:
            return render_template("strategies.html", **context)

        unique_symbols = None
        book_df = pd.DataFrame()
        trend_df = pd.DataFrame()
        sym_df = pd.DataFrame()
        try:
            from app.routes import _bq_parallel
            side = _bq_parallel(client, {
                "symbols": STRATEGY_SYMBOL_GRAIN_QUERY.format(tenant_filter=tenant_filter),
                "trend": STRATEGY_TREND_QUERY.format(tenant_filter=tenant_filter),
                "book": BOOK_TOTALS_QUERY.format(tenant_filter=tenant_filter),
            })
            sym_df = _filter_df_by_tenant_ids(side.get("symbols"), tenant_ids)
            unique_symbols = _unique_symbols_by_strategy(sym_df)
            trend_df = _filter_df_by_tenant_ids(side.get("trend"), tenant_ids)
            book_df = _filter_df_by_tenant_ids(side.get("book"), tenant_ids)
        except Exception:
            app.logger.exception("strategy side queries failed")

        from app.grouped_trades import (
            avg_days_by_strategy,
            best_and_worst,
            fetch_grouped_book,
            format_record_span,
            grouped_strategies,
            months_from_units,
            overlay_breakdown_counts,
            retag_dividend_units,
            stamp_grouped_counts,
            symbol_trade_counts,
        )
        book_units, book_fills = fetch_grouped_book(client, tenant_filter, tenant_ids)
        dividend_moved = retag_dividend_units(book_units, sym_df) if book_units else 0
        grouped_names = grouped_strategies(book_units) if book_units else set()
        if book_units:
            df = stamp_grouped_counts(
                df, book_units, ("tenant_id", "strategy"), trade_col="num_trades",
            )

        # Disambiguating label map so several physical accounts sharing a
        # base label (e.g. multiple "Schwab Account"s) read distinctly.
        from app.routes import _tenant_label_map_for_user
        try:
            _tlabel = _tenant_label_map_for_user(current_user.id)
        except Exception:
            _tlabel = {}

        def _acct_label(row):
            tid = row.get("tenant_id") if hasattr(row, "get") else None
            return (_tlabel.get(tid) if tid else None) or row.get("account")

        if "account" in df.columns:
            # Picker uses the user's full disambiguated account set when
            # available so each physical account is independently selectable.
            context["accounts"] = (
                sorted(user_accounts)
                if user_accounts
                else sorted(df["account"].dropna().unique().tolist())
            )

        for col in [
            "total_pnl", "realized_pnl", "unrealized_pnl", "premium_received", "premium_paid",
            "num_trades", "num_winners", "num_losers", "dividend_income", "total_return",
        ]:
            if col in df.columns:
                df[col] = df[col].fillna(0)

        all_by_strategy = df.groupby("strategy").agg({
            "total_pnl": "sum",
            "realized_pnl": "sum",
            "unrealized_pnl": "sum",
            "premium_received": "sum",
            "premium_paid": "sum",
            "num_trades": "sum",
            "num_winners": "sum",
            "num_losers": "sum",
            "dividend_income": "sum",
            "total_return": "sum",
            # Per-account distinct symbols, summed. That is position groups
            # (account × symbol), not unique tickers. See _population_label.
            "num_symbols": "sum",
            "first_trade_date": "min",
            "last_trade_date": "max",
            "avg_days_in_trade": "mean",
        }).reset_index()

        all_by_strategy["win_rate"] = all_by_strategy.apply(
            lambda r: (
                r["num_winners"] / (r["num_winners"] + r["num_losers"]) * 100
            ) if (r["num_winners"] + r["num_losers"]) > 0 else None,
            axis=1,
        )

        total_winners = int(all_by_strategy["num_winners"].sum() or 0)
        total_losers = int(all_by_strategy["num_losers"].sum() or 0)
        closed_trades = total_winners + total_losers
        overall_win_rate = (total_winners / closed_trades * 100) if closed_trades else None
        net_premium = float(
            all_by_strategy["premium_received"].sum() - all_by_strategy["premium_paid"].sum()
        )

        best_row = all_by_strategy.sort_values("total_return", ascending=False).iloc[0]
        worst_row = all_by_strategy.sort_values("total_return", ascending=True).iloc[0]
        most_used_row = all_by_strategy.sort_values("num_trades", ascending=False).iloc[0]

        context["overall_win_rate"] = round(overall_win_rate, 1) if overall_win_rate is not None else None
        context["summary"] = {
            "strategies_count": int(len(all_by_strategy)),
            "total_trades": int(all_by_strategy["num_trades"].sum() or 0),
            "overall_win_rate": overall_win_rate,
            "net_premium": net_premium,
            "best": {
                "strategy": best_row["strategy"],
                "total_return": float(best_row["total_return"] or 0),
                "num_trades": int(best_row["num_trades"] or 0),
            },
            "worst": {
                "strategy": worst_row["strategy"],
                "total_return": float(worst_row["total_return"] or 0),
                "num_trades": int(worst_row["num_trades"] or 0),
            },
            "most_used": {
                "strategy": most_used_row["strategy"],
                "num_trades": int(most_used_row["num_trades"] or 0),
            },
            "count_label": "trades" if book_units else "fills",
        }
        if book_units is not None:
            span_first = all_by_strategy["first_trade_date"].min() if "first_trade_date" in all_by_strategy.columns else None
            span_last = all_by_strategy["last_trade_date"].max() if "last_trade_date" in all_by_strategy.columns else None
            context["record_span"] = format_record_span(span_first, span_last)

        # ── Trend data: monthly performance per strategy ──
        # Loaded with the symbol and book queries above. Months are
        # pooled across accounts (winners / decided), not averaged.
        latest_trend = {}
        recent_wr_3m = {}
        grouped_months = months_from_units(book_units) if book_units else pd.DataFrame()
        rolled_trend = roll_strategy_months(trend_df)
        rolled_trend = reconcile_grouped_strategy_months(
            rolled_trend, grouped_months, dividend_moved=bool(dividend_moved),
        )
        grouped_names_with_months = (
            set(grouped_months["strategy"].astype(str)) if not grouped_months.empty else set()
        )
        if not trend_df.empty and "month_start" in trend_df.columns:
            for strat in rolled_trend["strategy"].unique():
                strat_rows = rolled_trend[rolled_trend["strategy"] == strat]
                if str(strat) in grouped_names_with_months:
                    raw_rows = grouped_months[grouped_months["strategy"].astype(str) == str(strat)]
                else:
                    raw_rows = trend_df[trend_df["strategy"] == strat]
                if strat_rows.empty:
                    continue
                latest_trend[strat] = trend_signal_for_strategy(raw_rows)
                prior = strat_rows.iloc[:-1].tail(3)
                decided = float(prior["num_winners"].sum() + prior["num_losers"].sum()) if not prior.empty else 0
                if decided:
                    recent_wr_3m[strat] = round(float(prior["num_winners"].sum()) / decided * 100, 1)

        avg_days_weighted = _weighted_avg_days(df)
        if book_units:
            avg_days_weighted.update(avg_days_by_strategy(book_units))

        strategies_list = []
        for _, row in all_by_strategy.sort_values("total_return", ascending=False).iterrows():
            wr = row["win_rate"]
            # pandas/numpy can produce NaN for groups with no closed trades;
            # treat those the same as None so we render an em-dash, not "nan%".
            if wr is None or pd.isna(wr):
                wr = None
            wr_vs_overall = (
                round(wr - overall_win_rate, 1)
                if wr is not None and overall_win_rate is not None
                else None
            )
            if wr_vs_overall is not None:
                if wr_vs_overall >= 10:
                    wr_signal = "above"
                elif wr_vs_overall <= -10:
                    wr_signal = "below"
                else:
                    wr_signal = "average"
            else:
                wr_signal = None

            strat_name = row["strategy"]
            signal = latest_trend.get(strat_name, "stable")
            if signal == "new" and int(row["num_trades"] or 0) >= 8:
                signal = "stable"
            is_holding = strat_name in HOLDING_STRATEGIES
            num_positions = int(row["num_symbols"] or 0)
            num_symbols = (
                None if unique_symbols is None
                else int(unique_symbols.get(strat_name, 0))
            )

            # Build sparkline data: last 6 months of pooled win rate
            sparkline = []
            if not rolled_trend.empty:
                strat_trend = rolled_trend[rolled_trend["strategy"] == strat_name]
                for _, m in strat_trend.tail(6).iterrows():
                    m_wr = m["win_rate_pct"]
                    sparkline.append({
                        "month": str(m["month_start"])[:7],
                        "win_rate": round(float(m_wr), 1) if pd.notna(m_wr) else None,
                        "pnl": round(float(m["total_pnl"]), 2),
                        "trades": int(m["trades_closed"]),
                    })

            strategies_list.append({
                "strategy": strat_name,
                "total_return": round(float(row["total_return"] or 0), 2),
                "realized_pnl": round(float(row["realized_pnl"] or 0), 2),
                "unrealized_pnl": round(float(row["unrealized_pnl"] or 0), 2),
                "num_trades": int(row["num_trades"] or 0),
                "num_winners": int(row["num_winners"] or 0),
                "num_losers": int(row["num_losers"] or 0),
                "win_rate": round(wr, 1) if wr is not None else None,
                "wr_vs_overall": wr_vs_overall,
                "wr_signal": wr_signal,
                "premium_received": round(float(row["premium_received"] or 0), 2),
                "premium_paid": round(float(row["premium_paid"] or 0), 2),
                "dividend_income": round(float(row.get("dividend_income") or 0), 2),
                "num_positions": num_positions,
                "num_symbols": num_symbols,
                "population_label": _population_label(num_symbols, num_positions),
                "is_selected": bool(selected_strategy and strat_name == selected_strategy),
                "trend_signal": "stable" if is_holding else signal,
                "show_trend": not is_holding,
                "is_holding": is_holding,
                "count_label": "trades" if strat_name in grouped_names else "fills",
                "record_span": format_record_span(
                    row.get("first_trade_date"), row.get("last_trade_date"),
                ),
                "recent_wr_3m": recent_wr_3m.get(strat_name),
                "avg_days": round(float(avg_days_weighted.get(strat_name, 0) or 0), 1),
                "show_avg_hold": (not is_holding) and float(avg_days_weighted.get(strat_name, 0) or 0) > 0,
                "sparkline": sparkline,
                "first_trade_date": str(row.get("first_trade_date", ""))[:10] if row.get("first_trade_date") is not None else None,
                "last_trade_date": str(row.get("last_trade_date", ""))[:10] if row.get("last_trade_date") is not None else None,
            })

        context["strategies"] = strategies_list
        context["narrative"] = _strategy_narrative(context["summary"], strategies_list, trend_df)
        from app.book_totals import hero_book
        if book_df is not None and not book_df.empty:
            context["book_hero"] = hero_book(book_df)
        else:
            context["book_hero"] = hero_book(all_by_strategy)
        card_raw = float(all_by_strategy["total_return"].sum() or 0)
        gap = context["book_hero"]["raw_total"] - card_raw
        if abs(gap) >= 1:
            context["unclassified_return"] = gap

        # ── Focus detail for the selected strategy ──
        if selected_strategy:
            focus_rows = [s for s in strategies_list if s["strategy"] == selected_strategy]
            if focus_rows:
                context["focus_strategy"] = focus_rows[0]
                from app.book_totals import hero_book
                context["book_hero"] = hero_book(strategy_row=focus_rows[0])
                context["unclassified_return"] = None

                # Monthly trend data for chart — same pooled months as the cards.
                if not rolled_trend.empty:
                    strat_trend = rolled_trend[rolled_trend["strategy"] == selected_strategy]
                    context["focus_trend_months"] = [
                        {
                            "month": str(m["month_start"])[:7],
                            "month_label": pd.to_datetime(m["month_start"]).strftime("%b %Y"),
                            "trades": int(m["trades_closed"]),
                            "win_rate": round(float(m["win_rate_pct"]), 1) if pd.notna(m["win_rate_pct"]) else None,
                            "pnl": round(float(m["total_pnl"]), 2),
                            "avg_pnl": round(float(m["avg_pnl"]), 2) if pd.notna(m["avg_pnl"]) else None,
                        }
                        for _, m in strat_trend.iterrows()
                    ]

                # Breakdown by type (equity / options / dividends) for drill-in
                try:
                    strat_job = bigquery.QueryJobConfig(
                        query_parameters=[
                            bigquery.ScalarQueryParameter("strategy", "STRING", selected_strategy),
                        ]
                    )
                    bdf = cached_query_df(
                        client,
                        STRATEGY_TYPE_BREAKDOWN_QUERY.format(
                            tenant_filter=_tenant_sql_and(tenant_ids, col="p.tenant_id"),
                        ),
                        job_config=strat_job,
                    )
                    bdf = _filter_df_by_tenant_ids(bdf, tenant_ids)
                    div_df = cached_query_df(
                        client,
                        STRATEGY_DIVIDEND_ROLLUP_QUERY.format(tenant_filter=tenant_filter),
                        job_config=strat_job,
                    )
                    div_tot, div_ev = 0.0, 0
                    if not div_df.empty:
                        div_tot = float(div_df.iloc[0].get("dividend_total") or 0)
                        div_ev = int(div_df.iloc[0].get("dividend_events") or 0)
                    focus_units = [
                        unit for unit in (book_units or [])
                        if unit.get("strategy") == selected_strategy
                    ]
                    if focus_units:
                        bdf = overlay_breakdown_counts(bdf, focus_units)
                    context["focus_breakdown_rows"] = _focus_breakdown_rows(
                        bdf, div_tot, div_ev,
                        count_word="trade" if focus_units else "group",
                    )
                    best_trade, worst_trade = best_and_worst(focus_units, strategy=selected_strategy)
                    context["focus_best_trade"] = best_trade
                    context["focus_worst_trade"] = worst_trade
                    # Fee drag — informational only, deliberately NOT folded
                    # into the breakdown rows above (broker fees are already
                    # netted into each row's realized_pnl; adding a row here
                    # would double-subtract). Rendered as a caption under
                    # the table, same pattern as Position Detail.
                    context["focus_breakdown_fees"] = (
                        round(float(pd.to_numeric(bdf["fees_sum"], errors="coerce").fillna(0).sum()), 2)
                        if not bdf.empty and "fees_sum" in bdf.columns else 0.0
                    )
                except Exception:
                    app.logger.exception("strategy focus type breakdown failed")

                # DTE / moneyness breakdown
                try:
                    dte_cfg = bigquery.QueryJobConfig(
                        query_parameters=[
                            bigquery.ScalarQueryParameter("strategy", "STRING", selected_strategy),
                        ]
                    )
                    dte_df = cached_query_df(
                        client,
                        DTE_MONEYNESS_QUERY.format(tenant_filter=tenant_filter),
                        job_config=dte_cfg,
                    )
                    dte_df = _filter_df_by_tenant_ids(dte_df, tenant_ids)
                    context["focus_dte_breakdown"] = dte_breakdown(dte_df, book_fills)
                except Exception:
                    app.logger.exception("strategy DTE breakdown query failed")

                # Generate insights
                context["focus_insights"] = _focus_insights(
                    focus_rows[0],
                    overall_win_rate,
                    context.get("focus_trend_months", []),
                    context.get("focus_dte_breakdown", []),
                )

                # Per-account breakdown
                acct_df = df[df["strategy"] == selected_strategy].copy()
                if not acct_df.empty and len(acct_df) > 1:
                    acct_rows = []
                    for _, r in acct_df.iterrows():
                        raw_wr = r.get("win_rate")
                        if raw_wr is None or pd.isna(raw_wr):
                            acct_wr = None
                        else:
                            acct_wr = float(raw_wr) * 100
                        acct_rows.append({
                            "account": _acct_label(r),
                            "tenant_id": str(r.get("tenant_id") or "") or None,
                            "total_return": float(r.get("total_return") or 0),
                            "realized_pnl": float(r.get("realized_pnl") or 0),
                            "num_trades": int(r.get("num_trades") or 0),
                            "win_rate": acct_wr,
                        })
                    from app.book_totals import pin_rounded_column
                    pin_rounded_column(
                        acct_rows, "total_return", focus_rows[0]["total_return"], places=2,
                    )
                    context["focus_accounts"] = acct_rows

                # Per-symbol breakdown
                try:
                    pos_query = STRATEGY_POSITIONS_QUERY.format(tenant_filter=tenant_filter)
                    job_config = bigquery.QueryJobConfig(
                        query_parameters=[
                            bigquery.ScalarQueryParameter("strategy", "STRING", selected_strategy),
                        ]
                    )
                    pos_df = cached_query_df(client, pos_query, job_config=job_config)
                    pos_df = _filter_df_by_tenant_ids(pos_df, tenant_ids)
                    if not pos_df.empty:
                        symbol_counts = symbol_trade_counts(book_units, selected_strategy) if book_units else {}
                        if symbol_counts and "symbol" in pos_df.columns:
                            pos_df = pos_df.copy()
                            pos_df["grouped_trades"] = pos_df["symbol"].map(
                                lambda symbol: symbol_counts.get(str(symbol).strip(), 0)
                            )
                        context["focus_concentration"] = _strategy_concentration(pos_df)
                        _apply_focus_symbol_count(
                            context.get("focus_strategy"),
                            context["focus_concentration"]["symbol_count"],
                        )
                        focus = context.get("focus_strategy") or {}
                        for s in context["strategies"]:
                            if s.get("strategy") == focus.get("strategy"):
                                s["num_symbols"] = focus.get("num_symbols")
                                s["population_label"] = focus.get("population_label")
                except Exception:
                    app.logger.exception("strategy positions_summary drill-in failed")

    except Exception as e:
        context["error"] = str(e)

    return render_template("strategies.html", **context)
