import os
import re
import pandas as pd
import markupsafe
from flask import render_template, request, redirect, url_for, flash, jsonify, abort
from flask_login import login_required, current_user
from google.cloud import bigquery as bq

from app import app
from app.bigquery_client import get_bigquery_client
from app.extensions import limiter
from app.query_cache import cached_query_df
from app.models import (
    get_accounts_for_user, is_admin,
    save_insight, get_insight_for_user,
    get_user_llm_model, set_user_llm_model,
    get_insight_messages, append_insight_message, clear_insight_messages,
)
# Tenant-scoped query helpers live in app.routes so the same user_id
# predicate and Stage 0/1 NULL-leniency apply everywhere. See
# docs/USER_ID_TENANCY.md.
from app.routes import (
    _tenants_for_scope,
    _tenant_sql_filter,
    _tenant_sql_and,
    _filter_df_by_tenant_ids,
    _user_account_list,
    _scope_keep_kwargs,
)
from app.utils import demo_block_writes, is_demo_user
from app.demo_analysis import compose_demo_analysis
from app.llm import (
    call_llm, llm_available, selectable_models,
    selectable_model_keys,
    resolved_user_model_key, model_is_paid,
)
from app.llm_access import user_can_use_paid_llm
from app.money import fmt_money, signed_points
from app.review_format import allocate_rounded, session_date, whole_dollars
from app.outcome_units import (
    SPREAD_STRATEGIES,
    apply_spread_collected,
    closed_outcome_units,
)


# ------------------------------------------------------------------
# Queries — coaching signals from unique data
# ------------------------------------------------------------------

COACHING_SIGNALS_QUERY = """
SELECT
    account, tenant_id, strategy,
    total_closed, reliable_contracts, pct_contracts_reliable,
    avg_giveback_pct, avg_pnl_given_back, avg_days_held_past_peak,
    optimal_exit_rate, avg_pct_premium_captured, avg_actual_pnl,
    total_pnl_given_back,
    best_dte_bucket, best_dte_win_rate, best_dte_trades,
    worst_dte_bucket, worst_dte_win_rate, worst_dte_trades
FROM `ccwj-dbt.analytics.mart_coaching_signals`
{where}
ORDER BY total_pnl_given_back DESC
"""

# Coverage denominator is contracts held in the option-marks window
# (close_date >= first captured mark), not lifetime closed. Reads
# int_option_exit_analysis directly so this card is correct even before
# mart_coaching_signals.eligible_closed has been rebuilt. Projects
# tenant_id for the fail-closed DataFrame filter.
EXIT_COVERAGE_QUERY = """
WITH marks AS (
  SELECT MIN(date) AS marks_start
  FROM `ccwj-dbt.analytics.int_option_marks_daily`
)
SELECT
    e.tenant_id,
    e.strategy,
    COUNT(*) AS total_closed,
    COUNTIF(e.close_date >= m.marks_start) AS eligible_closed,
    COUNTIF(e.data_reliable) AS reliable_contracts
FROM `ccwj-dbt.analytics.int_option_exit_analysis` e
CROSS JOIN marks m
{where}
GROUP BY 1, 2
"""

RECENT_EXITS_QUERY = """
SELECT
    tenant_id,
    trade_symbol, underlying_symbol, strategy, direction,
    open_date, close_date, close_type, days_in_trade,
    actual_pnl, peak_unrealized_pnl, peak_date,
    days_held_past_peak, pnl_given_back, giveback_pct,
    pct_of_premium_captured, optimal_exit,
    snapshot_count, snapshot_density, data_reliable
FROM `ccwj-dbt.analytics.int_option_exit_analysis`
WHERE close_date >= @since_date
  AND data_reliable = true
  {tenant_filter}
ORDER BY pnl_given_back DESC
LIMIT 20
"""

INSIGHTS_DATA_QUERY = """
SELECT
    account, tenant_id, symbol, strategy, status,
    total_pnl, realized_pnl, unrealized_pnl,
    total_premium_received, total_premium_paid,
    num_trade_groups, num_individual_trades,
    num_winners, num_losers, win_rate,
    avg_pnl_per_trade, avg_days_in_trade,
    first_trade_date, last_trade_date,
    total_dividend_income, total_return
FROM `ccwj-dbt.analytics.positions_summary`
{where}
ORDER BY account, symbol, strategy
"""

BEHAVIOR_OBSERVATIONS_QUERY = """
SELECT
    account,
    tenant_id,
    trade_symbol,
    underlying_symbol,
    strategy,
    open_date,
    close_date,
    size_vs_30d_baseline,
    size_vs_90d_baseline,
    strategy_win_rate_180d,
    strategy_prior_trades_180d,
    consecutive_losses_before,
    observation_text,
    anomaly_score,
    is_anomaly
FROM `ccwj-dbt.ml_models.account_trade_insights`
WHERE observation_text IS NOT NULL
  AND open_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
  {tenant_filter}
ORDER BY anomaly_score DESC, open_date DESC
LIMIT 5
"""


# Latest ISO week of closed classification rows, one row per contract
# (or equity session). Ask AI summarizes these in Python so a same-day
# spread is one result and best/worst is the true max/min across
# accounts. ``mart_weekly_summary`` stays the Overview grain — this
# query does not replace it. Dividends and opens are repeated scalars
# from that mart for the same week.
WEEKLY_QA_QUERY = """
WITH bounds AS (
  SELECT MAX(DATE_TRUNC(close_date, ISOWEEK)) AS week_start
  FROM `ccwj-dbt.analytics.int_strategy_classification`
  WHERE status = 'Closed'
    AND close_date IS NOT NULL
    {tenant_and}
),
week_side AS (
  SELECT
    b.week_start,
    (
      SELECT SUM(w.dividends_amount)
      FROM `ccwj-dbt.analytics.mart_weekly_summary` w
      WHERE w.week_start = b.week_start
      {tenant_and}
    ) AS dividends_amount,
    (
      SELECT SUM(w.trades_opened)
      FROM `ccwj-dbt.analytics.mart_weekly_summary` w
      WHERE w.week_start = b.week_start
      {tenant_and}
    ) AS trades_opened
  FROM bounds b
  WHERE b.week_start IS NOT NULL
)
SELECT
  side.week_start,
  side.dividends_amount,
  side.trades_opened,
  s.tenant_id,
  s.account,
  s.user_id,
  s.symbol,
  s.strategy,
  s.trade_symbol,
  s.open_date,
  s.close_date,
  s.option_expiry,
  s.status,
  s.total_pnl,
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
JOIN week_side side
  ON DATE_TRUNC(s.close_date, ISOWEEK) = side.week_start
WHERE s.status = 'Closed'
  AND s.close_date IS NOT NULL
  {tenant_and}
"""

# Portfolio-level “discovery” metrics (calendar, concentration, DTE, post-loss
# sequence). One row; scoped with {tenant_clause} = _tenant_sql_and(...).
# Mirrors logic we would put in dbt except the tenancy filter is request-time.
_DISCOVERY_SQL = """
WITH rel AS (
  SELECT
    e.close_date,
    e.giveback_pct,
    e.pnl_given_back,
    e.underlying_symbol,
    e.dte_at_open,
    e.direction,
    e.account,
    e.user_id
  FROM `ccwj-dbt.analytics.int_option_exit_analysis` e
  WHERE e.data_reliable
  {tenant_clause}
),

dow_agg AS (
  SELECT
    extract(dayofweek from close_date) AS dow_num,
    count(*) AS n_trades,
    avg(giveback_pct) AS avg_gb,
    sum(pnl_given_back) AS sum_gb_dollars
  FROM rel
  GROUP BY 1
  HAVING count(*) >= 4
),

dow_wide AS (
  SELECT
    (select count(*) from dow_agg) AS dow_bucket_count,

    (select dow_num from dow_agg order by avg_gb desc, n_trades desc limit 1) AS worst_dow_num,
    (select avg_gb from dow_agg order by avg_gb desc, n_trades desc limit 1) AS worst_dow_avg_gb,
    (select n_trades from dow_agg order by avg_gb desc, n_trades desc limit 1) AS worst_dow_n,

    (select dow_num from dow_agg order by avg_gb asc, n_trades desc limit 1) AS best_dow_num,
    (select avg_gb from dow_agg order by avg_gb asc, n_trades desc limit 1) AS best_dow_avg_gb,
    (select n_trades from dow_agg order by avg_gb asc, n_trades desc limit 1) AS best_dow_n
),

tot_gb AS (
  SELECT COALESCE(SUM(pnl_given_back), 0) AS total_givenback_dollars FROM rel
),

top_sym_ranked AS (
  SELECT underlying_symbol AS sym, SUM(pnl_given_back) AS gb
  FROM rel
  GROUP BY 1
  ORDER BY gb DESC
  LIMIT 1
),

sym_stats AS (
  SELECT
    tg.total_givenback_dollars AS total_givenback_dollars,
    t.sym AS top_symbol,
    t.gb AS top_symbol_givenback_sum,
    CASE
      WHEN tg.total_givenback_dollars > 300 AND t.gb IS NOT NULL THEN
        ROUND(100.0 * t.gb / tg.total_givenback_dollars, 1)
    END AS symbol_giveback_concentration_pct
  FROM tot_gb tg
  LEFT JOIN top_sym_ranked t ON TRUE
),

sold_dte AS (
  SELECT
    countif(direction = 'Sold' and dte_at_open is not null and dte_at_open <= 14) AS n_short_open,
    countif(direction = 'Sold' and dte_at_open is not null and dte_at_open >= 45) AS n_long_open,
    avg(case when direction = 'Sold' and dte_at_open is not null and dte_at_open <= 14
        then giveback_pct end) AS short_avg_gb,
    avg(case when direction = 'Sold' and dte_at_open is not null and dte_at_open >= 45
        then giveback_pct end) AS long_avg_gb
  FROM rel
),

seq_grouped AS (
  SELECT
    s.tenant_id,
    s.symbol,
    s.strategy,
    s.open_date,
    s.trade_symbol,
    s.option_expiry,
    s.close_date,
    s.status,
    s.is_winner,
    s.total_pnl,
    CASE
      WHEN s.strategy IN ({spread_list})
        THEN CONCAT(
          CAST(s.open_date AS STRING), '|',
          COALESCE(
            REGEXP_EXTRACT(s.trade_symbol, r'(\\d{{6}})[CP]'),
            CAST(s.option_expiry AS STRING),
            s.trade_symbol
          ), '|',
          COALESCE(CAST((
            SELECT MAX(GREATEST(
              COALESCE(c.contracts_sold_to_open, 0),
              COALESCE(c.contracts_bought_to_open, 0)
            ))
            FROM `ccwj-dbt.analytics.int_option_contracts` c
            WHERE c.tenant_id IS NOT DISTINCT FROM s.tenant_id
              AND c.account = s.account
              AND c.user_id IS NOT DISTINCT FROM s.user_id
              AND c.trade_symbol = s.trade_symbol
          ) AS STRING), '0')
        )
      ELSE s.trade_symbol
    END AS unit_key
  FROM `ccwj-dbt.analytics.int_strategy_classification` s
  WHERE s.trade_group_type = 'option_contract'
    AND s.open_date IS NOT NULL
    {sequence_clause}
),

seq_units AS (
  SELECT
    tenant_id,
    MAX(close_date) AS close_date,
    unit_key,
    -- An open leg drops the whole structure. A $0 leg does not: the
    -- unit's win or loss is the net, and a $0 net is neither.
    LOGICAL_AND(status = 'Closed') AS all_closed,
    SUM(total_pnl) AS total_pnl
  FROM seq_grouped
  GROUP BY tenant_id, symbol, strategy, open_date, unit_key
),

seq_decided AS (
  SELECT
    tenant_id,
    close_date,
    unit_key,
    CASE
      WHEN NOT all_closed THEN NULL
      WHEN ROUND(total_pnl, 2) > 0 THEN 'Winner'
      WHEN ROUND(total_pnl, 2) < 0 THEN 'Loser'
      ELSE NULL
    END AS outcome
  FROM seq_units
),

seq_ordered AS (
  SELECT
    outcome,
    LAG(outcome) OVER (
      PARTITION BY tenant_id
      ORDER BY close_date, unit_key
    ) AS prev_trade_outcome
  FROM seq_decided
  WHERE outcome IS NOT NULL
),

seq_agg AS (
  SELECT
    count(*) AS n_closed_seq,
    countif(prev_trade_outcome = 'Loser') AS n_after_loss,
    countif(prev_trade_outcome = 'Loser' AND outcome = 'Winner') AS wins_after_loss,
    countif(outcome = 'Winner') AS wins_total
  FROM seq_ordered
)

SELECT
  (select count(*) from rel) AS reliable_contracts,

  dw.dow_bucket_count,

  dw.worst_dow_num,
  dw.worst_dow_avg_gb,
  dw.worst_dow_n,
  dw.best_dow_num,
  dw.best_dow_avg_gb,
  dw.best_dow_n,

  case
    when dw.dow_bucket_count >= 2
         and dw.worst_dow_num is not null
         and dw.best_dow_num is not null
         and dw.worst_dow_num != dw.best_dow_num
      then round(dw.worst_dow_avg_gb - dw.best_dow_avg_gb, 1)
    else null
  end AS weekday_gb_spread_pp,

  ss.total_givenback_dollars,
  ss.top_symbol,
  ss.top_symbol_givenback_sum,
  ss.symbol_giveback_concentration_pct,

  sd.n_short_open,
  sd.n_long_open,
  round(sd.short_avg_gb, 1) AS short_dte_avg_giveback_pp,
  round(sd.long_avg_gb, 1) AS long_dte_avg_giveback_pp,
  case
    when sd.n_short_open >= 8 and sd.n_long_open >= 8
      then round(sd.short_avg_gb - sd.long_avg_gb, 1)
    else null
  end AS sold_short_vs_long_gb_gap_pp,

  sa.n_closed_seq,
  sa.n_after_loss,
  sa.wins_after_loss,
  round(safe_divide(sa.wins_total, nullif(sa.n_closed_seq, 0)), 4) AS overall_trade_wr,
  round(safe_divide(sa.wins_after_loss, nullif(sa.n_after_loss, 0)), 4)
    AS win_rate_after_prior_loss,
  /* Positive => next trade wins more often after a prior loss vs your overall WR. */
  round(
      safe_divide(sa.wins_after_loss, nullif(sa.n_after_loss, 0))
      - safe_divide(sa.wins_total, nullif(sa.n_closed_seq, 0)),
      4
  ) AS rebound_vs_overall_gap
FROM dow_wide dw
CROSS JOIN sym_stats ss
CROSS JOIN sold_dte sd
CROSS JOIN seq_agg sa
"""

def _spread_strategy_sql():
    """Quoted strategy names for the discovery sequence IN-list.

    Same set as ``outcome_units.SPREAD_STRATEGIES`` so a new spread
    label cannot group on one page and stay split on another.
    """
    return ", ".join(f"'{name}'" for name in sorted(SPREAD_STRATEGIES))


# BigQuery EXTRACT(dayofweek): Sunday = 1 ... Saturday = 7
_DOW_EN = {
    1: "Sunday",
    2: "Monday",
    3: "Tuesday",
    4: "Wednesday",
    5: "Thursday",
    6: "Friday",
    7: "Saturday",
}


def _safe_float(x, default=None):
    try:
        if x is None or (isinstance(x, float) and pd.isna(x)):
            return default
        return float(x)
    except (TypeError, ValueError):
        return default


def _discovery_cards_from_series(r: pd.Series):
    """Build ranked discovery cards + a DISCOVERY LAB block for Gemini.

    Thresholds emphasize surprising *contrasts* backed by sufficient n.
    """
    cards = []
    n_rel = int(_safe_float(r.get("reliable_contracts"), 0) or 0)
    if n_rel < 12:
        return [], ""

    dow_spread = _safe_float(r.get("weekday_gb_spread_pp"))
    dow_cnt = int(_safe_float(r.get("dow_bucket_count"), 0) or 0)
    wn = r.get("worst_dow_num")
    bn = r.get("best_dow_num")
    if dow_spread is not None and dow_cnt >= 2 and dow_spread >= 10:
        ww = _DOW_EN.get(int(wn), "?") if pd.notna(wn) else "?"
        bw = _DOW_EN.get(int(bn), "?") if pd.notna(bn) else "?"
        wf = _safe_float(r.get("worst_dow_avg_gb"))
        bf = _safe_float(r.get("best_dow_avg_gb"))
        cards.append({
            "tag": "Calendar",
            "title": "Your closes look different by weekday",
            "stat": f"+{dow_spread:.0f} points",
            "body": (
                f"On **{ww}** closes, about **{wf:.0f}%** of the best value while you held it was gone by the time you closed, "
                f"on average. On **{bw}**, that average is about **{bf:.0f}%**."
            ),
            "score": dow_spread * 3.5,
            "muted": "",
        })

    conc = _safe_float(r.get("symbol_giveback_concentration_pct"))
    tot_gb = _safe_float(r.get("total_givenback_dollars"))
    tsym = r.get("top_symbol")
    if conc is not None and tot_gb and tot_gb > 200 and conc >= 34 and pd.notna(tsym):
        cards.append({
            "tag": "Concentration",
            "title": "One symbol accounts for a large share of giveback",
            "stat": f"{conc:.0f}% of ${tot_gb:,.0f}",
            "body": (
                f"About **{conc:.0f}%** of the dollars between the best value while you held it and the close is on **{tsym}**. "
                f"The rest of the book is smaller."
            ),
            "score": conc * 2.8,
            "muted": "",
            "concentration_pct": float(conc),
            "total_dollars": float(tot_gb),
            "top_symbol": str(tsym),
        })

    dte_gap = _safe_float(r.get("sold_short_vs_long_gb_gap_pp"))
    ns = int(_safe_float(r.get("n_short_open"), 0) or 0)
    nl = int(_safe_float(r.get("n_long_open"), 0) or 0)
    if dte_gap is not None and ns >= 8 and nl >= 8 and abs(dte_gap) >= 11:
        sh = _safe_float(r.get("short_dte_avg_giveback_pp"))
        lg = _safe_float(r.get("long_dte_avg_giveback_pp"))
        if dte_gap > 0:
            cards.append({
                "tag": "Timing",
                "title": "Options you sold with little time left give back more than longer-dated ones",
                "stat": f"+{dte_gap:.0f} points",
                "body": (
                    f"Options you sold inside about 14 days to expiry give back about **{sh:.0f}%** of the best value while you held them, "
                    f"on average. Options you sold beyond about 45 days give back about **{lg:.0f}%**."
                ),
                "score": abs(dte_gap) * 2.9,
                "muted": "Options you sold only.",
            })
        else:
            cards.append({
                "tag": "Timing",
                "title": "Longer-dated options you sold give back more than short-dated ones",
                "stat": f"{signed_points(dte_gap, 0)} points",
                "body": (
                    f"Options you sold beyond about 45 days to expiry give back about **{lg:.0f}%** of the best value while you held them. "
                    f"Options you sold inside about 14 days give back about **{sh:.0f}%**."
                ),
                "score": abs(dte_gap) * 2.9,
                "muted": "Options you sold only.",
            })

    rgap = _safe_float(r.get("rebound_vs_overall_gap"))
    n_al = int(_safe_float(r.get("n_after_loss"), 0) or 0)
    n_seq = int(_safe_float(r.get("n_closed_seq"), 0) or 0)
    ov = _safe_float(r.get("overall_trade_wr"))
    al = _safe_float(r.get("win_rate_after_prior_loss"))
    if rgap is not None and abs(rgap) >= 0.07 and n_al >= 14 and ov is not None and al is not None:
        pct_overall = ov * 100
        pct_al = al * 100
        if rgap >= 0.07:
            cards.append({
                "tag": "Sequence",
                "title": "Win rate is higher on the trade after a loss",
                "stat": f"+{rgap * 100:.1f} points vs your usual win rate",
                "body": (
                    f"After a losing close, the next option trade won about **{pct_al:.0f}%** of the time, "
                    f"versus about **{pct_overall:.0f}%** overall. That is {n_al} trades after a loss."
                ),
                "score": abs(rgap) * 500,
                "muted": (
                    f"Across {n_seq:,} closed option trades in sequence. "
                    "A spread counts as one. A $0 close is neither."
                ),
            })
        elif rgap <= -0.07:
            cards.append({
                "tag": "Sequence",
                "title": "Win rate is lower on the trade after a loss",
                "stat": f"{signed_points(rgap * 100, 1)} points vs your usual win rate",
                "body": (
                    f"After a losing close, the next option trade won about **{pct_al:.0f}%** of the time, "
                    f"versus about **{pct_overall:.0f}%** overall."
                ),
                "score": abs(rgap) * 520,
                "muted": (
                    f"Across {n_seq:,} closed option trades in sequence. "
                    "A spread counts as one. A $0 close is neither."
                ),
            })

    if not cards:
        return [], ""

    cards.sort(key=lambda c: float(c["score"]), reverse=True)
    for i, c in enumerate(cards):
        c["rank"] = i + 1
    blob_lines = [
        "DISCOVERY LAB (deterministic contrasts; not advice):",
        f"- Snapshot-quality contracts summarized: ~{n_rel} reliable closes (backed by daily prices).",
    ]
    for c in cards[:5]:
        blob_lines.append(f"- [{c['tag']}] {c['title']}: {_strip_md_for_brief(c['body'])}")
    return cards[:5], "\n".join(blob_lines)


def _strip_md_for_brief(s: str) -> str:
    return s.replace("**", "").replace("*", "")


def _format_recent_exit_line(sym, strat, peak, pnl, given_back, days_past,
                            close_label=None):
    """One recent-close fact for Ask AI.

    A literal ``+$`` in front of a formatted negative prints ``+$-400``.
    The sign belongs in front of the dollar sign.
    """
    when = f" on {close_label}" if close_label else ""
    return (
        f"  - {sym} ({strat}) contract{when}: best value while open "
        f"{fmt_money(peak, 0, signed=True)}, closed at "
        f"{fmt_money(pnl, 0, signed=True)}, given back "
        f"{fmt_money(given_back, 0)} "
        f"({int(days_past or 0)} days after the high)"
    )


def strategy_display_label(name, account, tenant_id, name_counts, tenant_labels=None):
    """Attach an account nickname when the same strategy name is repeated.

    Exit Timing "By Strategy" does not use this. Those cards collapse
    through ``_rollup_exit_signals`` — two Covered Call books are one
    row, not "Covered Call" twice and not "Covered Call · Schwab Account"
    twice when both accounts share that display name.
    """
    label_name = (name or "").strip()
    if not label_name:
        return ""
    if (name_counts or {}).get(label_name, 0) <= 1:
        return label_name
    account_label = ""
    if tenant_labels and tenant_id:
        account_label = (
            tenant_labels.get(tenant_id)
            or tenant_labels.get(str(tenant_id))
            or ""
        )
    account_label = (account_label or account or "").strip()
    if account_label:
        return f"{label_name} · {account_label}"
    return label_name


# A strategy card needs this many reliable contracts after accounts are
# combined. Below that, the average is too noisy to label.
_MIN_RELIABLE_FOR_STRATEGY_ROW = 3

# "4 of 391 closed contracts" in a saved narration. Small "N of M" phrases
# (a single example trade) are not coverage claims.
_COVERAGE_CITE_RE = re.compile(
    r"(\d[\d,]*)\s+of\s+(\d[\d,]*)\s+(?:closed\s+)?contracts",
    re.IGNORECASE,
)


def _strategy_label(value):
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return "Other Option"
    text = str(value).strip()
    if not text or text.lower() == "nan":
        return "Other Option"
    return text


def _rollup_exit_signals(signals_df, min_trades=None):
    """One exit-timing row per strategy name.

    ``mart_coaching_signals`` is grained by (account, strategy). The
    Insights "By Strategy" list used to print that grain directly, so two
    accounts that both trade Covered Calls showed up as two rows with the
    same label and different stats. Dollars sum. Giveback and days past
    peak are weighted by reliable contracts so a 9-contract account does
    not count the same as a 4-contract account.
    """
    if signals_df is None or getattr(signals_df, "empty", True):
        return []

    grouped = {}
    for _, r in signals_df.iterrows():
        name = _strategy_label(r.get("strategy"))
        g = grouped.setdefault(name, {
            "strategy": name,
            "giveback_weighted": 0.0,
            "days_weighted": 0.0,
            "weight": 0,
            "pnl_given_back": 0.0,
            "trades": 0,
            "total_closed": 0,
            "premium_weighted": 0.0,
            "premium_weight": 0,
            "accounts": set(),
            "tenants": set(),
            "best_dte_bucket": None,
            "best_dte_win_rate": 0.0,
            "best_dte_trades": 0,
            "worst_dte_bucket": None,
            "worst_dte_win_rate": 0.0,
            "worst_dte_trades": 0,
        })
        n = int(r.get("reliable_contracts") or 0)
        closed = int(r.get("total_closed") or 0)
        g["trades"] += n
        g["total_closed"] += closed
        g["pnl_given_back"] += float(r.get("total_pnl_given_back") or 0)
        g["giveback_weighted"] += float(r.get("avg_giveback_pct") or 0) * n
        g["days_weighted"] += float(r.get("avg_days_held_past_peak") or 0) * n
        g["weight"] += n
        account = r.get("account")
        if account is not None and not (isinstance(account, float) and pd.isna(account)):
            label = str(account).strip()
            if label and label.lower() != "nan":
                g["accounts"].add(label)
        tenant = r.get("tenant_id")
        if tenant is not None and not (isinstance(tenant, float) and pd.isna(tenant)):
            tid = str(tenant).strip()
            if tid and tid.lower() != "nan":
                g["tenants"].add(tid)
        prem = float(r.get("avg_pct_premium_captured") or 0)
        if prem:
            g["premium_weighted"] += prem * max(n, 1)
            g["premium_weight"] += max(n, 1)
        bt = int(float(r.get("best_dte_trades") or 0))
        best_bucket = r.get("best_dte_bucket")
        if best_bucket and not (isinstance(best_bucket, float) and pd.isna(best_bucket)):
            if bt >= g["best_dte_trades"]:
                g["best_dte_bucket"] = str(best_bucket)
                g["best_dte_win_rate"] = float(r.get("best_dte_win_rate") or 0)
                g["best_dte_trades"] = bt
        wt = int(float(r.get("worst_dte_trades") or 0))
        worst_bucket = r.get("worst_dte_bucket")
        if worst_bucket and not (isinstance(worst_bucket, float) and pd.isna(worst_bucket)):
            if wt >= g["worst_dte_trades"]:
                g["worst_dte_bucket"] = str(worst_bucket)
                g["worst_dte_win_rate"] = float(r.get("worst_dte_win_rate") or 0)
                g["worst_dte_trades"] = wt

    if min_trades is None:
        min_trades = _MIN_RELIABLE_FOR_STRATEGY_ROW
    rows = []
    for g in grouped.values():
        if g["trades"] < min_trades:
            continue
        weight = g["weight"] or 1
        rows.append({
            "strategy": g["strategy"],
            "giveback_pct": g["giveback_weighted"] / weight,
            "days_past_peak": g["days_weighted"] / weight,
            "pnl_given_back": g["pnl_given_back"],
            "trades": g["trades"],
            "total_closed": g["total_closed"],
            "pct_reliable": (
                100.0 * g["trades"] / g["total_closed"] if g["total_closed"] else 0
            ),
            "pct_premium_captured": (
                g["premium_weighted"] / g["premium_weight"] if g["premium_weight"] else 0
            ),
            # Prefer tenant ids. Two Schwab accounts often share the
            # display label "Schwab Account", which would count as one.
            "account_count": len(g["tenants"]) if g["tenants"] else len(g["accounts"]),
            "strategy_label": g["strategy"],
            "best_dte_bucket": g["best_dte_bucket"],
            "best_dte_win_rate": g["best_dte_win_rate"],
            "best_dte_trades": g["best_dte_trades"],
            "worst_dte_bucket": g["worst_dte_bucket"],
            "worst_dte_win_rate": g["worst_dte_win_rate"],
            "worst_dte_trades": g["worst_dte_trades"],
            "below_minimum": g["trades"] < _MIN_RELIABLE_FOR_STRATEGY_ROW,
        })
    rows.sort(key=lambda row: row["pnl_given_back"], reverse=True)
    return rows


def _exit_timing_headlines(rows, reliable_contracts, total_closed):
    """The four numbers on the Exit Timing cards.

    Giveback and days-after-the-high are weighted by scored closes
    (``trades``). A 200-close strategy counts more than a 3-close one.
    Coverage stays book-wide: contracts below the per-strategy minimum
    still count in "15 of 410".
    """
    if not rows:
        return None
    weight = sum(int(r.get("trades") or 0) for r in rows) or len(rows)
    total_closed = int(total_closed or 0)
    reliable_contracts = int(reliable_contracts or 0)
    return {
        "total_given_back": float(sum(r["pnl_given_back"] for r in rows)),
        "avg_giveback": float(
            sum(float(r["giveback_pct"]) * int(r.get("trades") or 0) for r in rows) / weight
        ),
        "avg_days": float(
            sum(float(r["days_past_peak"]) * int(r.get("trades") or 0) for r in rows) / weight
        ),
        "reliable_contracts": reliable_contracts,
        "total_closed": total_closed,
        "pct_reliable": (
            round(reliable_contracts / total_closed * 100, 0) if total_closed else 0
        ),
    }


def _display_dollars(row, key="display_given_back", raw_key="pnl_given_back"):
    shown = row.get(key)
    if shown is None:
        shown = row.get(raw_key)
    number = whole_dollars(shown)
    return 0 if number is None else number


def _assemble_exit_timing(named, small, full_dollars, reliable, eligible):
    """Strategy rows whose displayed dollars add up to the headline.

    Strategies under the row minimum stay out of the percent. Their
    dollars still sit on the headline, in an Other strategies row when
    they round to at least a dollar.
    """
    headlines = _exit_timing_headlines(
        named, reliable, eligible) if named else None
    other_dollars = float(sum(s["pnl_given_back"] for s in small))
    other_trades = int(sum(int(s.get("trades") or 0) for s in small))
    other_closed = int(sum(int(s.get("total_closed") or 0) for s in small))
    displayed = list(named)
    if other_trades > 0 and abs(other_dollars) >= 0.5:
        displayed.append({
            "strategy": "Other strategies",
            "strategy_label": "Other strategies",
            "is_other": True,
            "pnl_given_back": other_dollars,
            "trades": other_trades,
            "total_closed": other_closed,
            "giveback_pct": 0.0,
            "days_past_peak": 0.0,
            "pct_premium_captured": 0.0,
            "account_count": 0,
        })
    if not displayed:
        return displayed, headlines
    shown = allocate_rounded(
        [s["pnl_given_back"] for s in displayed], full_dollars)
    for row, dollars in zip(displayed, shown):
        row["display_given_back"] = dollars
    if headlines is None:
        eligible_n = int(eligible or 0)
        reliable_n = int(reliable or 0)
        weight = sum(int(s.get("trades") or 0) for s in small) or 1
        # No strategy cleared the row minimum. A 0% headline next to a
        # real giveback dollar reads as "nothing was given back."
        headlines = {
            "total_given_back": float(full_dollars or 0),
            "avg_giveback": float(sum(
                float(s.get("giveback_pct") or 0) * int(s.get("trades") or 0)
                for s in small
            ) / weight),
            "avg_days": float(sum(
                float(s.get("days_past_peak") or 0) * int(s.get("trades") or 0)
                for s in small
            ) / weight),
            "reliable_contracts": reliable_n,
            "total_closed": eligible_n,
            "pct_reliable": (
                round(reliable_n / eligible_n * 100, 0) if eligible_n else 0
            ),
            "percent_includes_small": True,
        }
    else:
        headlines["percent_includes_small"] = False
    headlines["total_given_back"] = float(full_dollars or 0)
    headlines["display_total"] = sum(shown)
    return displayed, headlines


def _window_closed(window_by_strategy, strategy):
    """Marks-window closed count for one strategy name.

    A null strategy is labeled Other Option on the card and may be
    blank on the coverage query. Lifetime closed is not a substitute.
    """
    key = str(strategy or "")
    if key in window_by_strategy:
        return window_by_strategy[key]
    if key == "Other Option":
        for alias in ("", "None", "nan"):
            if alias in window_by_strategy:
                return window_by_strategy[alias]
    return None


def align_exit_counts(rows, reliable, eligible):
    """Make strategy counts add up to the headline scored/closed pair.

    ``trades`` is scored closes. ``total_closed`` is closed contracts
    (the marks window when that frame is loaded). A strategy with
    closed contracts and zero scored closes still belongs in the
    closed count, on Other strategies.
    """
    if not rows:
        return rows
    reliable = int(reliable or 0)
    eligible = int(eligible or 0)

    def _scored():
        return sum(int(r.get("trades") or 0) for r in rows)

    def _closed():
        return sum(int(r.get("total_closed") or 0) for r in rows)

    gap_scored = reliable - _scored()
    gap_closed = eligible - _closed()
    other = next((r for r in rows if r.get("is_other")), None)
    if (gap_scored > 0 or gap_closed > 0) and other is None:
        other = {
            "strategy": "Other strategies",
            "strategy_label": "Other strategies",
            "is_other": True,
            "pnl_given_back": 0.0,
            "display_given_back": 0,
            "trades": 0,
            "total_closed": 0,
            "giveback_pct": 0.0,
            "days_past_peak": 0.0,
            "pct_premium_captured": 0.0,
            "account_count": 0,
        }
        rows.append(other)
    if other is not None and (gap_scored > 0 or gap_closed > 0):
        if gap_scored > 0:
            other["trades"] = int(other.get("trades") or 0) + gap_scored
        if gap_closed > 0:
            other["total_closed"] = int(other.get("total_closed") or 0) + gap_closed
        if int(other.get("trades") or 0) > int(other.get("total_closed") or 0):
            other["total_closed"] = int(other["trades"])

    excess = _closed() - eligible
    if excess > 0:
        donors = sorted(
            rows,
            key=lambda r: int(r.get("total_closed") or 0) - int(r.get("trades") or 0),
            reverse=True,
        )
        for row in donors:
            if excess <= 0:
                break
            room = int(row.get("total_closed") or 0) - int(row.get("trades") or 0)
            if room <= 0:
                continue
            cut = min(room, excess)
            row["total_closed"] = int(row["total_closed"]) - cut
            excess -= cut
    return rows


def stamp_recent_exits(rows, anchor=None):
    """Human dates, and whole dollars that add up across the visible rows.

    Visible rows are the ones the table prints (given back over $10).
    Their total is those closes, not the exit-timing headline.
    """
    from datetime import date
    anchor = anchor or date.today()
    for row in rows:
        row["close_label"] = session_date(row.get("close_date"), anchor=anchor)
    visible = [row for row in rows if float(row.get("given_back") or 0) > 10]
    if not visible:
        return {"actual": 0, "peak": 0, "given_back": 0}
    fields = (
        ("actual_pnl", "display_actual"),
        ("peak_pnl", "display_peak"),
        ("given_back", "display_given_back"),
    )
    totals = {}
    for raw_key, display_key in fields:
        raws = [row.get(raw_key) or 0 for row in visible]
        shown = allocate_rounded(raws, sum(float(value) for value in raws))
        for row, dollars in zip(visible, shown):
            row[display_key] = dollars
        totals[display_key] = sum(shown)
    return {
        "actual": totals["display_actual"],
        "peak": totals["display_peak"],
        "given_back": totals["display_given_back"],
    }


def align_giveback_concentration(cards, headline_dollars):
    """Point a concentration card at the headline dollar when that is honest.

    The discovery total is every scored close. The headline is the same
    money once small strategies are included, apart from mart rounding.
    When those two whole-dollar totals differ, the percent is rescaled
    only while it still describes a share of the headline. Otherwise the
    card names both dollars.
    """
    headline = whole_dollars(headline_dollars)
    if headline is None or not cards:
        return cards
    for card in cards:
        if card.get("tag") != "Concentration":
            continue
        conc = card.get("concentration_pct")
        tot = card.get("total_dollars")
        symbol = card.get("top_symbol") or ""
        if conc is None or tot is None:
            continue
        discovery = whole_dollars(tot)
        if discovery is None:
            continue
        if discovery == headline:
            pct_txt = f"{float(conc):.0f}"
            card["stat"] = f"{pct_txt}% of ${headline:,.0f}"
            card["body"] = (
                f"About **{pct_txt}%** of the dollars between the best value "
                f"while you held it and the close is on **{symbol}**. "
                f"The rest of the book is smaller."
            )
            continue
        base = float(headline_dollars) if headline_dollars else float(headline)
        if not base:
            continue
        scaled = float(conc) * float(tot) / base
        shown_pct = int(f"{scaled:.0f}")
        if 0 < shown_pct <= 100:
            card["stat"] = f"{shown_pct}% of ${headline:,.0f}"
            card["body"] = (
                f"About **{shown_pct}%** of the dollars between the best value "
                f"while you held it and the close is on **{symbol}**. "
                f"The rest of the book is smaller."
            )
            continue
        card["stat"] = f"{float(conc):.0f}% of ${discovery:,.0f}"
        card["muted"] = (
            f"That share is of ${discovery:,.0f} in scored giveback. "
            f"The headline is ${headline:,.0f}."
        )
    return cards


def _format_exit_timing_brief(headlines, rows):
    """Plain-text copy of the live cards. Ask AI must quote this block."""
    total = headlines.get("display_total", headlines["total_given_back"])
    lines = [
        "CANONICAL EXIT TIMING (these are the live Insights cards. "
        "Quote these figures exactly. Do not recompute a different total, "
        "giveback percent, coverage count, or strategy name.):",
        (
            f"- Given back: ${float(total):,.0f} "
            "(gap from the best value while the option was open to the close; "
            "scored closes only; opens are not included)"
        ),
        (
            f"- Of the best value: {headlines['avg_giveback']:.0f}% "
            "(weighted by scored closes)"
        ),
        f"- Days after the high: {headlines['avg_days']:.0f}",
        (
            f"- Scored closes: {headlines['reliable_contracts']} of "
            f"{headlines['total_closed']} closed contracts "
            f"({headlines['pct_reliable']:.0f}%)"
        ),
        (
            "BY STRATEGY (exit-timing order, dollars given back. "
            "This is not the Strategies page, which ranks by lifetime P&L. "
            "Use these names as written — do not rename a row.):"
        ),
    ]
    for s in rows:
        dollars = _display_dollars(s)
        label = s.get("strategy_label") or s["strategy"]
        count = (
            f"{s['trades']} scored of {int(s.get('total_closed') or 0)} closed"
        )
        if s.get("is_other"):
            if headlines.get("percent_includes_small"):
                percent_note = (
                    "These closes are in the headline dollar, the scored-close "
                    "count, and the percent."
                )
            else:
                percent_note = (
                    "These closes are in the headline dollar and the scored-close "
                    "count. They are not in the percent."
                )
            lines.append(
                f"- {label}: ${dollars:,.0f} given back, {count}. {percent_note}"
            )
            continue
        accounts = ""
        if int(s.get("account_count") or 0) > 1:
            accounts = f", {int(s['account_count'])} accounts combined"
        lines.append(
            f"- {label}: ${dollars:,.0f} given back, "
            f"{s['giveback_pct']:.0f}% of the best value, "
            f"{s['days_past_peak']:.0f} days after the high, "
            f"{count}"
            f"{accounts}."
        )
    return "\n".join(lines)


def analysis_coverage_conflict(text, reliable, total):
    """Return the first coverage cite that disagrees with the live cards.

    Saved narrations say "4 of 391 closed contracts" long after the cards
    have moved to 15 of 410. Small example counts are ignored.
    """
    if not text or not total:
        return None
    live_rel = int(reliable or 0)
    live_tot = int(total or 0)
    for match in _COVERAGE_CITE_RE.finditer(str(text)):
        cited_rel = int(match.group(1).replace(",", ""))
        cited_tot = int(match.group(2).replace(",", ""))
        if cited_tot < 20:
            continue
        if cited_rel != live_rel or cited_tot != live_tot:
            return {
                "cited_reliable": cited_rel,
                "cited_total": cited_tot,
                "live_reliable": live_rel,
                "live_total": live_tot,
            }
    return None


def _insights_scope_narrowed():
    """True when the request is a group, account, or tenant slice.

    The saved AI Analysis is one row per user (the whole book). A narrowed
    page must not show that text next to scoped cards.
    """
    try:
        return bool(_scope_keep_kwargs())
    except Exception:
        return False


def _ask_thread_for_page(user_id, *, scope_narrowed):
    """Saved Ask AI turns. The thread is whole-book, so a filter hides it."""
    if scope_narrowed:
        return []
    thread = []
    for msg in get_insight_messages(user_id, limit=_ASK_THREAD_LIMIT):
        content = msg.get("content") or ""
        thread.append({
            "role": msg.get("role"),
            "content": content,
            "html": (
                _md_to_html(content, compact_headings=True)
                if msg.get("role") == "assistant" else None
            ),
        })
    return thread


def _persist_ask_turn(user_id, question, answer_md, model_key, *, scope_narrowed):
    """Append a turn to the whole-book conversation.

    A filtered question is answered from the scoped brief and is not
    written into that whole-book thread.
    """
    if scope_narrowed:
        return
    append_insight_message(user_id, "user", question, model_key)
    append_insight_message(user_id, "assistant", answer_md, model_key)


def _exit_coverage(signals_df):
    """Coverage vs the option-marks window, not lifetime closed.

    Daily marks only exist from 2026-08-04. Dividing reliable contracts
    by lifetime closed (12 / 407) made a working pipeline look 3% healthy.
    ``eligible_closed`` is the in-window count; fall back to total_closed
    only if the mart has not been rebuilt with the new column yet.
    """
    if signals_df is None or signals_df.empty:
        return 0, 0, 0
    reliable = int(signals_df["reliable_contracts"].sum())
    if "eligible_closed" in signals_df.columns:
        eligible = int(signals_df["eligible_closed"].sum())
    else:
        eligible = int(signals_df["total_closed"].sum())
    pct = round(reliable / eligible * 100, 0) if eligible > 0 else 0
    return reliable, eligible, int(pct)


def _weighted_avg(frame, value_col, weight_col):
    w = frame[weight_col].sum()
    if w <= 0:
        return 0.0
    return float((frame[value_col] * frame[weight_col]).sum() / w)


def _strategy_exit_rows(signals_df, coverage_df=None):
    """Collapse (account × tenant × strategy) to one row per strategy.

    The mart is tenant-grained, so two Schwab accounts both labeled
    Covered Call used to render as duplicate rows (6 of 74 and 4 of 101).

    ``coverage_df`` supplies the marks-window denominator (eligible_closed)
    so "10 of 18" is in-window contracts, not lifetime.
    """
    if signals_df is None or signals_df.empty:
        return []
    cov_by_strat = None
    if coverage_df is not None and not coverage_df.empty:
        cov_by_strat = coverage_df.groupby("strategy", sort=False).agg(
            eligible_closed=("eligible_closed", "sum"),
            reliable_contracts=("reliable_contracts", "sum"),
        )
    rows = []
    for strategy, g in signals_df.groupby("strategy", sort=False):
        if cov_by_strat is not None and strategy in cov_by_strat.index:
            reliable = int(cov_by_strat.loc[strategy, "reliable_contracts"])
            eligible = int(cov_by_strat.loc[strategy, "eligible_closed"])
        else:
            reliable = int(g["reliable_contracts"].sum())
            denom_col = (
                "eligible_closed" if "eligible_closed" in g.columns
                else "total_closed"
            )
            eligible = int(g[denom_col].sum())
        if reliable < _MIN_RELIABLE_FOR_STRATEGY_ROW:
            continue
        rows.append({
            "strategy": strategy,
            "giveback_pct": _weighted_avg(g, "avg_giveback_pct", "reliable_contracts"),
            "days_past_peak": _weighted_avg(
                g, "avg_days_held_past_peak", "reliable_contracts"),
            "pnl_given_back": float(g["total_pnl_given_back"].sum()),
            "trades": reliable,
            "total_closed": eligible,
            "pct_reliable": round(reliable / eligible * 100, 0) if eligible > 0 else 0,
            "pct_premium_captured": _weighted_avg(
                g, "avg_pct_premium_captured", "reliable_contracts"),
        })
    rows.sort(key=lambda x: x["giveback_pct"], reverse=True)
    return rows


# ------------------------------------------------------------------
# Coaching brief builder — the core differentiator
# ------------------------------------------------------------------

def _build_coaching_brief(client, tenant_ids):
    """Build a structured coaching brief from pre-computed dbt signals.

    Returns (brief_text, coaching_data_dict) where coaching_data_dict
    contains the raw data for deterministic rendering in the template.
    """
    where = _tenant_sql_filter(tenant_ids)
    coverage_where = _tenant_sql_filter(tenant_ids, col="e.tenant_id")
    tenant_and = _tenant_sql_and(tenant_ids)
    sections = []
    coaching_data = {
        "signals": [],
        "recent_exits": [],
        "behavior_observations": [],
        "discoveries": [],
        "discovery_headline": None,
        "has_data": False,
        "total_closed": 0,
        "eligible_closed": 0,
        "reliable_contracts": 0,
        "pct_reliable": 0,
        "exit_timing": None,
        "exits_capped": False,
    }

    disco_cards = []
    disco_txt = ""

    # All four brief queries are independent — one parallel cached wave
    # instead of four serial round trips (/insights clocked 15-17s in
    # production; most of it was this serial fan-out plus the LLM call).
    from datetime import date, timedelta
    from app.routes import _bq_parallel

    since = date.today() - timedelta(days=90)
    exits_cfg = bq.QueryJobConfig(query_parameters=[
        bq.ScalarQueryParameter("since_date", "DATE", since),
    ])
    e_and = _tenant_sql_and(tenant_ids, col="e.tenant_id")
    s_and = _tenant_sql_and(tenant_ids, col="s.tenant_id")
    batch_specs = {
        "coach_signals": COACHING_SIGNALS_QUERY.format(where=where),
        "coach_coverage": EXIT_COVERAGE_QUERY.format(where=coverage_where),
        "coach_exits": (RECENT_EXITS_QUERY.format(tenant_filter=tenant_and), exits_cfg),
        "coach_discovery": _DISCOVERY_SQL.format(
            tenant_clause=e_and if e_and else "",
            sequence_clause=s_and if s_and else "",
            spread_list=_spread_strategy_sql(),
        ),
    }
    if app.config.get("BEHAVIOR_INSIGHTS_ENABLED", True):
        batch_specs["coach_behavior"] = BEHAVIOR_OBSERVATIONS_QUERY.format(
            tenant_filter=tenant_and
        )
    batch = _bq_parallel(client, batch_specs)

    # 1. Coaching signals per strategy
    try:
        signals_df = _filter_df_by_tenant_ids(
            batch.get("coach_signals", pd.DataFrame()), tenant_ids)
        if not signals_df.empty:
            coaching_data["has_data"] = True
            for col in ["avg_giveback_pct", "avg_pnl_given_back", "avg_days_held_past_peak",
                         "optimal_exit_rate", "avg_pct_premium_captured", "total_pnl_given_back",
                         "total_closed", "reliable_contracts", "pct_contracts_reliable",
                         "best_dte_win_rate", "worst_dte_win_rate"]:
                if col in signals_df.columns:
                    signals_df[col] = pd.to_numeric(signals_df[col], errors="coerce").fillna(0)

            coverage_df = batch.get("coach_coverage", pd.DataFrame())
            coverage_df = _filter_df_by_tenant_ids(coverage_df, tenant_ids)
            for col in ["total_closed", "eligible_closed", "reliable_contracts"]:
                if col in coverage_df.columns:
                    coverage_df[col] = pd.to_numeric(
                        coverage_df[col], errors="coerce").fillna(0)
            eligible_by_key = {}
            if not coverage_df.empty and "eligible_closed" in coverage_df.columns:
                for _, c in coverage_df.iterrows():
                    eligible_by_key[(
                        str(c.get("tenant_id") or ""),
                        str(c.get("strategy") or ""),
                    )] = int(c.get("eligible_closed") or 0)

            coverage_src = coverage_df if not coverage_df.empty else signals_df
            reliable_contracts, eligible_closed, pct_reliable = _exit_coverage(
                coverage_src)

            coaching_data["total_closed"] = int(signals_df["total_closed"].sum())
            coaching_data["eligible_closed"] = eligible_closed
            coaching_data["reliable_contracts"] = reliable_contracts
            coaching_data["pct_reliable"] = pct_reliable

            # One card per strategy name. The mart is (account, strategy);
            # the template, Regenerate, and Ask AI all read this list.
            # Small strategies stay in the dollar as Other strategies.
            all_rows = _rollup_exit_signals(signals_df, min_trades=1)
            if eligible_by_key:
                window_by_strategy = {}
                for (_tid, strategy), n in eligible_by_key.items():
                    window_by_strategy[strategy] = (
                        window_by_strategy.get(strategy, 0) + n
                    )
                for s in all_rows:
                    trades = int(s.get("trades") or 0)
                    window = _window_closed(window_by_strategy, s.get("strategy"))
                    if window is None:
                        # A lifetime total beside a window headline
                        # cannot be reconciled. Keep the scored count
                        # until the leftover closed contracts land on Other.
                        s["total_closed"] = trades
                    else:
                        s["total_closed"] = max(int(window), trades)
                    s["pct_reliable"] = (
                        round(trades / s["total_closed"] * 100, 0)
                        if s["total_closed"] else 0
                    )
            named = [
                s for s in all_rows
                if int(s.get("trades") or 0) >= _MIN_RELIABLE_FOR_STRATEGY_ROW
            ]
            small = [
                s for s in all_rows
                if int(s.get("trades") or 0) < _MIN_RELIABLE_FOR_STRATEGY_ROW
            ]
            full_given_back = float(signals_df["total_pnl_given_back"].sum())
            strat_rows, headlines = _assemble_exit_timing(
                named, small, full_given_back, reliable_contracts,
                eligible_closed,
            )
            align_exit_counts(strat_rows, reliable_contracts, eligible_closed)
            coaching_data["signals"] = strat_rows
            coaching_data["exit_timing"] = headlines
            if headlines:
                sections.append(_format_exit_timing_brief(headlines, strat_rows))

            # Days-to-expiration win rates stay off the brief. They come
            # from mart_option_trades_by_kind, which books a $0 close as
            # a loss and counts each leg. Strategies already stopped
            # narrating that grain. Quoting it here would teach Ask AI
            # a rate the cards do not show.

    except Exception as exc:
        app.logger.warning("insights: exit-timing section failed (prompt degrades): %s", exc)

    # 2. Recent exits (last 90 days, for weekly context)
    try:
        exits_df = _filter_df_by_tenant_ids(
            batch.get("coach_exits", pd.DataFrame()), tenant_ids)
        if exits_df is not None and not exits_df.empty:
            # The query already keeps the 20 largest gaps. Slicing to 10
            # dropped closes the total then could not include.
            last_gap = float(exits_df.iloc[-1].get("pnl_given_back") or 0)
            coaching_data["exits_capped"] = (
                len(exits_df) >= 20 and last_gap > 10
            )
            for _, r in exits_df.iterrows():
                coaching_data["recent_exits"].append({
                    "symbol": r.get("underlying_symbol", ""),
                    "strategy": r.get("strategy", ""),
                    "actual_pnl": float(r.get("actual_pnl", 0) or 0),
                    "peak_pnl": float(r.get("peak_unrealized_pnl", 0) or 0),
                    "given_back": float(r.get("pnl_given_back", 0) or 0),
                    "days_past_peak": int(r.get("days_held_past_peak", 0) or 0),
                    "close_date": str(r.get("close_date", ""))[:10],
                    "pct_premium_captured": float(r.get("pct_of_premium_captured") or 0),
                })
            coaching_data["exit_totals"] = stamp_recent_exits(
                coaching_data["recent_exits"])
            recent_lines = []
            for row in coaching_data["recent_exits"]:
                if float(row.get("given_back") or 0) <= 10:
                    continue
                recent_lines.append(_format_recent_exit_line(
                    row["symbol"], row["strategy"],
                    row.get("display_peak", row["peak_pnl"]),
                    row.get("display_actual", row["actual_pnl"]),
                    row.get("display_given_back", row["given_back"]),
                    row["days_past_peak"],
                    close_label=row.get("close_label"),
                ))
            if recent_lines:
                sections.append("RECENT EXIT EXAMPLES (last 90 days)\n" + "\n".join(recent_lines))
    except Exception as exc:
        app.logger.warning("insights: recent-exits section failed (prompt degrades): %s", exc)

    try:
        dq = batch.get("coach_discovery", pd.DataFrame())
        if not dq.empty:
            disco_cards, disco_txt = _discovery_cards_from_series(dq.iloc[0])
            headline_dollars = (coaching_data.get("exit_timing") or {}).get(
                "display_total")
            align_giveback_concentration(disco_cards, headline_dollars)
            if disco_cards:
                n_rel = int(_safe_float(
                    dq.iloc[0].get("reliable_contracts"), 0) or 0)
                blob = [
                    "DISCOVERY LAB (deterministic contrasts; not advice):",
                    f"- Snapshot-quality contracts summarized: ~{n_rel} reliable closes (backed by daily prices).",
                ]
                for card in disco_cards[:5]:
                    blob.append(
                        f"- [{card['tag']}] {card['title']}: "
                        f"{_strip_md_for_brief(card['body'])}"
                    )
                disco_txt = "\n".join(blob)
            coaching_data["discoveries"] = disco_cards
            if disco_cards:
                coaching_data["has_data"] = True
                coaching_data["discovery_headline"] = disco_cards[0].get("title")
            if disco_txt:
                sections.append(disco_txt)
    except Exception:
        coaching_data["discoveries"] = coaching_data.get("discoveries") or []

    # 3. Behavior observations (BQML-ranked, neutral evidence).
    #    Reads ml_models.account_trade_insights which already filters by
    #    observation_text IS NOT NULL.  The text is pre-rendered in dbt
    #    so Flask does no phrasing — we just quote it verbatim.
    if app.config.get("BEHAVIOR_INSIGHTS_ENABLED", True):
        try:
            obs_df = batch.get("coach_behavior", pd.DataFrame())
            # Belt-and-suspenders tenant scoping: also filter client-side.
            obs_df = _filter_df_by_tenant_ids(obs_df, tenant_ids)
            if not obs_df.empty:
                obs_lines = []
                for _, r in obs_df.iterrows():
                    text = str(r.get("observation_text") or "").strip()
                    if not text:
                        continue
                    date_str = str(r.get("open_date", ""))[:10]
                    sym = str(r.get("underlying_symbol", "") or "")
                    line = f"  - ({date_str}) {sym}: {text}"
                    obs_lines.append(line)
                    coaching_data["behavior_observations"].append({
                        "symbol": sym,
                        "strategy": str(r.get("strategy", "") or ""),
                        "open_date": date_str,
                        "size_vs_30d_baseline": float(r.get("size_vs_30d_baseline") or 0),
                        "strategy_win_rate_180d": float(r.get("strategy_win_rate_180d") or 0),
                        "strategy_prior_trades_180d": int(r.get("strategy_prior_trades_180d") or 0),
                        "anomaly_score": float(r.get("anomaly_score") or 0),
                        "observation_text": text,
                    })
                if obs_lines:
                    sections.append("BEHAVIOR OBSERVATIONS (last 30 days)\n" + "\n".join(obs_lines))
        except Exception:
            # Missing ml_models dataset or untrained model should not break
            # the coach — the deterministic signals above still render.
            pass

    brief_text = "\n\n".join(sections) if sections else None
    return brief_text, coaching_data


def summarize_weekly_closes(frame):
    """Closed results for the latest week the query returned.

    A same-day spread is one result. Best and worst are the true max
    and min across every account in the frame, not one arbitrary row.
    Opens are already excluded by the query. Rounded $0 is neither.
    """
    if frame is None or getattr(frame, "empty", True):
        return None
    records = frame.to_dict("records")
    units = closed_outcome_units(records)
    if not units:
        return None
    winners = sum(1 for unit in units if unit["pnl"] > 0)
    losers = sum(1 for unit in units if unit["pnl"] < 0)
    zeros = sum(1 for unit in units if unit["pnl"] == 0)
    # $0 is neither a win nor a loss, so it is not the best or worst result.
    decided = [unit for unit in units if unit["pnl"] != 0]
    if decided:
        best = max(decided, key=lambda unit: (unit["pnl"], unit["symbol"]))
        worst = min(decided, key=lambda unit: (unit["pnl"], unit["symbol"]))
    else:
        best = worst = None
    first = records[0]
    week = first.get("week_start")
    return {
        "week_start": str(week or "")[:10],
        "winners": winners,
        "losers": losers,
        "zeros": zeros,
        "pnl": float(sum(unit["pnl"] for unit in units)),
        "opened": int(_safe_float(first.get("trades_opened"), 0) or 0),
        "dividends": float(_safe_float(first.get("dividends_amount"), 0) or 0),
        "best": best,
        "worst": None if worst is best else worst,
    }


def _signed_dollars(value, decimals=2) -> str:
    """-$1,234.56. The sign sits in front of the dollar sign."""
    amount = float(value or 0)
    sign = "-" if amount < 0 else ""
    return f"{sign}${abs(amount):,.{decimals}f}"


def format_weekly_context(summary) -> str:
    """Ask AI sentence for one week. Dates and units are named."""
    if not summary:
        return ""
    winners = int(summary["winners"])
    losers = int(summary["losers"])
    decided = winners + losers
    rate = winners / decided if decided else 0
    text = (
        f"WEEK STARTING {summary['week_start']} "
        "(closed grouped results; a spread counts as one; "
        "positions still open are not included; dollars are net of broker fees): "
        f"{decided} closed ({winners}W/{losers}L, {rate:.0%})"
    )
    zeros = int(summary.get("zeros") or 0)
    if zeros:
        text += f", {zeros} closed at $0 (neither a win nor a loss)"
    text += (
        f", {int(summary.get('opened') or 0)} opened, "
        f"closed result {_signed_dollars(summary.get('pnl'))}"
    )
    dividends = float(summary.get("dividends") or 0)
    if dividends:
        text += (
            f". Dividends {_signed_dollars(dividends)} are separate from the closed result"
        )
    best = summary.get("best") or {}
    if best:
        text += (
            f". Best closed result: {best.get('symbol') or ''} "
            f"{best.get('strategy') or ''} {_signed_dollars(best.get('pnl'))}"
        )
    worst = summary.get("worst")
    if worst:
        text += (
            f". Worst closed result: {worst.get('symbol') or ''} "
            f"{worst.get('strategy') or ''} {_signed_dollars(worst.get('pnl'))}"
        )
    return text


def _build_prompt_data(df):
    """Fallback: flat portfolio summary when coaching signals aren't available.

    Win rate uses closed grouped results (``num_winners`` / ``num_losers``
    on ``positions_summary``, where a same-day spread is already one).
    Fills stay a separate count. Spread premium is the net credit.
    """
    if df is None or df.empty:
        return None

    df = apply_spread_collected(df)
    num_cols = [
        "total_pnl", "realized_pnl", "unrealized_pnl",
        "total_premium_received", "total_premium_paid",
        "num_trade_groups", "num_individual_trades",
        "num_winners", "num_losers", "win_rate",
        "avg_pnl_per_trade", "avg_days_in_trade",
        "total_dividend_income", "total_return",
    ]
    for col in num_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)

    total_return = float(df["total_return"].sum())
    realized = float(df["realized_pnl"].sum())
    unrealized = float(df["unrealized_pnl"].sum())
    dividend_income = (
        float(df["total_dividend_income"].sum())
        if "total_dividend_income" in df.columns else 0.0
    )
    if "strategy" in df.columns:
        spread_mask = df["strategy"].isin(SPREAD_STRATEGIES)
    else:
        spread_mask = pd.Series(False, index=df.index)
    # apply_spread_collected already stored the spread net credit in
    # total_premium_received. Subtracting paid again would charge the
    # long twice. Non-spread rows still net received minus paid.
    net_credit = (
        float(df.loc[spread_mask, "total_premium_received"].sum())
        + float(df.loc[~spread_mask, "total_premium_received"].sum())
        - float(df.loc[~spread_mask, "total_premium_paid"].sum())
    )
    fills = int(df["num_individual_trades"].sum())
    total_winners = int(df["num_winners"].sum())
    total_losers = int(df["num_losers"].sum())
    total_closed = total_winners + total_losers
    overall_win_rate = total_winners / total_closed if total_closed else 0
    num_symbols = df["symbol"].nunique()

    first_date = str(df["first_trade_date"].min())
    last_date = str(df["last_trade_date"].max())

    strat_agg = df.groupby("strategy").agg(
        total_return=("total_return", "sum"),
        dividend_income=("total_dividend_income", "sum"),
        num_fills=("num_individual_trades", "sum"),
        num_winners=("num_winners", "sum"),
        num_losers=("num_losers", "sum"),
        avg_days=("avg_days_in_trade", "mean"),
        premium_received=("total_premium_received", "sum"),
    ).reset_index()

    strategy_lines = []
    for _, r in strat_agg.iterrows():
        closed = int(r["num_winners"] + r["num_losers"])
        wr = r["num_winners"] / closed if closed else 0
        div_part = (
            f", dividends ${r['dividend_income']:,.2f}"
            if r.get("dividend_income", 0) and float(r["dividend_income"]) != 0
            else ""
        )
        strategy_lines.append(
            f"  - {r['strategy']}: total return ${r['total_return']:,.2f} "
            f"(includes positions still open){div_part}, "
            f"closed win rate {wr:.1%} ({int(r['num_winners'])}W/{int(r['num_losers'])}L "
            f"of {closed} closed results), fills={int(r['num_fills'])}, "
            f"average days held={r['avg_days']:.1f}"
        )

    div_line = (
        f", dividends ${dividend_income:,.2f} (separate from the closed result)"
        if dividend_income else ""
    )

    return f"""PORTFOLIO OVERVIEW (lifetime P&L by strategy — a different ranking from CANONICAL EXIT TIMING; do not use these dollars or this order when answering about giveback, coverage, or dollars given back)
- Symbols: {num_symbols}. Closed results: {total_closed} ({total_winners}W / {total_losers}L). A spread counts as one. Opens are not included. Fills: {fills}. First fill {first_date}, last fill {last_date}.
- Total return: ${total_return:,.2f} (realized ${realized:,.2f}, still open ${unrealized:,.2f}{div_line}). Dollars are net of broker fees.
- Win rate of closed results: {overall_win_rate:.1%} ({total_winners}W / {total_losers}L)
- Net credit: ${net_credit:,.2f} (a spread is credit received minus what the long cost)

STRATEGY BREAKDOWN
{chr(10).join(strategy_lines)}"""


# ------------------------------------------------------------------
# AI prompts — the AI narrates pre-computed signals
# ------------------------------------------------------------------

SYSTEM_PROMPT = """You are narrating a trader's behavioral insights report. The data below
contains PRE-COMPUTED signals about their option trading behavior — exit timing.
These signals come from daily prices on the trader's own closes.

You surface OBSERVATIONS, not financial advice. Never recommend trades,
strikes, expirations, position sizes, or strategies; describe the patterns
the data shows.

IMPORTANT — DATA COVERAGE: The signals are computed only from contracts with
sufficient daily snapshot data (at least 40% of hold days covered, minimum 2
snapshots) that closed since daily prices began (August 2026). The
denominator is that window, not lifetime closed — a trader with years
of history will have many contracts that can never be scored. The data will
tell you how many contracts qualified. If coverage is low (e.g., "15 of 40
contracts since daily prices began"), acknowledge that the patterns are based on a
subset and may become clearer as more daily data accumulates. Do NOT present
partial-coverage findings as definitive. Do NOT treat a small numerator over
a large lifetime closed count as a data-quality failure.

DISCOVERY LAB (when present): These are deterministic contrasts surfaced only
because we reconstruct daily unrealized curves — e.g., weekday clustering of
peak givebacks, ticker concentration vs total dollars surrendered to the peak,
how soon the options they sold expired, sequencing after prior losses versus
overall win frequency. Quote at least ONE discovery fact by number as a headline
finding if DISCOVERY LAB appears below. Do not inflate or invent discoveries that
were not listed.

Your job:
1. Lead with the MOST ACTIONABLE finding — the behavior change that would
   save the most money if corrected.
2. Use specific numbers from the signals. Never generalize when you have data.
3. Frame everything as process, not outcome. Say "You closed 8 days after the high"
   not "you lost money." Do not cite a win rate by days to expiration —
   that breakdown is not in this brief.
4. Write 3-4 concise paragraphs. No section headings. No bullet lists.
   Write like an analyst summarizing a game film — direct, specific,
   observational, never prescriptive.
5. End with ONE concrete thing to watch next week.

Rules:
- Do NOT give financial advice or recommend specific trades.
- Do NOT recommend securities, strikes, expirations, or position sizes.
- Do NOT make price predictions.
- Focus only on behavioral patterns visible in the data.
- Write in second person ("You...").

If a BEHAVIOR OBSERVATIONS section is present in the data:
- You may quote one observation_text verbatim when it's the most
  informative signal this week.
- Do NOT add severity labels ("HIGH", "MEDIUM", "ALERT", "WARNING").
- Do NOT dramatize. Present the observation as evidence, not accusation.
- Do NOT speculate about the trader's emotional state or motives
  (no "revenge trading", "tilt", "FOMO", etc.).
- Do NOT recommend changing position sizes or strategies.

CANONICAL EXIT TIMING (when present) is the live Insights cards. Those
dollars, percents, coverage counts, and strategy names are the only
exit-timing figures you may cite. Do not average the rows into a new
percent, do not add a second "given back" total, and do not rename
a strategy (a row labeled Covered Call stays Covered Call). BY STRATEGY
ranks dollars given back. The Strategies page ranks lifetime P&L.
Do not mix those rankings. Do not cite a win rate by days to expiration.

IMPORTANT: Start with a 2-sentence summary under "## Summary" that captures
the single most important behavioral insight. Then write the full analysis."""


QA_SYSTEM_PROMPT = """You are a trading-data analyst with access to detailed behavioral
data about this trader's option trading — including daily price curves and
exit timing analysis. You answer
questions with OBSERVATIONS grounded in the data; you do NOT give financial
advice or recommend trades.

You will receive:
- BEHAVIORAL SIGNALS: Pre-computed metrics (exit timing, giveback patterns)
- DISCOVERY LAB (optional): Deterministic calendar / concentration / tenor / sequencing contrasts
- PORTFOLIO OVERVIEW: Lifetime strategy performance
- Optionally: RECENT EXITS showing contracts and the gap from the best value while open to the close
- Optionally: LAST WEEK performance summary
- Optionally: PRIOR ANALYSIS — the cached insights report already generated for this trader
- Optionally: EXECUTION REVIEW — early-exit grades vs holding to expiry
- Prior turns of this conversation, when present. Follow up in context.

The behavioral signals only include contracts with reliable daily data (40%+
snapshot density). If the data mentions "X of Y contracts," the remaining
contracts lacked sufficient daily data. Do not extrapolate beyond what the
data covers.

Answer the user's question in 3-6 short paragraphs. Be specific — use exact
numbers, trade symbols, and dates from the data. If the question asks about
exit timing or holding behavior, lean heavily on the behavioral signals.

Rules:
- Do NOT give financial advice or trade recommendations.
- If data isn't available to answer, say so honestly.
- Focus on behavioral patterns, not market predictions.
- Write in second person ("You...").

If a BEHAVIOR OBSERVATIONS section is present in the data:
- Quote observation_text verbatim when relevant to the question.
- Do NOT add severity labels ("HIGH", "MEDIUM", "ALERT").
- Do NOT speculate about psychological state or motive.
- Do NOT recommend changing size or strategy.

CANONICAL EXIT TIMING (when present) is the live Insights cards. Quote
those dollars, percents, coverage counts, and strategy names exactly.
Do not recompute a different total, giveback percent, or coverage.
Do not rename a strategy row. BY STRATEGY ranks dollars given back;
PORTFOLIO OVERVIEW ranks lifetime P&L. Do not answer an exit-timing
question with the portfolio ranking, and do not answer a P&L question
with the giveback ranking, without saying which one you are using.
Do not cite a win rate by days to expiration.

PRIOR ANALYSIS is an older narration. If any figure in it disagrees with
CANONICAL EXIT TIMING, ignore the prior figure."""


def _call_coach(data_text, model_key=None, allow_paid=False):
    """Narrate the coaching brief and return ((summary, full_analysis), None).

    Vendor-agnostic: app.llm.call_llm dispatches to the chosen model
    (model_key) or the default. The summary section is parsed out of the
    markdown the model returns.
    """
    full_text, error = call_llm(
        SYSTEM_PROMPT,
        "Here is the trader's behavioral data:\n\n" + data_text,
        kind="coach.generate",
        max_tokens=2000,
        temperature=0.7,
        model_key=model_key,
        allow_paid=allow_paid,
    )
    if error:
        return None, error

    summary = ""
    if "## Summary" in full_text:
        after_summary = full_text.split("## Summary", 1)[1]
        next_heading = after_summary.find("\n## ")
        if next_heading != -1:
            summary = after_summary[:next_heading].strip()
        else:
            summary = after_summary.strip()
    else:
        summary = full_text[:200].strip()

    return (summary, full_text), None


def _call_coach_question(brief_text, question, model_key=None,
                         allow_paid=False, history=None):
    """Narrate a Q&A answer. Brief stays in the system block so follow-ups
    do not re-paste it as a fake user turn."""
    system = QA_SYSTEM_PROMPT
    if brief_text:
        system = (
            QA_SYSTEM_PROMPT
            + "\n\nGround every answer in this trader's data:\n\n"
            + brief_text
        )
    return call_llm(
        system,
        question,
        kind="coach.ask",
        max_tokens=1500,
        temperature=0.6,
        model_key=model_key,
        allow_paid=allow_paid,
        history=history,
    )


def format_execution_brief(summary):
    """Ask AI copy of the Trader Profile execution card.

    Rolls print a count and a net. The net is the dollar that adds into
    the headline. Leaving it off the brief makes the rows miss the headline.
    """
    if not summary:
        return None
    lines = ["EXECUTION REVIEW"]
    headline = summary.get("headline") or {}
    if headline.get("value"):
        lines.append(
            f"- {headline.get('value')} {headline.get('text') or ''}. "
            f"{headline.get('sub') or ''}".strip()
        )
    for row in summary.get("findings") or []:
        value = row.get("value")
        net = row.get("net_text")
        if net:
            value = f"{value}, net {net}"
        lines.append(
            f"- {row.get('label')}: {value} — {row.get('detail')}"
        )
    if summary.get("adds_up"):
        lines.append(f"- {summary['adds_up']}")
    return "\n".join(lines) if len(lines) > 1 else None


def _execution_brief_text(client, tenant_ids):
    """Plain-text rollup of the execution-review card, or None."""
    from app.execution_quality import EXECUTION_REVIEW_QUERY, summarize_execution

    try:
        sql = EXECUTION_REVIEW_QUERY.format(
            tenant_filter=_tenant_sql_and(tenant_ids),
        )
        df = cached_query_df(client, sql, label="insights_execution")
        df = _filter_df_by_tenant_ids(df, tenant_ids)
        summary = summarize_execution(df)
    except Exception as exc:
        app.logger.warning("insights: execution brief failed: %s", exc)
        return None
    return format_execution_brief(summary)


def _prior_analysis_brief(user_id):
    cached = get_insight_for_user(user_id)
    if not cached:
        return None
    text = (cached.get("full_analysis") or cached.get("summary") or "").strip()
    if not text:
        return None
    if len(text) > 3000:
        text = text[:3000].rstrip() + "\n[truncated]"
    return (
        "PRIOR ANALYSIS (older narration — coverage and dollars here can "
        "disagree with the live cards. If any figure disagrees with "
        "CANONICAL EXIT TIMING, ignore the prior figure):\n" + text
    )


def _ask_brief(coaching_text, portfolio_text, weekly_text,
               execution_text=None, prior_text=None):
    parts = []
    if coaching_text:
        parts.append("BEHAVIORAL SIGNALS:\n" + coaching_text)
    if weekly_text:
        parts.append("LAST WEEK DATA:\n" + weekly_text)
    if portfolio_text:
        parts.append("PORTFOLIO OVERVIEW:\n" + portfolio_text)
    if execution_text:
        parts.append(execution_text)
    if prior_text:
        parts.append(prior_text)
    return "\n\n".join(parts) if parts else None


_MD_HEADING_RE = re.compile(r"^(#{1,3})\s+(.*?)\s*$")


def _md_inline(text):
    """Escape, then restore **bold**. Asterisks are not HTML-special."""
    escaped = str(markupsafe.escape(text))
    return re.sub(r"\*\*(.+?)\*\*", r"<strong>\1</strong>", escaped)


def _md_to_html(md_text, compact_headings=False):
    """Simple markdown-to-HTML for model output.

    ``compact_headings`` is the Ask AI thread: ``#`` / ``##`` become a
    small label, not a page-sized ``h2``. The saved analysis keeps ``h2``
    so "## Summary" still reads as a section.
    """
    lines = (md_text or "").split("\n")
    html_lines = []
    in_list = False

    def _close_list():
        nonlocal in_list
        if in_list:
            html_lines.append("</ul>")
            in_list = False

    for line in lines:
        stripped = line.strip()
        heading = _MD_HEADING_RE.match(stripped)
        if heading:
            _close_list()
            title = _md_inline(heading.group(2))
            if compact_headings:
                html_lines.append(f'<div class="ask-md-heading">{title}</div>')
            else:
                level = len(heading.group(1))
                tag = "h2" if level <= 2 else "h3"
                html_lines.append(f"<{tag}>{title}</{tag}>")
            continue
        if stripped.startswith("- ") or stripped.startswith("* "):
            if not in_list:
                html_lines.append("<ul>")
                in_list = True
            html_lines.append(f"<li>{_md_inline(stripped[2:])}</li>")
            continue
        _close_list()
        if not stripped:
            continue
        html_lines.append(f"<p>{_md_inline(stripped)}</p>")

    _close_list()
    return markupsafe.Markup("\n".join(html_lines))


def _get_user_accounts(selected_account=""):
    """Display account names for the account picker."""
    return _user_account_list()


def _get_tenant_scope(selected_account=""):
    return _tenants_for_scope(selected_account)


# ------------------------------------------------------------------
# Routes
# ------------------------------------------------------------------

_INSIGHTS_ENDPOINTS = frozenset({
    "insights", "generate_insights", "insights_ask",
    "insights_ask_clear", "set_insights_model",
})

_ASK_THREAD_LIMIT = 12


def _ask_not_using_paid():
    """Skip the tighter paid-model rate limit when this ask will use Haiku/Flash."""
    try:
        if not current_user.is_authenticated:
            return True
        key = resolved_user_model_key(
            current_user.id, get_user_llm_model(current_user.id),
        )
        return not model_is_paid(key)
    except Exception:
        return True


@app.before_request
def _require_insights_feature():
    if app.config.get("INSIGHTS_ENABLED", True):
        return None
    if request.endpoint in _INSIGHTS_ENDPOINTS:
        abort(404)
    return None


def _live_demo_insight(client, tenant_ids, coaching_data):
    """Analysis for the public demo, rebuilt from the current book.

    The stored ``insights`` row is ignored. Demo writes are blocked, so a
    cached generation can never stay current, and the old seed described
    a different account.
    """
    portfolio = pd.DataFrame()
    if client is not None:
        try:
            where = _tenant_sql_filter(tenant_ids)
            portfolio = cached_query_df(
                client,
                INSIGHTS_DATA_QUERY.format(where=where),
                label="insights_demo_book",
            )
            portfolio = _filter_df_by_tenant_ids(portfolio, tenant_ids)
        except Exception as exc:
            app.logger.warning("demo insights: portfolio read failed: %s", exc)
            portfolio = pd.DataFrame()
    summary, full_analysis, generated_at = compose_demo_analysis(
        portfolio, coaching_data,
    )
    return {
        "summary": summary,
        "full_analysis": full_analysis,
        "generated_at": generated_at,
    }


@app.route("/insights")
@login_required
@limiter.limit("120 per minute; 2000 per hour")
def insights():
    """Show coaching data + cached AI analysis."""
    from app.paper_accounts import simple_view_hold
    held = simple_view_hold()
    if held:
        return held
    from app.routes import _redirect_if_no_accounts
    bounce = _redirect_if_no_accounts()
    if bounce:
        return bounce
    selected_account = request.args.get("account", "")
    user_accounts = _get_user_accounts(selected_account)
    tenant_ids = _get_tenant_scope(selected_account)

    if is_admin(current_user.username):
        accounts = []
    else:
        accounts = user_accounts or []

    cached = get_insight_for_user(current_user.id)
    gemini_available = llm_available()
    can_use_paid = user_can_use_paid_llm(current_user.id)
    llm_models = selectable_models()
    selected_model = resolved_user_model_key(
        current_user.id, get_user_llm_model(current_user.id),
    )
    scope_narrowed = _insights_scope_narrowed()
    ask_thread = _ask_thread_for_page(
        current_user.id, scope_narrowed=scope_narrowed,
    )
    paper_only = False
    try:
        from app.paper_accounts import paper_scope_note
        paper_only = bool(paper_scope_note(
            getattr(current_user, "id", None), tenant_ids,
        ).get("paper_only"))
    except Exception:
        paper_only = False

    # Load deterministic coaching data for the template
    coaching_data = {
        "has_data": False,
        "signals": [],
        "recent_exits": [],
        "behavior_observations": [],
        "discoveries": [],
        "discovery_headline": None,
        "total_closed": 0,
        "eligible_closed": 0,
        "reliable_contracts": 0,
        "pct_reliable": 0,
        "exit_timing": None,
        "exits_capped": False,
    }
    client = None
    try:
        client = get_bigquery_client()
        _, coaching_data = _build_coaching_brief(client, tenant_ids)
    except Exception as exc:
        app.logger.warning("insights: coaching brief failed (page renders without coach data): %s", exc)

    # The demo's stored insight is a one-shot seed. Compose from the
    # warehouse book instead of rendering that row.
    if is_demo_user():
        cached = _live_demo_insight(client, tenant_ids, coaching_data)

    insight_conflict = None
    if cached and not scope_narrowed:
        cached["full_analysis_html"] = _md_to_html(cached.get("full_analysis") or "")
        insight_conflict = analysis_coverage_conflict(
            cached.get("full_analysis") or cached.get("summary") or "",
            coaching_data.get("reliable_contracts"),
            coaching_data.get("eligible_closed") or coaching_data.get("total_closed"),
        )

    return render_template(
        "insights.html",
        title="AI Insights",
        insight=cached,
        gemini_available=gemini_available,
        llm_models=llm_models,
        selected_model=selected_model,
        can_use_paid_llm=can_use_paid,
        ai_addon_enabled=_ai_addon_enabled(),
        ai_price_display=_ai_price_display(),
        ask_thread=ask_thread,
        accounts=accounts,
        selected_account=selected_account,
        coaching=coaching_data,
        scope_narrowed=scope_narrowed,
        insight_conflict=insight_conflict,
        paper_only=paper_only,
    )


@app.route("/insights/generate", methods=["POST"])
@login_required
@limiter.limit("3 per minute; 10 per hour; 30 per day")
def generate_insights():
    """Build coaching brief, call Gemini, cache the result.

    Rate-limited per signed-in user (extensions._rate_limit_key returns
    user:<id>): 3/min/10/hour/30/day. The cached insight rarely needs
    refresh, so even an over-eager tester hits a generous ceiling without
    burning Gemini quota for the rest of the beta.
    """
    blocked = demo_block_writes("regenerating AI Insights")
    if blocked:
        return blocked
    selected_account = request.args.get("account", "")
    user_accounts = _get_user_accounts(selected_account)
    tenant_ids = _get_tenant_scope(selected_account)
    redir = url_for("insights", **_scope_keep_kwargs())
    # The saved analysis is one whole-book row. Regenerating under a group
    # or account filter would replace it with a slice. The filtered page
    # hides that write-up instead.
    if _insights_scope_narrowed():
        flash(
            "AI Analysis is saved for your whole book. Clear the filter to regenerate it.",
            "info",
        )
        return redirect(redir)

    # If the generate form carried a model choice, persist it (validated)
    # so this and future generations / Q&A use it.
    posted_model = (request.form.get("model") or "").strip()
    if posted_model and posted_model in selectable_model_keys():
        if not model_is_paid(posted_model) or user_can_use_paid_llm(current_user.id):
            set_user_llm_model(current_user.id, posted_model)
    allow_paid = user_can_use_paid_llm(current_user.id)
    model_key = resolved_user_model_key(
        current_user.id, get_user_llm_model(current_user.id),
    )

    try:
        client = get_bigquery_client()

        # Try coaching brief first (the unique data)
        coaching_text, _ = _build_coaching_brief(client, tenant_ids)

        # Fallback to portfolio summary if no coaching data
        if not coaching_text:
            where = _tenant_sql_filter(tenant_ids)
            df = _filter_df_by_tenant_ids(
                cached_query_df(
                    client, INSIGHTS_DATA_QUERY.format(where=where),
                    label="insights_data",
                ),
                tenant_ids,
            )
            if df is None or df.empty:
                flash("No portfolio data found. Upload your trading data first.", "warning")
                return redirect(redir)
            coaching_text = _build_prompt_data(df)

        if not coaching_text:
            flash("Not enough data to generate insights.", "warning")
            return redirect(redir)

        result, error = _call_coach(
            coaching_text, model_key=model_key, allow_paid=allow_paid,
        )
        if error:
            flash(error, "danger")
            return redirect(redir)

        summary, full_analysis = result
        save_insight(current_user.id, summary, full_analysis)
        flash("AI Insights analysis generated.", "success")

    except Exception as exc:
        app.logger.exception("AI Insights generation failed: %s", exc)
        flash("Couldn't generate insights right now. Try again in a moment.", "danger")

    return redirect(redir)


@app.route("/insights/model", methods=["POST"])
@login_required
@limiter.limit("30 per minute; 200 per hour")
def set_insights_model():
    """Persist the user's chosen AI model (dropdown auto-save).

    Validates against the live allowlist so a disabled/paid model can't be
    forced in by a hand-crafted POST. Returns JSON for the inline picker."""
    blocked = demo_block_writes("changing the AI model")
    if blocked:
        return blocked
    model_key = (request.form.get("model") or "").strip()
    if model_key not in selectable_model_keys():
        return jsonify({"ok": False, "error": "That model isn't available."}), 400
    if model_is_paid(model_key) and not user_can_use_paid_llm(current_user.id):
        return jsonify({
            "ok": False,
            "error": "That model is part of the AI add-on.",
            "upgrade": True,
        }), 403
    set_user_llm_model(current_user.id, model_key)
    return jsonify({"ok": True, "model": model_key})


@app.route("/insights/ask", methods=["POST"])
@login_required
@limiter.limit("10 per minute; 60 per hour; 200 per day")
@limiter.limit("20 per hour", exempt_when=_ask_not_using_paid)
def insights_ask():
    """Q&A endpoint grounded in coaching signals + portfolio data.

    Each call invokes Gemini with several thousand tokens of context, so
    we cap conversational rate. The 200/day ceiling is roughly a
    multi-hour deep-dive; anything past that is plausibly automated.
    """
    # The demo's pre-seeded insight is its showcase; live Q&A would burn
    # Gemini quota for every stranger that pokes at the chat box. Block
    # at the JSON layer with a 403 so the chat UI can render a banner.
    blocked = demo_block_writes("asking AI Insights questions")
    if blocked:
        return blocked
    payload = request.get_json(silent=True) or {}
    question = str(payload.get("question", "")).strip()
    if not question:
        return jsonify({"error": "Question is required."}), 400
    if len(question) > 800:
        question = question[:800]

    selected_account = request.args.get("account", "")
    user_accounts = _get_user_accounts(selected_account)
    tenant_ids = _get_tenant_scope(selected_account)

    try:
        client = get_bigquery_client()

        # Coaching signals (the unique data)
        coaching_text, _ = _build_coaching_brief(client, tenant_ids)

        # Portfolio fallback
        where = _tenant_sql_filter(tenant_ids)
        df = _filter_df_by_tenant_ids(
            cached_query_df(
                client, INSIGHTS_DATA_QUERY.format(where=where),
                label="insights_data",
            ),
            tenant_ids,
        )
        portfolio_text = (
            _build_prompt_data(df) if df is not None and not df.empty else None
        )

        # Weekly context: one row per closed contract, grouped in Python.
        weekly_text = None
        try:
            tenant_and = _tenant_sql_and(tenant_ids)
            wdf = _filter_df_by_tenant_ids(
                cached_query_df(
                    client,
                    WEEKLY_QA_QUERY.format(tenant_and=tenant_and),
                    label="insights_weekly_qa",
                ),
                tenant_ids,
            )
            weekly_text = format_weekly_context(summarize_weekly_closes(wdf)) or None
        except Exception as exc:
            app.logger.warning("insights: weekly-context section failed (coach answers without it): %s", exc)

        execution_text = _execution_brief_text(client, tenant_ids)
        # A narrowed filter must not answer from the whole-book narration.
        prior_text = None if _insights_scope_narrowed() else _prior_analysis_brief(current_user.id)
        brief_text = _ask_brief(
            coaching_text, portfolio_text, weekly_text,
            execution_text=execution_text, prior_text=prior_text,
        )
        if not brief_text:
            if _insights_scope_narrowed():
                return jsonify({
                    "error": "Nothing in this filter to answer from.",
                }), 400
            return jsonify({"error": "No data available to answer questions."}), 400

        allow_paid = user_can_use_paid_llm(current_user.id)
        model_key = resolved_user_model_key(
            current_user.id, get_user_llm_model(current_user.id),
        )
        # A filtered page answers from the scoped brief only. The saved
        # thread is whole-book and would reintroduce the numbers the
        # filter just hid.
        history = []
        if not _insights_scope_narrowed():
            history = [
                {"role": m.get("role"), "content": m.get("content")}
                for m in get_insight_messages(
                    current_user.id, limit=_ASK_THREAD_LIMIT)
            ]
        answer_md, error = _call_coach_question(
            brief_text, question,
            model_key=model_key,
            allow_paid=allow_paid,
            history=history,
        )
        if error:
            return jsonify({"error": error}), 500

        _persist_ask_turn(
            current_user.id, question, answer_md, model_key,
            scope_narrowed=_insights_scope_narrowed(),
        )
        return jsonify({
            "answer_html": str(_md_to_html(answer_md, compact_headings=True)),
            "error": None,
        })

    except Exception as exc:
        return jsonify({"error": f"Could not process question: {exc}"}), 500


@app.route("/insights/ask/clear", methods=["POST"])
@login_required
@limiter.limit("10 per hour")
def insights_ask_clear():
    """Wipe this user's Ask AI thread. Demo stays write-blocked."""
    blocked = demo_block_writes("clearing the Ask AI thread")
    if blocked:
        return blocked
    clear_insight_messages(current_user.id)
    if request.accept_mimetypes.best == "application/json" or (
        request.headers.get("X-Requested-With", "") == "XMLHttpRequest"
    ):
        return jsonify({"ok": True})
    return redirect(url_for("insights", **_scope_keep_kwargs()))


def _ai_addon_enabled():
    try:
        from app.billing import ai_addon_enabled
        return ai_addon_enabled()
    except Exception:
        return False


def _ai_price_display():
    try:
        from app.billing import PRICE_AI_MONTHLY_DISPLAY
        return PRICE_AI_MONTHLY_DISPLAY
    except Exception:
        return "9.99"
