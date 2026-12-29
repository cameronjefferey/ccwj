"""
Wealth — daily account value over time, broken into cash / equity / options.

Process-first framing: the page exists so a trader can see how their
balance has moved, not as a "how rich am I" P&L hero. The hero shows
allocation today, the chart shows the time series of components, and a
breakdown panel surfaces dividends, interest, and fees so the user can
see how much of the change was income vs. mark-to-market.

All BigQuery reads go through ``_tenant_sql_and`` (SQL-level tenant_id
scoping) and every DataFrame is then passed through
``_filter_df_by_tenant_ids`` for defense-in-depth — see
``.cursor/rules/bigquery-tenant-isolation.mdc`` and
``docs/V2_TENANT_KEY_DESIGN.md``.
"""
import json
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import pandas as pd
from flask import redirect, render_template, request, url_for
from flask_login import current_user, login_required

from app import app
from app.bigquery_client import get_bigquery_client
from app.models import is_admin
from app.routes import (
    _blank_query_text,
    _filter_df_by_tenant_ids,
    _norm_account_label,
    _redirect_if_no_accounts,
    _requested_account,
    _requested_csv_values,
    _tenants_for_scope,
    _tenant_sql_and,
    _user_account_list,
)


# ---------------------------------------------------------------------------
# Queries
# ---------------------------------------------------------------------------

WEALTH_DAILY_QUERY = """
SELECT
    tenant_id,
    account,
    user_id,
    date,
    account_value,
    cash_value,
    equity_value,
    option_value,
    account_value_delta,
    dividend_today,
    interest_net_today,
    fees_today,
    cumulative_dividends,
    cumulative_interest_net,
    cumulative_fees,
    net_deposit_today,
    cumulative_net_deposits
FROM `ccwj-dbt.analytics.mart_wealth_daily`
WHERE 1=1 {tenant_filter}
ORDER BY date, account
"""

# Deploy-order fallback: the /wealth code and the mart_wealth_daily rebuild
# don't necessarily land together (the app can redeploy before the BigQuery
# CI rebuilds the mart). Selecting a not-yet-materialized column 400s the
# whole page, so if the transfer columns are missing we retry without them
# and treat net deposits as 0 (toggle becomes a graceful no-op).
WEALTH_DAILY_QUERY_LEGACY = """
SELECT
    tenant_id,
    account,
    user_id,
    date,
    account_value,
    cash_value,
    equity_value,
    option_value,
    account_value_delta,
    dividend_today,
    interest_net_today,
    fees_today,
    cumulative_dividends,
    cumulative_interest_net,
    cumulative_fees
FROM `ccwj-dbt.analytics.mart_wealth_daily`
WHERE 1=1 {tenant_filter}
ORDER BY date, account
"""

# Fill-history span for the "broker sync is not a lifetime archive" banner.
# tenant_id is projected so the DataFrame filter can fail closed.
HISTORY_SPAN_QUERY = """
SELECT
    tenant_id,
    MIN(trade_date) AS first_fill,
    MAX(trade_date) AS last_fill,
    COUNT(*) AS n_fills
FROM `ccwj-dbt.analytics.stg_history`
WHERE 1=1 {tenant_filter}
GROUP BY tenant_id
"""


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _match_linked_account(user_accounts, requested: str):
    """If ``requested`` identifies one of the user's linked accounts (exact or
    case/whitespace-insensitive after normalization), return the canonical
    Postgres label so SQL IN (...) agrees with Schwab/sync naming."""
    if not user_accounts or not (requested or "").strip():
        return None
    want = _norm_account_label(requested).lower()
    if not want:
        return None
    for a in user_accounts:
        if _norm_account_label(a).lower() == want:
            return a
    return None


def _wealth_no_match(selected_raw, user_accounts, tenant_ids, has_tenant_param):
    """True when ``?account=`` names nothing the user owns.

    ``?tenants=`` / ``?tenant=`` already scope the page, so a leftover
    ``account=None`` (Jinja rendering of a missing label) is ignored.
    """
    if not selected_raw or has_tenant_param:
        return False
    if user_accounts is not None:
        return _match_linked_account(user_accounts, selected_raw) is None
    return tenant_ids == []


def _collapse_wealth_daily_duplicate_grain(df: pd.DataFrame) -> pd.DataFrame:
    """Keep one Wealth mart row per ``(tenant_id, account, date)`` before
    chart/summary sums.

    ``_filter_df_by_accounts`` Stage 0/1 leniency can leave **both** legacy
    ``user_id IS NULL`` and populated-ID rows for the same account/day.
    ``groupby(\"date\").sum()`` would then double cash/equity (visible as a
    ~2× spike mid-range while hero matches the deduped last day).

    The grain key leads with ``tenant_id`` so multiple physical accounts that
    share the same display ``account`` label (e.g. 5 SnapTrade/Schwab accounts
    all labeled "Schwab Account") are NOT collapsed into a single row — doing
    so would silently drop 4 accounts' wealth from every chart/summary.
    """
    if df is None or df.empty:
        return df
    if not {"account", "date"}.issubset(df.columns):
        return df
    out = df.copy()
    out["date"] = pd.to_datetime(out["date"], errors="coerce").dt.normalize()
    stab = "__r_i__"
    out[stab] = range(len(out))
    has_tenant = "tenant_id" in out.columns and out["tenant_id"].notna().any()
    ks = (["tenant_id"] if has_tenant else []) + ["account", "date"]
    if "user_id" in out.columns:
        uid_col = pd.to_numeric(out["user_id"], errors="coerce")
        out["__prefer_uid__"] = uid_col.notna().astype(int)
        out = out.sort_values(
            by=ks + ["__prefer_uid__", "user_id", stab],
            ascending=([True] * len(ks)) + [False, True, True],
            na_position="last",
        ).drop_duplicates(subset=ks, keep="first").drop(columns=["__prefer_uid__"])
    else:
        out = out.sort_values(by=ks + [stab]).drop_duplicates(subset=ks, keep="last")
    return out.drop(columns=[stab]).reset_index(drop=True)


def _resolve_range(arg_value, default_days):
    """Parse a ?range=... query arg into (start, end) dates.

    Accepts Value tokens (``30``/``90``/``180``/``365``/``all``/``ytd``)
    and the Performance tokens the view toggle forwards
    (``1m``/``3m``/``6m``/``1y``). Anything unparseable falls back to
    ``default_days``. End date is always today so charts include the
    latest snapshot.
    """
    end = date.today()
    raw = (arg_value or "").strip().lower()
    aliases = {"1m": 30, "3m": 90, "6m": 180, "1y": 365}
    if raw == "all":
        # Snapshot spines are months-to-a-couple-years, not a lifetime
        # archive. A 10y window is larger than any spine we have.
        return end - timedelta(days=365 * 10), end
    if raw == "ytd":
        return date(end.year, 1, 1), end
    if raw in aliases:
        return end - timedelta(days=aliases[raw]), end
    if raw.isdigit():
        n = max(1, min(int(raw), 365 * 10))
        return end - timedelta(days=n), end
    return end - timedelta(days=default_days), end


def _slice_wealth_to_range(df, start, end):
    """Keep rows whose ``date`` falls in ``[start, end]`` (inclusive)."""
    if df is None or df.empty or "date" not in df.columns:
        return df
    d = pd.to_datetime(df["date"], errors="coerce")
    mask = (d >= pd.Timestamp(start)) & (d <= pd.Timestamp(end))
    return df.loc[mask].copy()


def _fmt_as_of(val):
    if hasattr(val, "strftime"):
        try:
            return val.strftime("%b %-d, %Y")
        except ValueError:
            return val.strftime("%b %d, %Y").replace(" 0", " ")
    return str(val)


def _et_today():
    return datetime.now(ZoneInfo("America/New_York")).date()


def _value_as_of_cutoff(user_today=None, market_session=None):
    """Last settled session — same cap Overview uses for account value.

    ET today still has an unfinished warehouse row during the live
    session (and after the bell until the next morning). Value &
    composition must not publish that as "as of today" while Overview
    is holding last close.
    """
    from app.weekly_review import (
        _date_in_user_tz,
        _snapshot_as_of_date,
        _us_market_session,
    )
    today = user_today or _date_in_user_tz("America/New_York")
    session = market_session if market_session is not None else _us_market_session()
    if isinstance(session, str):
        session = {"state": session}
    # Pin et_today to the same day so tests (and a caller that already
    # knows the viewer's date) don't mix a frozen user_today with wall-clock ET.
    return _snapshot_as_of_date(today, session, et_today=today)


def settled_book_value(df, cutoff):
    """Latest ``mart_wealth_daily`` totals on or before ``cutoff``.

    Performance and Value & composition both read this row so "account
    value" is the last settled close, not the live broker snapshot.
    Returns ``None`` when the frame has no ``account_value`` column or
    no dated rows — the caller keeps the broker-balance fallback.
    """
    if df is None or not isinstance(df, pd.DataFrame) or df.empty:
        return None
    if "account_value" not in getattr(df, "columns", []) or "date" not in df.columns:
        return None
    work = _drop_dates_after(df, cutoff)
    if work is None or work.empty:
        return None
    work = work.copy()
    work["date"] = pd.to_datetime(work["date"], errors="coerce")
    work = work[work["date"].notna()]
    if work.empty:
        return None
    latest = work["date"].max()
    day = work[work["date"] == latest]
    def _sum(col):
        if col not in day.columns:
            return 0.0
        return float(pd.to_numeric(day[col], errors="coerce").fillna(0).sum())
    as_of = latest.date() if hasattr(latest, "date") else latest
    return {
        "account_value": _sum("account_value"),
        "cash": _sum("cash_value"),
        "equity": _sum("equity_value"),
        "options": _sum("option_value"),
        "as_of": as_of,
    }


def _drop_dates_after(df, cutoff):
    """Drop warehouse rows dated after ``cutoff``.

    The Value view passes ``_value_as_of_cutoff()`` (Overview's last
    settled session) so a live-session mart row is never published as
    "as of today". Helpers still cap at ET today for the UTC-tomorrow
    spine that appears after 8pm ET.
    """
    if df is None or df.empty or "date" not in df.columns or cutoff is None:
        return df
    days = pd.to_datetime(df["date"], errors="coerce")
    keep = days.dt.date <= cutoff
    keep = keep.fillna(False)
    return df.loc[keep].copy()


def _build_history_coverage(wealth_df, fills_df=None):
    """Facts for the value-view disclosure: when snapshots start, when
    fills start, and the inferred opening cash (first snapshot value).

    Broker sync is not a lifetime archive. This payload exists so the
    page can say that in numbers, then point at CSV upload.
    """
    if wealth_df is None or wealth_df.empty or "date" not in wealth_df.columns:
        return None
    work = wealth_df.copy()
    work["date"] = pd.to_datetime(work["date"], errors="coerce")
    work = work[work["date"].notna()]
    if work.empty:
        return None

    if "tenant_id" in work.columns and work["tenant_id"].notna().any():
        keys = ["tenant_id"]
    elif "account" in work.columns:
        keys = ["account"]
    else:
        keys = None

    if keys:
        firsts = work.sort_values("date").groupby(keys, as_index=False).first()
        opening = float(
            pd.to_numeric(firsts["account_value"], errors="coerce").fillna(0).sum()
        )
    else:
        opening = float(
            pd.to_numeric(work.sort_values("date")["account_value"], errors="coerce")
            .fillna(0)
            .iloc[0]
        )

    first_fill = last_fill = None
    n_fills = 0
    if fills_df is not None and not fills_df.empty:
        n_fills = int(
            pd.to_numeric(fills_df.get("n_fills"), errors="coerce").fillna(0).sum()
        )
        if "first_fill" in fills_df.columns:
            ff = pd.to_datetime(fills_df["first_fill"], errors="coerce")
            if ff.notna().any():
                first_fill = ff.min()
        if "last_fill" in fills_df.columns:
            lf = pd.to_datetime(fills_df["last_fill"], errors="coerce")
            if lf.notna().any():
                last_fill = lf.max()

    snap_min = work["date"].min()
    first_fill_fmt = (
        _fmt_as_of(first_fill)
        if first_fill is not None and pd.notna(first_fill) else None
    )
    last_fill_fmt = (
        _fmt_as_of(last_fill)
        if last_fill is not None and pd.notna(last_fill) else None
    )
    fills_predate = bool(
        first_fill is not None
        and pd.notna(first_fill)
        and pd.Timestamp(first_fill).normalize() < pd.Timestamp(snap_min).normalize()
    )
    return {
        "snapshot_start": _fmt_as_of(snap_min),
        "snapshot_end": _fmt_as_of(work["date"].max()),
        "first_fill": first_fill_fmt,
        "last_fill": last_fill_fmt,
        "n_fills": n_fills,
        "opening_deposit": round(opening, 2),
        "fills_predate_snapshots": fills_predate,
    }


def _net_deposits_by_date(df):
    """Return a date-indexed Series of cumulative net deposits (summed
    across accounts in scope). This is the lifetime running total through
    each day — not rebased to the window start.

    Rebasing used to zero out transfers that landed before the snapshot
    spine (or before the selected range). The exclude-transfers line then
    sat on top of the raw line and the toggle looked broken. Change-over-
    time KPIs still subtract the *delta* of this series between two days
    (in-window only). Returns ``None`` when the mart predates transfer
    capture (column missing) so callers degrade to a no-op.
    """
    if df is None or df.empty or "cumulative_net_deposits" not in df.columns:
        return None
    work = df.copy()
    work["date"] = pd.to_datetime(work["date"], errors="coerce").dt.normalize()
    cum = (
        work.groupby("date", as_index=False)
        .agg(cumulative_net_deposits=("cumulative_net_deposits", "sum"))
        .sort_values("date")
    )
    if cum.empty:
        return None
    return cum.set_index("date")["cumulative_net_deposits"].astype(float)


def _build_chart_payload(df, exclude_transfers=False):
    """Aggregate per-account daily rows into the JSON the chart eats.

    Sums across accounts inside the selected scope so multi-account
    users see a single combined wealth curve. Also emits a
    deposit-adjusted line (``account_value_ex_transfers``) and the
    cumulative net-deposit series so the page's "exclude deposits &
    withdrawals" toggle can show the balance driven by market moves +
    income only.
    """
    empty = {
        "dates": [], "cash": [], "equity": [], "options": [],
        "account_value": [], "account_value_ex_transfers": [],
        "net_deposits": [], "has_transfers": False,
        "exclude_transfers": bool(exclude_transfers),
    }
    if df is None or df.empty:
        return empty

    by_date = df.groupby("date", as_index=False).agg(
        account_value=("account_value", "sum"),
        cash_value=("cash_value", "sum"),
        equity_value=("equity_value", "sum"),
        option_value=("option_value", "sum"),
    ).sort_values("date")
    by_date["date"] = pd.to_datetime(by_date["date"], errors="coerce").dt.normalize()
    by_date = _drop_dates_after(by_date, _et_today())
    if by_date is None or by_date.empty:
        return empty

    net_dep = _net_deposits_by_date(df)
    if net_dep is not None:
        net_series = [float(net_dep.get(d, 0.0) or 0.0) for d in by_date["date"]]
    else:
        net_series = [0.0] * len(by_date)
    has_transfers = any(abs(v) > 0.005 for v in net_series)

    account_value = [float(v) for v in by_date["account_value"]]
    adjusted = [av - nd for av, nd in zip(account_value, net_series)]

    return {
        # .date() first: pandas Timestamps isoformat to "2026-06-09T00:00:00",
        # which rendered raw on the chart's x-axis. Plain date objects have
        # no .date attribute and fall through to isoformat().
        "dates": [
            (d.date().isoformat() if hasattr(d, "date")
             else d.isoformat() if hasattr(d, "isoformat") else str(d))
            for d in by_date["date"]
        ],
        "cash": [round(float(v), 2) for v in by_date["cash_value"]],
        "equity": [round(float(v), 2) for v in by_date["equity_value"]],
        "options": [round(float(v), 2) for v in by_date["option_value"]],
        "account_value": [round(v, 2) for v in account_value],
        "account_value_ex_transfers": [round(v, 2) for v in adjusted],
        "net_deposits": [round(v, 2) for v in net_series],
        "has_transfers": has_transfers,
        "exclude_transfers": bool(exclude_transfers),
    }


def _build_summary(df, exclude_transfers=False, lookback_df=None):
    """Hero numbers for the top of the page.

    Latest row is "today" (or last snapshot day). Prior rows are used
    to compute change-over-time. Returns ``None`` when the frame is
    empty so the template can render an empty-state card.

    ``df`` is the *selected range* (chart + "change in range").
    ``lookback_df`` is the unsliced history so "vs 90d ago" still
    works when the range buttons have narrowed the chart to 30d — and
    so an account whose snapshots only go back 80 days doesn't show
    "Not enough history" on All. When 90 calendar days of snapshots
    aren't available we fall back to the earliest row and label it.

    When ``exclude_transfers`` is set, the change-over-time figures are
    computed on a deposit-adjusted value (account_value minus net
    external cash flow since the reference day) so a $10k deposit doesn't
    read as a $10k "gain". The point-in-time allocation numbers
    (account_value / cash / equity / option) are always the real balance.
    """
    if df is None or df.empty:
        return None

    def _by_date(frame):
        out = frame.groupby("date", as_index=False).agg(
            account_value=("account_value", "sum"),
            cash_value=("cash_value", "sum"),
            equity_value=("equity_value", "sum"),
            option_value=("option_value", "sum"),
        ).sort_values("date")
        out["date"] = pd.to_datetime(out["date"], errors="coerce").dt.normalize()
        net_dep = _net_deposits_by_date(frame)
        if net_dep is not None:
            out["net_dep"] = [float(net_dep.get(d, 0.0) or 0.0) for d in out["date"]]
        else:
            out["net_dep"] = 0.0
        return out

    by_date = _by_date(df)
    if by_date.empty:
        return None
    by_date = _drop_dates_after(by_date, _et_today())
    if by_date is None or by_date.empty:
        return None

    lookback = _by_date(lookback_df) if lookback_df is not None and not lookback_df.empty else by_date
    lookback = _drop_dates_after(lookback, _et_today())
    if lookback is None or lookback.empty:
        lookback = by_date

    latest = by_date.iloc[-1]
    first = by_date.iloc[0]
    look_latest = lookback.iloc[-1]

    def _at_or_before(frame, target):
        target_ts = pd.Timestamp(target).normalize()
        cutoff = frame[frame["date"] <= target_ts]
        return cutoff.iloc[-1] if not cutoff.empty else None

    def _change(latest_row, ref_row):
        if ref_row is None:
            return None
        diff = float(latest_row["account_value"]) - float(ref_row["account_value"])
        base = float(ref_row["account_value"]) or 0.0
        if exclude_transfers:
            # Remove the external cash moved between the reference day and
            # now, so the delta reflects market + income only.
            diff -= float(latest_row["net_dep"]) - float(ref_row["net_dep"])
        pct = (diff / base * 100) if base else None
        return {"abs": round(diff, 2), "pct": round(pct, 2) if pct is not None else None}

    today = look_latest["date"]
    three_months_ago = today - timedelta(days=90)
    row_90 = _at_or_before(lookback, three_months_ago)
    change_90d_since = None
    if row_90 is None and len(lookback) >= 2:
        row_90 = lookback.iloc[0]
        change_90d_since = _fmt_as_of(row_90["date"])

    net_deposits_in_range = round(float(latest["net_dep"]) - float(first["net_dep"]), 2)

    return {
        "as_of": _fmt_as_of(latest["date"]),
        "account_value": round(float(latest["account_value"]), 2),
        "cash_value": round(float(latest["cash_value"]), 2),
        "equity_value": round(float(latest["equity_value"]), 2),
        "option_value": round(float(latest["option_value"]), 2),
        "change_in_range": _change(latest, first),
        "change_90d": _change(look_latest, row_90),
        "change_90d_since": change_90d_since,
        "net_deposits_in_range": net_deposits_in_range,
        "has_transfers": abs(net_deposits_in_range) > 0.005,
        "exclude_transfers": bool(exclude_transfers),
    }


def _build_income_panel(df):
    """Cumulative dividends / interest / fees across the selected
    range. Uses the start-of-range and end-of-range cumulative columns
    on the mart so the totals are exactly the change inside the
    window — no need to re-aggregate stg_history in Python.
    """
    if df is None or df.empty:
        return None

    # Each (tenant_id, account, user_id) carries its own cumulative streak;
    # sum the latest row per key and subtract the first row per same to get
    # range totals. ``tenant_id`` leads so colliding "Schwab Account" labels
    # don't fuse 5 physical accounts' cumulative dividend/interest streaks.
    if "tenant_id" in df.columns and df["tenant_id"].notna().any():
        keys = ["tenant_id", "account", "user_id"] if "user_id" in df.columns else ["tenant_id", "account"]
    elif "user_id" in df.columns:
        keys = ["account", "user_id"]
    else:
        keys = ["account"]
    have_transfers = "cumulative_net_deposits" in df.columns
    agg_kwargs = dict(
        first_div=("cumulative_dividends", "first"),
        last_div=("cumulative_dividends", "last"),
        first_int=("cumulative_interest_net", "first"),
        last_int=("cumulative_interest_net", "last"),
        first_fee=("cumulative_fees", "first"),
        last_fee=("cumulative_fees", "last"),
    )
    if have_transfers:
        agg_kwargs["first_dep"] = ("cumulative_net_deposits", "first")
        agg_kwargs["last_dep"] = ("cumulative_net_deposits", "last")
    per_key = (
        df.sort_values("date")
        .groupby(keys, as_index=False)
        .agg(**agg_kwargs)
    )
    div = float((per_key["last_div"] - per_key["first_div"]).sum())
    interest = float((per_key["last_int"] - per_key["first_int"]).sum())
    fees = float((per_key["last_fee"] - per_key["first_fee"]).sum())
    net_deposits = (
        float((per_key["last_dep"] - per_key["first_dep"]).sum())
        if have_transfers else 0.0
    )

    return {
        "dividends": round(div, 2),
        "interest_net": round(interest, 2),
        "fees": round(fees, 2),
        "net_deposits": round(net_deposits, 2),
        "has_transfers": abs(net_deposits) > 0.005,
    }


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------
# The standalone /wealth page was merged into /accounts in the Aug 2026
# surface audit: one "Accounts" surface with two views — Performance (the
# accounts_page P&L view) and Value & composition (this module). /wealth
# 301s so bookmarks keep working; render_wealth_view() is called by the
# accounts endpoint when ?view=value.


@app.route("/wealth")
@login_required
def wealth():
    """Legacy URL — permanently moved to /accounts?view=value."""
    args = {"view": "value"}
    for key in (
        "account", "tenant", "tenants", "groups", "scope",
        "range", "exclude_transfers",
    ):
        val = _blank_query_text(request.args.get(key))
        if val:
            args[key] = val
    return redirect(url_for("accounts", **args), code=301)


def render_wealth_view():
    """Daily account value with cash / equity / options breakdown.

    Process-first: the chart and hero exist so a user can see *how*
    their balance moved (composition, income, drawdowns), not as a
    competitive scoreboard. Broker sync is not a lifetime archive —
    the page discloses the first snapshot date, the first fill date,
    and inferred opening cash, then points at CSV upload for years
    the aggregator never sent.
    """
    bounce = _redirect_if_no_accounts()
    if bounce:
        return bounce

    user_accounts = _user_account_list()
    selected_raw = _requested_account()
    range_arg = request.args.get("range", "")
    # Toggle: strip the trader's own deposits / withdrawals out of the
    # change-over-time numbers and the chart's headline line so the page
    # shows growth from the market + income, not from money moved in/out.
    exclude_transfers = request.args.get("exclude_transfers") in ("1", "true", "on")
    # Tenant params already name the account; a leftover ``account=None``
    # (Jinja hidden field) must not trip the unknown-account banner.
    has_tenant_param = bool(
        _requested_csv_values(None, "tenants")
        or _blank_query_text(request.args.get("tenant"))
    )

    selected_account = selected_raw
    if selected_raw and user_accounts is not None:
        matched = _match_linked_account(user_accounts, selected_raw)
        if matched is not None:
            selected_account = matched

    display_ids = _tenants_for_scope(selected_account or None)
    # Same SQL as the unfiltered page. Pandas slices to the URL so a
    # ?tenants= filter cannot read a different warehouse generation.
    from app.routes import _tenant_ids_for_queries
    query_ids = _tenant_ids_for_queries(display_ids)
    tenant_ids = display_ids
    wealth_no_match = _wealth_no_match(
        selected_raw, user_accounts, tenant_ids, has_tenant_param,
    )

    from app.routes import accounts_view_range
    selected_value_range = accounts_view_range("value", range_arg or "180")
    start_date, end_date = _resolve_range(selected_value_range, default_days=180)
    tenant_filter = _tenant_sql_and(query_ids)

    picker_accounts = sorted(user_accounts) if user_accounts else []

    context = {
        "title": "Accounts — Value & composition",
        "selected_account": selected_account,
        "selected_range": selected_value_range,
        "exclude_transfers": exclude_transfers,
        # Linked labels for the picker; admins also get names seen in BQ
        # once the query succeeds.
        "wealth_account_choices": picker_accounts,
        "accounts": picker_accounts,
        "wealth_no_match": wealth_no_match,
        "summary": None,
        "income_panel": None,
        "chart_json": json.dumps({
            "dates": [], "cash": [], "equity": [], "options": [],
            "account_value": [], "account_value_ex_transfers": [],
            "net_deposits": [], "has_transfers": False,
            "exclude_transfers": exclude_transfers,
        }),
        "start_date": start_date.isoformat(),
        "end_date": end_date.isoformat(),
        "ever_has_transfers": False,
        "history_coverage": None,
        "history_since": None,
        "error": None,
        "paper_only": False,
        "paper_aside": None,
    }
    try:
        from app.weekly_review import _paper_book_aside
        context["paper_only"], context["paper_aside"] = _paper_book_aside(
            current_user.id, tenant_ids,
        )
    except Exception as aside_exc:
        app.logger.warning("Wealth paper aside failed: %s", aside_exc)

    try:
        df = None
        fills_df = pd.DataFrame()
        if not wealth_no_match:
            client = get_bigquery_client()
            from app.query_cache import cached_query_df
            try:
                sql = WEALTH_DAILY_QUERY.format(tenant_filter=tenant_filter)
                df = cached_query_df(client, sql, label="wealth_daily")
            except Exception as col_exc:
                # Deploy-order safety: the transfer columns may not be
                # materialized yet. Fall back to the pre-transfer shape so
                # the page still renders (net deposits = 0, toggle no-op).
                app.logger.warning(
                    "Wealth net-deposit columns unavailable, using legacy query: %s",
                    col_exc,
                )
                sql = WEALTH_DAILY_QUERY_LEGACY.format(tenant_filter=tenant_filter)
                df = cached_query_df(client, sql, label="wealth_daily_legacy")
            # Defense-in-depth tenant filter on the DataFrame — even if a
            # SQL change ever drops the account_filter, this strips any
            # row whose ``user_id`` doesn't match the signed-in user.
            df = _filter_df_by_tenant_ids(df, tenant_ids)
            df = _collapse_wealth_daily_duplicate_grain(df)
            df = _drop_dates_after(df, _value_as_of_cutoff())

            try:
                span_sql = HISTORY_SPAN_QUERY.format(tenant_filter=tenant_filter)
                fills_df = cached_query_df(client, span_sql, label="wealth_history_span")
                fills_df = _filter_df_by_tenant_ids(fills_df, tenant_ids)
            except Exception as span_exc:
                app.logger.warning("Wealth history-span query failed: %s", span_exc)

        if df is None:
            df = pd.DataFrame()

        if df.empty:
            return render_template("wealth.html", **context)

        if (
            user_accounts is None
            and "account" in df.columns
            and df["account"].notna().any()
        ):
            admin_names = sorted(df["account"].dropna().unique().tolist())
            context["wealth_account_choices"] = admin_names
            context["accounts"] = admin_names

        # Fetch ALL snapshots, then slice. Range used to be pushed into SQL,
        # which truncated the series "vs 90d ago" reads — a 30d window always
        # said "Not enough history", and All with 80 days of snapshots did
        # too because 90 calendar days predate the first row.
        range_df = _slice_wealth_to_range(df, start_date, end_date)
        if range_df is None or range_df.empty:
            range_df = df
        ever_has_transfers = False
        if "cumulative_net_deposits" in df.columns:
            ever_has_transfers = bool(
                pd.to_numeric(df["cumulative_net_deposits"], errors="coerce")
                .fillna(0)
                .abs()
                .gt(0.005)
                .any()
            )
        context["ever_has_transfers"] = ever_has_transfers
        context["history_coverage"] = _build_history_coverage(df, fills_df)
        from app.accounts_page import _account_created_for_scope
        context["history_since"] = _account_created_for_scope(tenant_ids)
        context["summary"] = _build_summary(
            range_df, exclude_transfers, lookback_df=df,
        )
        context["income_panel"] = _build_income_panel(range_df)
        context["chart_json"] = json.dumps(
            _build_chart_payload(range_df, exclude_transfers)
        )
    except Exception as exc:
        app.logger.exception("Wealth page query failed: %s", exc)
        context["error"] = "Couldn't load wealth data. Try again in a moment."

    return render_template("wealth.html", **context)
