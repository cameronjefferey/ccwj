"""Shared page plumbing + back-compat facade (routes.py refactor, Aug 2026).

This used to be an ~8,900-line monolith holding every page. The pages now
live in their own modules — app/marketing.py, app/positions_page.py,
app/position_detail.py, app/symbols_page.py, app/sectors_page.py,
app/strategy_fit.py, app/accounts_page.py, app/earnings_page.py — with the
chart machinery in app/pnl_charts.py. What remains here is:

1. The SHARED helpers every page imports: tenant scoping
   (_tenants_for_scope, _user_account_list, _user_tenant_list), account
   label mapping/disambiguation, _bq_parallel, leg/session/tag helpers,
   and _parse_date.
2. A RE-EXPORT facade (imports at top for pnl_charts, at the BOTTOM for
   the page modules) so the 10+ modules and 40+ tests that do
   ``from app.routes import X`` keep working unchanged. The bottom
   placement is load-bearing: page modules import helpers from
   app.routes, which only works once everything above is defined.

Tenancy contract is unchanged: every BQ read is scoped by tenant_id in
SQL and/or _filter_df_by_tenant_ids on the frame — see
.cursor/rules/bigquery-tenant-isolation.mdc.
"""

from flask import abort, g, request, redirect, url_for, flash, session
from werkzeug.exceptions import RequestEntityTooLarge
from flask_login import current_user
from app import app
from app.bigquery_client import get_bigquery_client
from app.query_cache import cached_query_df  # noqa: F401  (re-export; tests patch it here)
from app.models import (
    get_broker_tenants_for_user,
    get_tenant_ids_for_user,
    is_admin,
)
# Re-exported: insights/first_look/strategies/weekly_review/wealth and the
# isolation tests all import these via app.routes.
from app.tenant_scope import (  # noqa: F401
    filter_df_by_tenant_ids as _filter_df_by_tenant_ids,
    resolve_filter_tenant_ids as _resolve_filter_tenant_ids,
    sanitize_tenant_id as _sanitize_tenant_id,
    tenant_sql_and as _tenant_sql_and,
    tenant_sql_filter as _tenant_sql_filter,
)
# Chart builders were extracted to app/pnl_charts.py (routes.py refactor).
# Re-exported here because page routes below call them and tests/back-compat
# callers import them from app.routes.
from app.pnl_charts import (  # noqa: F401
    CHART_KPI_ALIGN_TOLERANCE_DOLLARS,
    CHART_SUBSTITUTION_KPI_MARGIN,
    _addback_phantom_writeoffs_to_summary,
    _align_position_pnl_chart_with_kpi,
    _build_account_chart_from_daily_pnl,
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
    _walk_equity_terminal,
)
from google.cloud import bigquery
from datetime import datetime, date, timedelta
from concurrent.futures import ThreadPoolExecutor
import logging
import math
import os
import re
import pandas as pd
import json
from urllib.parse import quote_plus

_log = logging.getLogger(__name__)


def _bq_parallel(client, queries, errors=None):
    """Run multiple BigQuery queries in parallel and return results dict.

    queries: dict of {name: sql_string} or {name: (sql_string, job_config)}
    Returns: dict of {name: DataFrame}

    ``errors``, when passed, collects the names of queries that failed.
    Those keys are still empty frames, the same as a successful empty read,
    so a caller that must tell the two apart (a missing snapshot is not
    "nothing held") checks this list.

    Resilience contract: a failure in ONE query must not blank the entire
    page. Pre-fix, a SQL typo in the Daily Review "attribution" query
    (`stg_history.symbol` instead of `underlying_symbol`) crashed the
    whole batch — the caller's outer `except` swallowed it, set
    ``batch = {}``, and EVERY downstream section (snapshots, positions,
    movers, breakdowns) rendered em-dashes. Per-key isolation here means
    one bad query produces one empty DataFrame, logged loudly, and the
    other eight sections still render real data.
    """
    from app.query_cache import propagate_context

    results = {}

    def _run(name, spec):
        try:
            if isinstance(spec, tuple):
                sql, cfg = spec
                return name, cached_query_df(client, sql, job_config=cfg, label=name), None
            return name, cached_query_df(client, spec, label=name), None
        except Exception as exc:
            return name, pd.DataFrame(), exc

    # Cap at 16: pages fan out to ~11 tiny queries (each dominated by BQ's
    # ~1-2s fixed per-job latency, NOT scan size — stg_history is ~1MB). With
    # the old cap of 8 an 11-query page ran in 2 waves (~2x the floor); 16
    # lets the whole batch run in a single wave. BQ handles the concurrent
    # small jobs fine and the pool is per-request/short-lived.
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
                if errors is not None:
                    errors.append(name)
                try:
                    from flask import current_app
                    current_app.logger.error(
                        "_bq_parallel: query %r failed: %s", name, exc,
                    )
                except Exception:
                    _log.error("_bq_parallel: query %r failed: %s", name, exc)

    return results


def _redirect_if_no_accounts():
    """Bounce a freshly signed-up user to /get-started instead of letting
    them land on a data-driven page where every BigQuery query gets
    AND 1=0'd and the UI shows "we're calculating…" forever.

    Returns a Flask redirect response when the current user has zero
    linked broker tenants (and isn't an admin), or None when the caller
    should continue rendering normally.
    """
    if current_user.is_authenticated and not is_admin(current_user.username):
        if len(get_tenant_ids_for_user(current_user.id)) == 0:
            # Skip if they're already on /get-started or coming back from
            # an upload; the upload-processing screen redirects through
            # weekly-review with from_upload=1 during the 3–5 min lag.
            if request.endpoint == "get_started":
                return None
            if request.args.get("from_upload") == "1" or request.args.get("from_sync") == "1":
                return None
            # "I'll do this later" / "Skip to overview". The query survives
            # the skeleton's second request. The session flag keeps later
            # pages (Positions, and Overview without the query) from
            # bouncing back to /get-started.
            if request.args.get("later") == "1":
                session["ht_skipped_broker_connect"] = True
                return None
            if session.get("ht_skipped_broker_connect"):
                return None
            return redirect(url_for("get_started"))
        session.pop("ht_skipped_broker_connect", None)
    return None


def _norm_account_label(val) -> str:
    """Normalize free-form account labels for URL / display matching."""
    return " ".join(str(val or "").strip().split())


def _tenant_display_label(row) -> str:
    """Base display label for a broker_tenants row (nickname wins over account_name).

    This is the *base* label only. When a user holds several physical
    accounts that share the same base label (e.g. multiple Schwab
    accounts all labeled "Schwab Account" because SnapTrade returned no
    distinct mask), use ``_disambiguated_tenant_labels`` to get
    per-tenant unique labels for the picker / scoping.
    """
    from app.paper_accounts import paper_display_label

    paper = paper_display_label(row)
    if paper:
        return paper
    return (row.get("display_nickname") or row.get("account_name") or "").strip()


def _tenant_label_suffix(row) -> str:
    """Stable, human-ish suffix to tell two same-base-label tenants apart.

    Prefers the broker ``account_mask`` (shows the last 4, like
    "••6342"); falls back to a short tail of the broker-stable
    ``broker_uuid`` / ``tenant_id`` so the suffix never changes across
    Postgres resets or re-syncs.
    """
    mask = (row.get("account_mask") or "").strip()
    if mask:
        tail = mask[-4:] if len(mask) >= 4 else mask
        return f"\u2022\u2022{tail}"
    uuid = (row.get("broker_uuid") or "").strip()
    if uuid:
        return "\u00b7" + uuid.replace("-", "")[-6:]
    tid = (row.get("tenant_id") or "").strip()
    return ("\u00b7" + tid[-6:]) if tid else ""


def _disambiguated_tenant_labels(rows) -> dict:
    """Map ``tenant_id -> unique display label`` for a user's tenants.

    When two physical accounts share a base label, append a stable
    per-tenant suffix (from ``account_mask`` / ``broker_uuid``) so the
    account picker can address each one individually. Non-colliding
    labels pass through unchanged. This is the display/URL-layer fix for
    the SnapTrade "all 5 Schwab accounts labeled 'Schwab Account'"
    collision — the warehouse already keys on ``tenant_id``.
    """
    from collections import Counter

    base_counts = Counter()
    for row in rows or []:
        base = _tenant_display_label(row)
        if base:
            base_counts[base] += 1

    out = {}
    for row in rows or []:
        tid = row.get("tenant_id")
        base = _tenant_display_label(row)
        if not tid or not base:
            continue
        if base_counts[base] > 1:
            suffix = _tenant_label_suffix(row)
            out[tid] = f"{base} ({suffix})" if suffix else base
        else:
            out[tid] = base
    return out


def _unique_account_name_labels(rows, tenant_labels) -> dict:
    """``account_name -> display label`` only when that broker name is
    unambiguous for this user.

    Several SnapTrade Schwab tenants share ``account_name = "Schwab
    Account"`` with different nicknames — those names are omitted so a
    name-only lookup cannot stamp the wrong nickname. A single Schwab
    tenant nicknamed Emmory still maps.
    """
    from collections import defaultdict

    by_name = defaultdict(set)
    for row in rows or []:
        name = (row.get("account_name") or "").strip()
        tid = row.get("tenant_id")
        if not name or not tid:
            continue
        disp = (tenant_labels or {}).get(tid)
        if disp:
            by_name[name].add(disp)
    return {name: next(iter(disp)) for name, disp in by_name.items() if len(disp) == 1}


def _resolve_account_display(
    account_name,
    tenant_id=None,
    *,
    tenant_labels=None,
    unique_name_labels=None,
):
    """Pick the profile nickname for a warehouse account label.

    ``tenant_id`` wins (the only safe key when several physical accounts
    share ``Schwab Account``). Name-only lookup is unique-name fallback
    for logs that never stored a tenant (old CSV upload rows).
    """
    tenant_labels = tenant_labels or {}
    unique_name_labels = unique_name_labels or {}
    tid = ""
    if tenant_id is not None:
        tid = str(tenant_id).strip()
        if tid in ("", "None", "nan"):
            tid = ""
    if tid and tid in tenant_labels:
        return tenant_labels[tid]
    raw = (account_name or "").strip() if account_name is not None else ""
    if raw in unique_name_labels:
        return unique_name_labels[raw]
    if raw and raw in tenant_labels.values():
        return raw
    return account_name


def _account_rename_urls_for_rows(rows) -> dict:
    """``tenant_id -> /snaptrade/accounts#acct-<id>`` for generic SnapTrade names.

    A nickname that is missing or identical to the broker ``account_name``
    (``Schwab Account``, ``Robinhood ••••1876``) still reads as generic.
    Manual / demo tenants have no nickname form on that page, so they
    are omitted. Empty dict when nothing needs renaming.
    """
    from flask import url_for

    out = {}
    for row in rows or []:
        nick = (row.get("display_nickname") or "").strip()
        name = (row.get("account_name") or "").strip()
        if nick and nick != name:
            continue
        tid = (row.get("tenant_id") or "").strip()
        if not tid.startswith("snaptrade:"):
            continue
        acct_id = (row.get("broker_uuid") or "").strip() or tid.split(":", 1)[-1]
        if not acct_id:
            continue
        try:
            out[tid] = url_for(
                "snaptrade_accounts_page", _anchor=f"acct-{acct_id}",
            )
        except Exception:
            continue
    return out


def _is_generic_account_name(row) -> bool:
    """Same "reads as generic" predicate as ``_account_rename_urls_for_rows``,
    but usable directly on ``snaptrade_accounts`` rows (``account_name`` /
    ``display_nickname``) — no ``tenant_id`` / ``broker_uuid`` required.
    Used by the post-connect "name your accounts" step.
    """
    nick = (row.get("display_nickname") or "").strip()
    name = (row.get("account_name") or "").strip()
    return not nick or nick == name


def _snaptrade_accounts_needing_nickname(rows):
    """Subset of ``get_snaptrade_accounts()`` rows that still read generic
    (``Schwab Account``, ``Robinhood ••••1876``) — no nickname yet."""
    return [r for r in (rows or []) if _is_generic_account_name(r)]


def _rows_with_snaptrade_nicknames(user_id, rows):
    """Show a SnapTrade nickname when the tenant nickname is still blank.

    Display only. Does not write, and does not replace a nickname already
    stored on ``broker_tenants``. Connect can leave the user-set name on
    the SnapTrade row after a new account UUID is issued.
    """
    try:
        from app.models import get_snaptrade_accounts
        accounts = get_snaptrade_accounts(user_id) or []
    except Exception:
        return rows
    by_tid = {}
    for acc in accounts:
        tid = (acc.get("tenant_id") or "").strip()
        nick = (acc.get("display_nickname") or "").strip()
        if tid and nick and tid not in by_tid:
            by_tid[tid] = nick
    if not by_tid:
        return list(rows or [])
    out = []
    for row in rows or []:
        nick = (row.get("display_nickname") or "").strip()
        tid = (row.get("tenant_id") or "").strip()
        if nick or not tid or tid not in by_tid:
            out.append(row)
            continue
        copied = dict(row)
        copied["display_nickname"] = by_tid[tid]
        out.append(copied)
    return out


def _tenant_label_map_for_user(user_id) -> dict:
    """``tenant_id -> disambiguated display label`` for one user, or ``{}``.

    Convenience wrapper used by per-tenant groupby surfaces so the mart's
    ``tenant_id`` can be rendered with a unique, human-readable label.
    """
    if user_id is None:
        return {}
    try:
        rows = get_broker_tenants_for_user(user_id) or []
    except Exception:
        return {}
    return _disambiguated_tenant_labels(
        _rows_with_snaptrade_nicknames(user_id, rows),
    )


def _account_label_map(user_id) -> dict:
    """Return ``{broker_account_name: user_display_label}`` for one user.

    Mart columns (``mart_account_snapshots_enriched.account``,
    ``positions_summary.account``, etc.) carry the broker-derived
    label (e.g. "Alpaca Paper Account" or "Schwab ••••6342") because
    that's what the seed writes. Users set nicknames via
    ``/snaptrade/accounts``; those land on
    ``broker_tenants.display_nickname``. This map is the bridge —
    every UI surface that renders the mart's ``account`` value must
    pass it through this lookup so the nickname (when set) shadows
    the broker label.

    The map is identity-valued for any tenant without a nickname so
    callers can do ``df["account"].map(lambda x: m.get(x, x))``
    without losing rows. Admin / unauthenticated returns ``{}`` —
    no translation, just pass the raw broker label through.

    See ``docs/V2_TENANT_KEY_DESIGN.md`` for the broader v2 contract.
    """
    if user_id is None:
        return {}
    try:
        from app.models import get_broker_tenants_for_user
    except Exception:
        return {}
    # COLLISION GUARD (mirrors get_snaptrade_account_nicknames): when the
    # user owns several tenants sharing one account_name but carrying
    # different nicknames, a {name: nick} map would relabel ALL of them
    # with one arbitrary nickname. Ambiguous names are dropped — the raw
    # broker label passes through. Per-tenant surfaces should use
    # _tenant_label_map_for_user (tenant_id-keyed) instead.
    out = {}
    ambiguous = set()
    tenant_rows = _rows_with_snaptrade_nicknames(
        user_id, get_broker_tenants_for_user(user_id) or [],
    )
    for row in tenant_rows:
        name = (row.get("account_name") or "").strip()
        nick = (row.get("display_nickname") or "").strip()
        if not (name and nick and nick != name):
            continue
        if name in out and out[name] != nick:
            ambiguous.add(name)
        else:
            out[name] = nick
    for name in ambiguous:
        out.pop(name, None)
    return out


def _apply_account_labels(target, user_id, col: str = "account"):
    """Translate the broker ``account`` label → user nickname in-place.

    Accepts either a pandas DataFrame (translates the ``col`` column)
    or a list of dicts (translates ``d[col]`` per item) or a single
    string (returns the translated string). Returns ``target``
    (mutated when possible) so callers can write
    ``df = _apply_account_labels(df, user_id)``.

    No-op when no nickname is set or the column is missing — the
    mart's broker label flows through unchanged, matching what every
    pre-nickname surface used to render.
    """
    label_map = _account_label_map(user_id)
    if not label_map:
        return target
    if target is None:
        return target
    if isinstance(target, str):
        return label_map.get(target, target)
    if isinstance(target, list):
        for item in target:
            if isinstance(item, dict) and col in item:
                item[col] = label_map.get(item[col], item[col])
        return target
    try:
        if hasattr(target, "columns") and col in target.columns and not target.empty:
            target[col] = target[col].map(lambda x: label_map.get(x, x))
    except Exception as exc:
        _log.warning("apply_account_labels failed for col=%r: %s", col, exc)
    return target


# Jinja ``{{ none }}`` and some ``url_for`` calls serialize as the literal
# string "None". That is not an account name and must not 404 the page.
_QUERY_SENTINELS = frozenset({"none", "null", "undefined"})


def _blank_query_text(val):
    """Strip a query value; treat None-serialization as empty."""
    text = str(val or "").strip()
    if not text or text.lower() in _QUERY_SENTINELS:
        return ""
    return text


def _requested_account(args=None):
    """``?account=`` label, or '' if missing / a None sentinel."""
    if args is None:
        try:
            args = request.args
        except Exception:
            return ""
    try:
        return _blank_query_text(args.get("account"))
    except Exception:
        return ""


def _requested_csv_values(args, key):
    """Parse ``?key=a,b`` or repeated ``?key=a&key=b`` into unique strings."""
    if args is None:
        try:
            args = request.args
        except Exception:
            return []
    raw = []
    getlist = getattr(args, "getlist", None)
    if callable(getlist):
        raw.extend(getlist(key) or [])
    if not raw:
        try:
            val = args.get(key)
        except Exception:
            val = None
        if isinstance(val, (list, tuple)):
            raw.extend(val)
        elif val:
            raw.append(val)
    out = []
    seen = set()
    for item in raw:
        for part in str(item or "").split(","):
            part = part.strip()
            if not part or part in seen:
                continue
            seen.add(part)
            out.append(part)
    return out


def _requested_group_ids(args=None):
    """Parse ``?groups=1,2`` or repeated ``?groups=1&groups=2`` into int ids."""
    if args is None:
        try:
            args = request.args
        except Exception:
            return []
    raw = []
    getlist = getattr(args, "getlist", None)
    if callable(getlist):
        raw.extend(getlist("groups") or [])
    if not raw:
        try:
            val = args.get("groups")
        except Exception:
            val = None
        if isinstance(val, (list, tuple)):
            raw.extend(val)
        elif val:
            raw.append(val)
    out = []
    seen = set()
    for item in raw:
        for part in str(item or "").split(","):
            part = part.strip()
            if not part.isdigit():
                continue
            gid = int(part)
            if gid <= 0 or gid in seen:
                continue
            seen.add(gid)
            out.append(gid)
    return out


def _groups_query_value(args=None):
    """Comma-joined group ids for ``url_for(..., groups=...)``, or None."""
    ids = _requested_group_ids(args)
    return ",".join(str(i) for i in ids) if ids else None


def _scope_keep_kwargs(args=None):
    """Query kwargs so in-page links keep the current account/group picker.

    Prefers ``?tenants=`` / ``?tenant=`` over ``?account=`` so colliding
    display labels (several "Schwab Account" rows) are not reintroduced.
    ``?groups=`` always rides along. Both ``tenant`` and ``tenants`` are
    kept when the URL already has both — Overview's heatmap round-trips
    that pair so the day page can restore the same picker.
    """
    if args is None:
        try:
            args = request.args
        except Exception:
            args = None
    out = {}
    groups = _groups_query_value(args)
    if groups:
        out["groups"] = groups
    tenants = _requested_csv_values(args, "tenants")
    if tenants:
        out["tenants"] = ",".join(tenants)
    tenant = ""
    if args is not None:
        try:
            tenant = _blank_query_text(args.get("tenant"))
        except Exception:
            tenant = ""
    if tenant:
        out["tenant"] = tenant
    elif not tenants:
        account = _requested_account(args)
        if account:
            out["account"] = account
    return out


def _scope_query_string(args=None):
    """``tenants=…&groups=…`` (no leading ``?``) for Cmd+K / JS hrefs."""
    from urllib.parse import urlencode
    keep = _scope_keep_kwargs(args)
    return urlencode(keep) if keep else ""


def scoped_url(endpoint, **values):
    """``url_for`` that carries the current account/group query.

    Explicit kwargs override the request (pass ``tenants=none`` to drop
    a parent multi-select when drilling into one ``tenant=``). Empty
    values are omitted so colliding ``account=Schwab Account`` is not
    added when ``tenant`` / ``tenants`` already address the row.
    Reset links should keep using ``url_for`` so they actually clear.
    """
    try:
        keep = _scope_keep_kwargs()
    except Exception:
        keep = {}
    merged = {**keep, **values}
    if merged.get("tenant") or merged.get("tenants"):
        merged.pop("account", None)
    cleaned = {
        k: v for k, v in merged.items()
        if v is not None and v != "" and v != [] and v != ()
    }
    return url_for(endpoint, **cleaned)


app.add_template_global(scoped_url)


_PERF_RANGE_TO_VALUE = {
    "1M": "30",
    "3M": "90",
    "6M": "180",
    "1Y": "365",
    "ALL": "all",
    "YTD": "ytd",
}
_VALUE_RANGE_TO_PERF = {v: k for k, v in _PERF_RANGE_TO_VALUE.items()}


def accounts_view_range(target_view, current=None):
    """Map a Performance range token onto Value, and the other way around.

    The two views grew different query keys (``6M`` vs ``180``). The view
    toggle has to carry the same window or a 6-month Performance page
    opens Value on the 180-day default by accident — and ``1M`` falls
    through to that same default.
    """
    if current is None:
        try:
            current = request.args.get("range") or ""
        except Exception:
            current = ""
    raw = str(current or "").strip()
    key = raw.upper()
    low = raw.lower()
    if str(target_view or "").lower() == "value":
        if key in _PERF_RANGE_TO_VALUE:
            return _PERF_RANGE_TO_VALUE[key]
        if low in _VALUE_RANGE_TO_PERF or low in (
            "30", "90", "180", "365", "all", "ytd",
        ):
            return low
        return "180"
    if low in _VALUE_RANGE_TO_PERF:
        return _VALUE_RANGE_TO_PERF[low]
    if key in _PERF_RANGE_TO_VALUE:
        return key
    return "ALL"


app.add_template_global(accounts_view_range)


_UNKNOWN_SCOPE_FLASH = (
    "That account isn't on your profile. "
    "Nothing is shown until you pick an account you own."
)


def _unknown_scope_result():
    """Fail closed on an explicit tenant the user does not own.

    Showing every account made a bad ``?tenant=`` look like "All". Flash
    once per request — pages resolve scope more than once.
    """
    try:
        if not getattr(g, "_ht_unknown_scope_flashed", False):
            flash(_UNKNOWN_SCOPE_FLASH, "warning")
            g._ht_unknown_scope_flashed = True
    except Exception:
        pass
    return []


def _tenant_ids_for_queries(display_ids):
    """SQL scope that does not change when the URL filters one account.

    Non-admin reads always use the full owned set so ``/accounts`` and
    ``/accounts?tenants=<one>`` share one warehouse cache entry. The page
    slices to ``display_ids`` in pandas. A filtered URL must not serve an
    older mart generation than the unfiltered URL. Admins keep the display
    scope in SQL — an unscoped admin read is the whole warehouse.
    """
    owned = _user_tenant_list()
    if owned is None:
        return display_ids
    return list(owned)


def _scope_filter_options(
    account_groups,
    selected_group_ids,
    selected_tenant_ids,
    account_choices,
):
    """Picker rows: groups stay complete; accounts narrow to selected groups.

    Selecting an account must NOT hide other groups — that traps the user
    after Groups → pick one account. Groups always lists every group.
    Accounts lists every account unless groups are applied, in which case
    only members (plus any already-selected tenant so a stale URL can be
    cleared). ``account_choices`` is ``[{tenant_id, label}, ...]``.
    """
    groups = list(account_groups or [])
    choices = list(account_choices or [])
    selected_set = set()
    for raw in selected_group_ids or []:
        try:
            selected_set.add(int(raw))
        except (TypeError, ValueError):
            continue
    selected_tid_set = set()
    for raw in selected_tenant_ids or []:
        tid = str(raw or "").strip()
        if tid:
            selected_tid_set.add(tid)

    if not selected_set:
        return groups, choices

    allowed_tids = set()
    for g in groups:
        try:
            gid = int(g.get("id"))
        except (TypeError, ValueError):
            continue
        if gid in selected_set:
            allowed_tids.update(g.get("tenant_ids") or [])
    visible_accounts = []
    seen = set()
    for c in choices:
        tid = str(c.get("tenant_id") or "").strip()
        if not tid or tid in seen:
            continue
        if tid in allowed_tids or tid in selected_tid_set:
            seen.add(tid)
            visible_accounts.append(c)
    return groups, visible_accounts


def _picker_tenant_ids(args, owned_rows, label_map):
    """Tenant ids the account picker has applied. Empty = all accounts."""
    owned_ids = set()
    for row in owned_rows or []:
        tid = (row.get("tenant_id") or "").strip()
        if tid:
            owned_ids.add(tid)
    if not owned_ids:
        owned_ids = set((label_map or {}).keys())

    tids = _requested_csv_values(args, "tenants")
    if tids:
        return [t for t in tids if t in owned_ids]

    tenant = ""
    try:
        tenant = _blank_query_text(args.get("tenant"))
    except Exception:
        tenant = ""
    if tenant and tenant in owned_ids:
        return [tenant]

    account = _requested_account(args)
    if not account:
        return []
    want = _norm_account_label(account).lower()
    label_map = label_map or {}
    matched = []
    seen = set()
    for row in owned_rows or []:
        tid = (row.get("tenant_id") or "").strip()
        if not tid or tid in seen:
            continue
        labels = (
            row.get("display_nickname"),
            row.get("account_name"),
            label_map.get(tid),
        )
        if any(
            lab and _norm_account_label(lab).lower() == want
            for lab in labels
        ):
            seen.add(tid)
            matched.append(tid)
    return matched


def _deny_hidden_admin_tenants(tenant_ids):
    """404 when an admin URL names a private-from-admin tenant.

    The demo tenant and the viewer's own accounts are not in the hidden
    set, so those URLs still resolve. When the list cannot be loaded,
    any tenant that is not the admin's own or the demo tenant 404s.
    An empty exclusion set from a failed lookup must not let the URL
    through.
    """
    from app.admin_privacy import (
        fail_closed_allow_tenant_ids,
        hidden_snapshot,
        note_privacy_list_unavailable,
    )

    requested = [tid for tid in (tenant_ids or []) if tid]
    snap = hidden_snapshot()
    if not snap["available"]:
        note_privacy_list_unavailable()
        allow = set(fail_closed_allow_tenant_ids())
        if any(tid not in allow for tid in requested):
            abort(404)
        return
    blocked = snap["tenant_ids"]
    if not blocked:
        return
    if any(tid in blocked for tid in requested):
        abort(404)


def _drop_hidden_admin_label_matches(matched):
    """Drop private tenants from an admin label match.

    A colliding display label can belong to a visible account and a
    private one. Keep the visible ids. When every match is private,
    404 instead of rendering that book. When the list cannot be loaded,
    keep only the admin's own tenants and the demo tenant.
    """
    from app.admin_privacy import (
        fail_closed_allow_tenant_ids,
        hidden_snapshot,
        note_privacy_list_unavailable,
    )

    if not matched:
        return matched
    snap = hidden_snapshot()
    if not snap["available"]:
        note_privacy_list_unavailable()
        allow = set(fail_closed_allow_tenant_ids())
        kept = [tid for tid in matched if tid in allow]
        if not kept:
            abort(404)
        return kept
    blocked = snap["tenant_ids"]
    if not blocked:
        return matched
    kept = [tid for tid in matched if tid not in blocked]
    if matched and not kept:
        abort(404)
    return kept


def _user_tenant_list():
    """Return tenant_ids the current user may read, or None for admin bypass."""
    if is_admin(current_user.username):
        return None
    return get_tenant_ids_for_user(current_user.id) or []


def _tenants_for_scope(selected_account=None):
    """Resolve tenant_ids for the current request scope.

    Resolution order:
      1. ``?tenant=<tenant_id>`` — direct, broker-stable addressing. A
         single physical account, even when its display label collides
         with siblings. Validated against the user's owned tenants
         (never let a URL widen tenancy); admin may address any tenant.
      2. ``?tenants=<tid>,<tid>`` — multi-account on/off toggle set (the
         Position Detail account toggles). A SUBSET of the user's owned
         tenants; validated the same way as ``?tenant=`` so a URL can
         never widen tenancy. Any tenant not owned is dropped. If every
         requested id is unowned, the scope is empty (and the page says
         so) — it does not silently become "all accounts".
      3. ``?account=<label>`` (legacy alias) — matches a base label OR a
         disambiguated label (e.g. "Schwab Account (\u2022\u20226342)").
         A bare colliding base label still selects all matching tenants
         for backward compatibility. An unknown label still falls back
         to all owned accounts.
      4. No selection → admin: ``None`` (no SQL filter, except paper and
         private-from-admin tenants dropped in ``tenant_sql_and``);
         user: all owned. If the private-from-admin list cannot be
         loaded, the admin scope is that admin's own tenants plus the
         demo tenant, never ``None``.

    An explicit ``?tenant=`` / ``?tenants=`` that matches nothing the
    user owns is empty, not the full book. An admin who names a
    private-from-admin tenant gets 404. The demo tenant and the
    admin's own accounts are never in that private set.

    Alpaca Paper stays out of the default book (no selection, or an
    unknown ``?account=`` label that falls back to every account). Naming
    the paper tenant with ``?tenant=``, ``?tenants=`` (including a mix of
    real and paper), or a matched ``?account=`` label keeps it.

    ``?groups=<id>,<id>`` is an additive label filter (union of members)
    applied after the account/tenant resolution above. Unknown group ids
    are ignored; a valid group with no members scopes to an empty list
    (fail-closed). Membership is always intersected with owned tenants.
    """
    from app.db import fetch_all

    admin = is_admin(current_user.username)
    selected = _blank_query_text(selected_account)

    uid = getattr(current_user, "id", None)

    # 1. Direct tenant addressing (?tenant=) wins over label matching.
    try:
        requested_tenant = _blank_query_text(request.args.get("tenant"))
    except Exception:
        requested_tenant = ""
    if requested_tenant:
        if admin:
            _deny_hidden_admin_tenants([requested_tenant])
            return _apply_group_scope([requested_tenant], uid, keep_paper=True)
        owned = [
            row["tenant_id"]
            for row in (get_broker_tenants_for_user(current_user.id) or [])
        ]
        if requested_tenant in owned:
            return _apply_group_scope([requested_tenant], uid, keep_paper=True)
        return _unknown_scope_result()

    # 1b. Multi-tenant addressing (?tenants=) — account on/off toggles
    #     and the account-filter multi-select. Encodes "show these
    #     accounts, hide the rest". Same never-widen validation as
    #     ?tenant=; intersect with owned for non-admins.
    requested = _requested_csv_values(None, "tenants")
    if requested:
        if admin:
            unique = list(dict.fromkeys(requested))
            _deny_hidden_admin_tenants(unique)
            return _apply_group_scope(unique, uid, keep_paper=True)
        owned = [
            row["tenant_id"]
            for row in (get_broker_tenants_for_user(current_user.id) or [])
        ]
        allowed = [t for t in requested if t in owned]
        if allowed:
            return _apply_group_scope(
                list(dict.fromkeys(allowed)), uid, keep_paper=True,
            )
        return _unknown_scope_result()

    if admin and not selected:
        from app.admin_privacy import (
            fail_closed_allow_tenant_ids,
            hidden_snapshot,
            note_privacy_list_unavailable,
        )

        snap = hidden_snapshot()
        if not snap["available"]:
            # None means "every tenant" downstream. During an outage that
            # would show the private books. Hand back an explicit allow-list
            # instead: this admin's accounts and the demo tenant.
            note_privacy_list_unavailable()
            return _apply_group_scope(fail_closed_allow_tenant_ids(), uid)
        return _apply_group_scope(None, uid)

    def _match_label(row, want_lower: str) -> bool:
        for label in (row.get("display_nickname"), row.get("account_name")):
            if label and _norm_account_label(label).lower() == want_lower:
                return True
        return False

    if admin:
        want = _norm_account_label(selected).lower()
        rows = fetch_all(
            "SELECT tenant_id, account_name, account_mask, broker_uuid, "
            "display_nickname FROM broker_tenants"
        )
        # Admin matches raw labels across all users (existing behavior);
        # to target one colliding account admin should use ?tenant=.
        matched = [
            row["tenant_id"]
            for row in rows
            if _match_label(row, want)
        ]
        matched = _drop_hidden_admin_label_matches(matched)
        return _apply_group_scope(sorted(set(matched)), uid, keep_paper=True)

    tenants = get_broker_tenants_for_user(current_user.id) or []
    all_ids = [row["tenant_id"] for row in tenants]
    if not selected:
        return _apply_group_scope(all_ids, uid)

    want = _norm_account_label(selected).lower()
    label_map = _disambiguated_tenant_labels(tenants)
    matched = []
    for row in tenants:
        tid = row.get("tenant_id")
        if _match_label(row, want):
            matched.append(tid)
            continue
        dis = label_map.get(tid)
        if dis and _norm_account_label(dis).lower() == want:
            matched.append(tid)
    base = matched if matched else all_ids
    # An unknown label falls back to the whole book and still drops paper.
    # A label that actually matched keeps paper when that match is paper.
    return _apply_group_scope(base, uid, keep_paper=bool(matched))


def _apply_group_scope(base_ids, user_id, *, keep_paper=False):
    """Intersect resolved tenant ids with the union of selected groups.

    No ``?groups=`` (or only unknown ids) → ``base_ids`` unchanged.
    Admin unscoped (``base_ids is None``) becomes the group union so a
    group filter never widens past the operator's own memberships.
    ``keep_paper`` is set only when the URL named the account. The
    default book still drops Alpaca Paper.
    """
    group_ids = _requested_group_ids()
    if not group_ids:
        return _real_book_scope(base_ids, user_id, keep_paper=keep_paper)
    from app.models import tenant_ids_for_groups

    matched, group_tids = tenant_ids_for_groups(user_id, group_ids)
    if not matched:
        return _real_book_scope(base_ids, user_id, keep_paper=keep_paper)
    allowed = set(group_tids)
    if base_ids is None:
        resolved = list(dict.fromkeys(group_tids))
    else:
        resolved = [t for t in base_ids if t in allowed]
    return _real_book_scope(resolved, user_id, keep_paper=keep_paper)


def _real_book_scope(ids, user_id, *, keep_paper=False):
    """Keep paper out of a mixed or all-accounts book. Paper-only stays.

    ``keep_paper`` leaves an explicit selection alone, including a mix of
    real and paper tenants. Admin unscoped (``None``) stays ``None``
    here. ``tenant_sql_and(None)`` and ``filter_df_by_tenant_ids(..., None)``
    drop known paper tenants on that path. A DB miss leaves the ids alone
    so a Postgres hiccup cannot blank every page.
    """
    if keep_paper or ids is None or not user_id:
        return ids
    try:
        rows = get_broker_tenants_for_user(user_id) or []
    except Exception:
        return ids
    from app.paper_accounts import drop_paper_from_mixed_book

    by_id = {row.get("tenant_id"): row for row in rows if row.get("tenant_id")}
    return drop_paper_from_mixed_book(ids, by_id)


def _user_account_list():
    """Return display account names for the account picker, or None for admin.

    Names come from ``broker_tenants`` (SnapTrade sync), not legacy
    ``schwab_connections``. Warehouse isolation uses ``tenant_id`` via
    ``_tenants_for_scope`` / ``_tenant_sql_and``; this list is UI-only.
    """
    if is_admin(current_user.username):
        return None
    rows = get_broker_tenants_for_user(current_user.id) or []
    # Disambiguate colliding base labels (e.g. several "Schwab Account"s)
    # so each physical account is independently selectable in the picker.
    label_map = _disambiguated_tenant_labels(rows)
    names = sorted(set(label_map.values()))
    return names


# v2 tenant helpers are imported from ``app.tenant_scope`` (top of file).
# Legacy ``_account_sql_*`` / Stage 3 ``broker_account_id`` helpers were
# removed — see docs/archive/BROKER_ACCOUNT_ID_MIGRATION.md.



# ------------------------------------------------------------------
# User-id-aware tenancy helpers — see docs/USER_ID_TENANCY.md.
#
# These are the security boundary going forward. The legacy
# ``_account_sql_*`` and ``_filter_df_by_accounts`` helpers above filter
# only by ``account`` (a free-form label) — and that string can collide
# across users. Two users with ``account_name = 'investment1'`` would
# each see the other's rows on every page. The cross-tenant guard in
# ``_user_account_list`` hides the conflict at request time, but the
# correct fix is to scope every BigQuery read by the row owner's
# ``user_id`` (Postgres ``users.id``), which is now stamped onto every
# user-tied row through the dbt pipeline.
#
# Stage 0 / 1 leniency: legacy rows in BigQuery still have
# ``user_id IS NULL`` until the operator runs
# ``scripts/backfill_seed_user_ids.py``. The helpers below admit
# ``user_id IS NULL`` rows whose ``account`` matches the user's allowed
# list so the app keeps working during the backfill window. Stage 4
# drops the NULL leg once every seed cell is populated.
# ------------------------------------------------------------------


def _qualified_user_col(col, user_col):
    """If ``col`` is qualified (e.g. ``sc.account``) and ``user_col`` is
    the bare default ``user_id``, prefix ``user_col`` with the same alias
    so the predicate isn't ambiguous in JOINs. Callers can still pass an
    explicit ``user_col`` to override.
    """
    if user_col != "user_id":
        return user_col
    if "." not in col:
        return user_col
    alias = col.rsplit(".", 1)[0]
    return f"{alias}.user_id"


def _user_scoped_filter(user_id, accounts, *, col="account", user_col="user_id"):
    """Return a ``WHERE``-prefixed clause that scopes a BQ read to a tenant.

    Tenant = ``(user_id, account_name)``. ``account_name`` alone is not
    a security boundary — see ``docs/USER_ID_TENANCY.md``.

    Args:
        user_id: ``int`` Postgres ``users.id`` of the current user.
            ``None`` means admin (no user_id predicate).
        accounts: list of account labels the user is allowed to see, or
            ``None`` for admin (no account predicate).
        col: BQ column for ``account``. Defaults to ``account``.
        user_col: BQ column for ``user_id``. Defaults to the alias of
            ``col`` (``sc.user_id`` when ``col="sc.account"``).

    Returns ``""`` when both filters are skipped (admin), else a string
    starting with ``WHERE``.
    """
    from app.demo_guard import numeric_user_id

    user_col = _qualified_user_col(col, user_col)
    parts = []
    if user_id is not None:
        # OR (user_id IS NULL) is the Stage 0/1 leniency leg — drops in
        # Stage 4 once all legacy rows are backfilled.
        # A demo session id is not a users.id. Fail closed rather than
        # interpolating it or dropping the predicate.
        uid = numeric_user_id(user_id)
        if uid is None:
            parts.append("1 = 0")
        else:
            parts.append(f"({user_col} = {uid} OR {user_col} IS NULL)")
    if accounts is None:
        pass
    elif not accounts:
        parts.append("1 = 0")
    else:
        quoted = ", ".join(
            f"'{a.replace(chr(39), chr(39) + chr(39))}'" for a in accounts
        )
        expr = f"TRIM(CAST({col} AS STRING))"
        parts.append(f"{expr} IN ({quoted})")
    if not parts:
        return ""
    return "WHERE " + " AND ".join(parts)


def _user_scoped_and(user_id, accounts, *, col="account", user_col="user_id"):
    """Same shape as ``_user_scoped_filter`` but as an ``AND`` clause for
    joining onto an existing ``WHERE``. Returns ``""`` when both filters
    are skipped.
    """
    from app.demo_guard import numeric_user_id

    user_col = _qualified_user_col(col, user_col)
    parts = []
    if user_id is not None:
        uid = numeric_user_id(user_id)
        if uid is None:
            parts.append("1 = 0")
        else:
            parts.append(f"({user_col} = {uid} OR {user_col} IS NULL)")
    if accounts is None:
        pass
    elif not accounts:
        parts.append("1 = 0")
    else:
        quoted = ", ".join(
            f"'{a.replace(chr(39), chr(39) + chr(39))}'" for a in accounts
        )
        expr = f"TRIM(CAST({col} AS STRING))"
        parts.append(f"{expr} IN ({quoted})")
    if not parts:
        return ""
    return "AND " + " AND ".join(parts)


def _filter_df_by_user(df, user_id, accounts, *, col="account", user_col="user_id"):
    """DataFrame analogue of ``_user_scoped_filter``.

    Drops rows whose ``user_col`` is a populated id different from
    ``user_id``. Rows with ``user_col`` NULL are kept *only* when their
    ``col`` matches one of ``accounts`` (Stage 0/1 leniency for legacy
    rows in BigQuery that haven't been backfilled yet). Admin
    (``user_id is None``) bypasses the user check.
    """
    if df is None:
        return df
    if df.empty:
        return df
    if user_id is None and accounts is None:
        return df

    out = df

    if user_id is not None:
        from app.demo_guard import numeric_user_id
        target = numeric_user_id(user_id)
        if target is None:
            return out.iloc[0:0]
    if user_id is not None and user_col in out.columns:

        def _norm_uid(v):
            if v is None:
                return None
            if isinstance(v, float) and pd.isna(v):
                return None
            try:
                return int(v)
            except (TypeError, ValueError):
                s = str(v).strip()
                if not s:
                    return None
                try:
                    return int(float(s))
                except (TypeError, ValueError):
                    return None

        norm = out[user_col].map(_norm_uid)
        # Keep rows where user_id matches, OR where user_id is NULL AND
        # the row's account is in the user's allowed list (legacy lenience).
        match_user = norm == target
        if accounts is None:
            keep_null = norm.isna()
        else:
            want = {
                str(a).strip()
                for a in accounts
                if a is not None and str(a).strip() != ""
            }
            if col in out.columns:
                acc_str = out[col].map(
                    lambda v: None
                    if v is None or (isinstance(v, float) and pd.isna(v))
                    else str(v).strip()
                )
                keep_null = norm.isna() & acc_str.isin(want)
            else:
                keep_null = norm.isna()
        out = out[match_user | keep_null]

    if accounts is not None and col in out.columns:
        if not accounts:
            return out.iloc[0:0]
        want = {
            str(a).strip()
            for a in accounts
            if a is not None and str(a).strip() != ""
        }

        def _norm_acc(v):
            if v is None or (isinstance(v, float) and pd.isna(v)):
                return None
            return str(v).strip()

        m = out[col].map(_norm_acc).isin(want)
        out = out[m]

    return out


def _df_normalize_account_column(df):
    """BigQuery to_dataframe() sometimes returns Account; app filters on account."""
    if df is None or df.empty:
        return df
    if "Account" in df.columns and "account" not in df.columns:
        return df.rename(columns={"Account": "account"})
    return df


def _legs_df_to_sessions_list(legs_df):
    """Reshape int_position_legs rows into the legacy ``sessions_list`` dict
    shape that the position_detail template and downstream helpers consume.

    Maintains the historic key contract:
      - ``session_id`` ← ``leg_id``       (positive for equity sessions,
                                           negative for options-only legs)
      - ``display_leg`` ← ``display_leg_num`` (chronological 1..N)
      - ``last_trade_date`` ← ``last_activity_date`` (string YYYY-MM-DD)
      - ``options_pnl`` ← ``closed_options_pnl + open_options_pnl``
      - ``tenant_id`` / ``account`` ← carried through so legs can be
        grouped by account when a symbol is traded across several
        accounts (leg_id / display_leg_num restart per tenant, so the
        template groups + labels pills by ``account_display``).

    Replaces ~150 lines of stateful Python (orphan-grouping, gap-id
    assignment, P&L overlap re-aggregation) — the dbt mart owns all of
    that now. Returns ``[]`` for an empty / None DataFrame.
    """
    if legs_df is None or legs_df.empty:
        return []

    df = legs_df.copy()
    for col in (
        "equity_pnl", "closed_options_pnl", "open_options_pnl",
        "combined_pnl", "max_quantity_held",
    ):
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)
    for col in (
        "options_count", "open_options_count", "num_trades",
        "leg_id", "display_leg_num", "days_held",
    ):
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0).astype(int)

    if "display_leg_num" in df.columns:
        df = df.sort_values("display_leg_num")

    out = []
    for _, r in df.iterrows():
        od = r.get("open_date")
        ld = r.get("last_activity_date")
        equity_pnl = round(float(r.get("equity_pnl") or 0), 2)
        options_pnl = round(
            float(r.get("closed_options_pnl") or 0) + float(r.get("open_options_pnl") or 0),
            2,
        )
        combined = round(
            float(r.get("combined_pnl") or (equity_pnl + options_pnl)), 2
        )
        out.append({
            "session_id": int(r["leg_id"]),
            "display_leg": int(r["display_leg_num"]),
            "tenant_id": str(r.get("tenant_id") or ""),
            "account": str(r.get("account") or ""),
            "status": str(r.get("status") or "Closed"),
            "open_date": str(od) if od is not None and not pd.isna(od) else "",
            "last_trade_date": str(ld) if ld is not None and not pd.isna(ld) else "",
            "equity_pnl": equity_pnl,
            "options_pnl": options_pnl,
            "options_count": int(r.get("options_count") or 0),
            "combined_pnl": combined,
            "total_pnl": combined,
            "days_held": int(r.get("days_held") or 0),
            "max_quantity_held": float(r.get("max_quantity_held") or 0),
            "num_trades": int(r.get("num_trades") or 0),
            "options_only": bool(r.get("options_only") or False),
            "open_options_count": int(r.get("open_options_count") or 0),
        })
    return out


def _norm_tag_date(v):
    """Coerce a date/datetime/str/Timestamp to a plain ``date`` (or None).

    Used by the position-leg tag matcher — Postgres hands back ``leg_open_date``
    as a ``datetime.date``, while the warehouse leg dates arrive as
    ``YYYY-MM-DD`` strings.
    """
    if v is None or v == "":
        return None
    try:
        if isinstance(v, datetime):
            return v.date()
        if isinstance(v, date):
            return v
        ts = pd.to_datetime(v, errors="coerce")
        if ts is None or pd.isna(ts):
            return None
        return ts.date()
    except Exception:
        return None


def _tags_for_leg_range(tag_rows, tenant_id, open_date, last_date, symbol=None):
    """Sorted distinct tags whose stored ``leg_open_date`` falls within a leg's
    ``[open_date, last_date]`` for the SAME tenant (and symbol, when given).

    Date-containment (not leg_id equality) is deliberate: a stored tag is
    anchored on the leg's open_date at tag time, and matches back to whatever
    current leg now spans that date. This survives dbt re-chaptering,
    ``display_leg_num`` renumbering, and leg merges (a merged leg's range still
    contains the old open_date). Chapters never overlap, so an anchor date lands
    in at most one leg.

    ``symbol`` MUST be passed whenever ``tag_rows`` can span multiple symbols
    (e.g. ``get_all_leg_tags_for_user``). A tag is stored as
    (tenant_id, symbol, leg_open_date); matching on tenant + date alone lets a
    DIFFERENT symbol's leg whose window happens to contain the anchor date
    steal the tag (real case: an open BP Covered Call spanning 2026-08-03
    cross-matched an ASTS tag anchored on 2026-08-03, so the /positions tag
    filter and /accounts Tag Breakdown attributed BP's P&L to the ASTS tag).
    Position Detail passes already-symbol-scoped rows so it may omit it.
    """
    if not tag_rows:
        return []
    lo = _norm_tag_date(open_date)
    hi = _norm_tag_date(last_date) or lo
    tid = str(tenant_id or "")
    sym = str(symbol or "").upper() if symbol is not None else None
    out = set()
    for r in tag_rows:
        if str(r.get("tenant_id") or "") != tid:
            continue
        if sym is not None and str(r.get("symbol") or "").upper() != sym:
            continue
        anchor = _norm_tag_date(r.get("leg_open_date"))
        if anchor is None:
            continue
        if lo is not None and anchor < lo:
            continue
        if hi is not None and anchor > hi:
            continue
        t = r.get("tag")
        if t:
            out.add(t)
    return sorted(out)


def _resolve_position_leg_filter(sessions_list, leg_param):
    """Resolve legacy ``?leg=`` ids without mixing account-local leg numbers.

    Leg ids restart for every tenant.  The downstream position-detail filter is
    date-range based, so it cannot safely apply a bare leg id while more than
    one tenant is in scope: ``leg=1`` would otherwise select every account's
    first leg and spill each date range across all scoped accounts.  The UI
    narrows to one tenant before setting ``leg``; old/bookmarked ambiguous URLs
    are therefore treated as the unfiltered position view.
    """
    all_leg_ids = [s["session_id"] for s in sessions_list]
    raw = str(leg_param or "").strip()
    if not raw:
        return "", all_leg_ids

    tenant_ids = {
        str(s.get("tenant_id") or "")
        for s in sessions_list
    }
    if len(tenant_ids) > 1:
        return "", all_leg_ids

    valid_leg_ids = set(all_leg_ids)
    selected_legs = []
    for value in raw.split(","):
        try:
            leg_id = int(value.strip())
        except ValueError:
            continue
        if leg_id in valid_leg_ids and leg_id not in selected_legs:
            selected_legs.append(leg_id)
    if not selected_legs:
        return "", all_leg_ids
    selected_legs.sort()
    return ",".join(str(leg_id) for leg_id in selected_legs), selected_legs


def _parse_date(value):
    """Return a date object if value is a valid YYYY-MM-DD string, else None."""
    if not value:
        return None
    try:
        return datetime.strptime(value, "%Y-%m-%d").date()
    except ValueError:
        return None




@app.errorhandler(RequestEntityTooLarge)
def request_entity_too_large(_e):
    """CSV uploads exceed MAX_CONTENT_LENGTH (see config MAX_UPLOAD_MB)."""
    flash(
        "Upload too large. Try a shorter date range in your export, or raise MAX_UPLOAD_MB.",
        "danger",
    )
    if current_user.is_authenticated:
        return redirect(url_for("upload"))
    return redirect(url_for("index"))


# ----------------------------------------------------------------------
# Extracted page modules (routes.py refactor, Aug 2026).
#
# Importing them here (a) registers their routes exactly as before and
# (b) re-exports names that tests and older callers import from
# app.routes. This import MUST stay at the bottom of the file: the page
# modules import shared helpers from app.routes, which only works once
# everything above this line is defined.
# ----------------------------------------------------------------------
from app.position_detail import (  # noqa: E402,F401
    POSITION_ACCOUNTS_QUERY,
    POSITION_CLOSED_EQUITY_QUERY,
    POSITION_CLOSED_LEGS_QUERY,
    POSITION_CURRENT_QUERY,
    POSITION_DIVIDENDS_QUERY,
    POSITION_EARNINGS_QUERY,
    POSITION_LEGS_QUERY,
    POSITION_MATRIX_QUERY,
    POSITION_SUMMARY_QUERY,
    POSITION_TRADES_QUERY,
    SYMBOL_TABS_QUERY,
    _compute_breakdown_by_type,
    _equity_raw_trades_for_partial_close_outcome,
    _fetch_closed_option_legs_from_classification,
    _fetch_int_strategy_classification_by_symbol,
    _merge_position_strategy_breakdown,
    _realized_pnl_from_closed_frames,
    _rollup_int_strategy_to_summary_shape,
    _supplement_summary_with_rolled,
    _synthetic_open_strategy_from_current,
    add_position_tag,
    position_detail,
    remove_position_tag,
)
# accounts_page must come before positions_page: positions_page imports
# ACCOUNT_LEGS_QUERY via app.routes, which is only bound once this line runs.
from app.accounts_page import (  # noqa: E402,F401
    ACCOUNT_BALANCES_QUERY,
    ACCOUNT_LEGS_QUERY,
    ACCOUNT_POSITIONS_SUMMARY_QUERY,
    ACCOUNTS_RANGE_DAYS,
    ACCOUNTS_VALID_RANGES,
    STRATEGY_CLASSIFICATION_QUERY,
    _accounts_attribution_query,
    _accounts_range_start,
    _accounts_scope_query,
    _build_account_breakdowns,
    _build_strategy_time_chart,
    _build_tag_breakdown,
    _validate_accounts_financial_frames,
    accounts,
    accounts_breakdown_fragment,
)
from app.positions_page import (  # noqa: E402,F401
    DATE_FILTERED_QUERY,
    DEFAULT_QUERY,
    ERROR_DEFAULTS,
    POSITIONS_TAG_STRAT_QUERY,
    _tag_scoped_positions_df,
    positions,
)
from app.sectors_page import (  # noqa: E402,F401
    SECTORS_QUERY,
    industries_legacy,
    sectors,
)
from app.strategy_fit import (  # noqa: E402,F401
    render_strategy_fit_view,
    DIM_FIXED_COL_ORDER,
    DIM_META,
    STRATEGY_FIT_OPTIONS_QUERY,
    STRATEGY_FIT_QUERY,
    _build_strategy_fit_matrix,
    _strategy_fit_insight_context,
    _strategy_fit_render_payload,
    strategy_fit,
)
from app.earnings_page import (  # noqa: E402,F401
    EARNINGS_WATCH_HELD_QUERY,
    EARNINGS_WATCH_MOVERS_PER_SECTOR,
    EARNINGS_WATCH_MOVERS_QUERY,
    EARNINGS_WATCH_UPCOMING_QUERY,
    earnings_watch,
)
from app.symbols_page import (  # noqa: E402,F401
    CURRENT_POSITIONS_QUERY,
    TRADES_QUERY,
    symbols_detail,
)
