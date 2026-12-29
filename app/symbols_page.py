"""Shared per-symbol queries + the Cmd+K nav API.

The Daily P&L page (/symbols, endpoint `symbols_detail`) was retired in the
Aug 2026 surface audit — Position Detail answers everything it did, one
symbol at a time, with the tab strip for flipping between symbols. The URL
301s to /positions so bookmarks keep working.

What survives here:
- TRADES_QUERY / CURRENT_POSITIONS_QUERY — consumed by /accounts
  (app/accounts_page.py imports them).
- NAV_SYMBOLS_QUERY + /api/nav/symbols — backs the Cmd+K quick-switcher
  (app/static/js/nav.js).
"""

from flask import jsonify, redirect, request, url_for
from flask_login import login_required

from app import app
from app.bigquery_client import get_bigquery_client
from app.query_cache import cached_query_df
from app.tenant_scope import tenant_sql_and as _tenant_sql_and
from app.routes import _tenants_for_scope


TRADES_QUERY = """
    SELECT
        account,
        tenant_id,
        underlying_symbol AS symbol,
        trade_date,
        action,
        action_raw,
        trade_symbol,
        instrument_type,
        description,
        quantity,
        price,
        fees,
        amount
    FROM `ccwj-dbt.analytics.stg_history`
    WHERE underlying_symbol IS NOT NULL
      AND trade_date IS NOT NULL
      {tenant_filter}
    ORDER BY underlying_symbol, trade_date
"""

CURRENT_POSITIONS_QUERY = """
    SELECT
        account,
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
        unrealized_pnl_pct
    FROM `ccwj-dbt.analytics.int_enriched_current`
    WHERE 1=1 {tenant_filter}
"""


@app.route("/symbols")
@login_required
def symbols_detail():
    """Legacy Daily P&L page — permanently moved to /positions."""
    account = request.args.get("account", "")
    return redirect(url_for("positions", account=account or None), code=301)


NAV_SYMBOLS_QUERY = """
SELECT
    symbol,
    MAX(CASE WHEN status = 'Open' THEN 1 ELSE 0 END) AS has_open,
    ANY_VALUE(company_name) AS company_name
FROM `ccwj-dbt.analytics.positions_summary`
WHERE symbol IS NOT NULL AND symbol != ''
  {tenant_filter}
GROUP BY symbol
ORDER BY has_open DESC, symbol
"""


@app.route("/api/nav/symbols")
@login_required
def api_nav_symbols():
    """Symbols the current user can open in Position Detail, for the
    Cmd+K quick-switcher. Open positions first, then closed. Cached via
    the shared query cache (10 min L1 / flushed-on-rebuild L2), so the
    palette costs ~nothing after the first open."""
    tenant_ids = _tenants_for_scope(request.args.get("account", ""))
    tenant_filter = _tenant_sql_and(tenant_ids)
    accounts = _nav_account_entries()
    try:
        client = get_bigquery_client()
        df = cached_query_df(client, NAV_SYMBOLS_QUERY.format(tenant_filter=tenant_filter))
    except Exception as exc:
        app.logger.warning("nav symbols query failed: %s", exc)
        return jsonify({"symbols": [], "accounts": accounts})
    out = []
    for _, r in df.iterrows():
        sym = str(r.get("symbol") or "").strip()
        if sym:
            item = {"s": sym, "open": bool(int(r.get("has_open") or 0))}
            company = str(r.get("company_name") or "").strip()
            if company and company.lower() not in ("none", "nan"):
                item["n"] = company
            out.append(item)
    return jsonify({"symbols": out, "accounts": accounts})


def _nav_account_entries():
    """Nicknames for Cmd+K. One row per live SnapTrade account."""
    from urllib.parse import quote

    try:
        from app.linked_accounts import profile_account_rows
        from app.models import get_broker_tenants_for_user, get_snaptrade_accounts, is_admin
        from flask_login import current_user

        if is_admin(current_user.username):
            return []
        from app.account_scope import nickname_map

        tenant_rows = get_broker_tenants_for_user(current_user.id) or []
        # Same nickname-only labels as the header picker. Disambiguated
        # warehouse labels still carry masks and uuid tails.
        labels = nickname_map(tenant_rows)
        snap = get_snaptrade_accounts(current_user.id) or []
        entries = profile_account_rows(snap, tenant_rows, labels)
    except Exception as exc:
        app.logger.warning("nav account nicknames failed: %s", exc)
        return []
    out = []
    for entry in entries:
        label = str(entry.get("label") or "").strip()
        tid = str(entry.get("tenant_id") or "").strip()
        if label and tid:
            from app.privacy import shown_account
            out.append({
                "s": shown_account(label, tid),
                "href": "/accounts?tenant=" + quote(tid, safe=":"),
            })
    return out
