"""SnapTrade brokerage aggregator — connect, sync, multi-account.

SnapTrade unlocks ~20 brokers (Schwab, Fidelity, Vanguard, Robinhood,
IBKR, Tradier, etc.) through one integration. **All broker OAuth in v2
goes through SnapTrade** — there is no parallel native Schwab module.

We use SnapTrade's hosted Connection Portal and pull activities +
positions + balances via SnapTrade's REST API, then normalize to the same
raw seed tables (``trade_history`` / ``current_positions`` /
``account_balances`` in BigQuery ``analytics_raw``, via
``app/seed_store.py``) as manual upload. Exact UTC
``time_executed`` values from the orders feed are written beside
that flow to ``order_executions`` (``app/order_executions.py``)
and are not columns on ``trade_history``. Seed convergence stays at
``app.upload.merge_and_push_seeds`` so all the broker-sync-safety
invariants apply automatically.

Module structure mirrors ``app/schwab.py`` deliberately so callers,
templates, and tests can pattern-match between the two:

* ``snaptrade_connect``      — GET interstitial, POST /snaptrade/connect (start)
* ``snaptrade_callback``     — GET  /snaptrade/callback (return)
* ``snaptrade_accounts``     — GET  /snaptrade/accounts (multi-account UI)
* ``snaptrade_sync``         — POST /snaptrade/sync (per-account or sync_all)
* ``snaptrade_disconnect``   — POST /snaptrade/accounts/disconnect
* ``snaptrade_nickname``     — POST /snaptrade/accounts/nickname
* ``_sync_one_connection``   — orchestrates one account sync (parallel to Schwab)
* ``_sync_all_for_user``     — bulk sync, mirrors ``_schwab_sync_all_for_user``
* ``_bulk_sync_lookback_days`` — first-sync vs routine lookback picker
"""
from __future__ import annotations

import contextvars
import logging
import os
import threading
import time
from contextlib import contextmanager
from datetime import date, datetime, timedelta
from typing import Optional
from urllib.parse import quote

from flask import flash, redirect, render_template, request, session, url_for
from flask_login import current_user, login_required

from app import app
from app.models import (
    User,
    add_account_for_user,
    begin_snaptrade_snapshot_sync,
    clear_snaptrade_connection_broken,
    get_snaptrade_account,
    get_snaptrade_accounts,
    get_snaptrade_user,
    list_all_snaptrade_accounts,
    mark_snaptrade_connection_broken,
    mark_snaptrade_first_sync_completed,
    record_snaptrade_holdings_sync,
    record_snaptrade_account_identity,
    record_snaptrade_sync_attempt,
    record_snaptrade_sync_observation,
    remove_snaptrade_account,
    remove_snaptrade_user,
    save_snaptrade_user,
    set_snaptrade_brokerage_authorization_id,
    snaptrade_snapshot_generation_is_current,
    stamp_snaptrade_force_refresh_attempt,
    update_broker_tenant_display_nickname,
    update_snaptrade_account_nickname,
    upsert_snaptrade_account,
    get_broker_tenant,
    get_broker_tenants_for_user,
    get_or_create_broker_tenant,
    reactivate_snaptrade_tenant,
    clear_tenant_connection_broken,
    build_tenant_id,
    SNAPTRADE_BROKER_SLUG,
)
from app.snaptrade_normalize import (
    activities_to_history_df,
    balances_to_balance_df,
    merge_holdings_with_all_positions,
    orders_to_history_df,
    positions_to_current_df,
    recent_option_fee_rates,
    symbols_already_in_cash,
)
from app.utils import demo_block_writes, safe_internal_next
from app.plan import plan_block_writes

_log = logging.getLogger(__name__)


class _SnapTradeTenantIdentityConflict(ValueError):
    """A recreated account cannot safely be mapped to one retained tenant."""


def _matching_retained_tenant(
    rows,
    *,
    institution_account_id=None,
    account_mask=None,
    broker_label=None,
    account_name=None,
    claimed_tenant_ids=None,
    allow_account_identity_match=True,
):
    """Select one retained tenant without guessing across colliding accounts."""
    rows = [
        row for row in (rows or [])
        if (row.get("broker_slug") or "").strip().lower() == SNAPTRADE_BROKER_SLUG
    ]
    claimed = {str(t) for t in (claimed_tenant_ids or []) if t}
    institution_id = (institution_account_id or "").strip()
    if institution_id:
        stable = [
            row for row in rows
            if (row.get("institution_account_id") or "").strip() == institution_id
        ]
        if len(stable) == 1:
            if str(stable[0].get("tenant_id") or "") in claimed:
                raise _SnapTradeTenantIdentityConflict(
                    "another current account already claims this institution account"
                )
            return stable[0]
        if len(stable) > 1:
            raise _SnapTradeTenantIdentityConflict(
                "multiple tenants share the same institution account id"
            )

    reconnectable = [
        row for row in rows
        if (row.get("connection_status") or "").strip().lower() == "disconnected"
        or str(row.get("tenant_id") or "") not in claimed
    ]
    if institution_id:
        reconnectable = [
            row for row in reconnectable
            if not (row.get("institution_account_id") or "").strip()
        ]
    mask = (account_mask or "").strip()
    broker = (broker_label or "").strip().casefold()
    if allow_account_identity_match and mask and broker:
        exact = [
            row for row in reconnectable
            if (row.get("account_mask") or "").strip() == mask
            and (row.get("broker_label") or "").strip().casefold() == broker
        ]
        if len(exact) == 1:
            return exact[0]
        if len(exact) > 1:
            raise _SnapTradeTenantIdentityConflict(
                "multiple disconnected tenants share this broker account identity"
            )

    # Older retained rows may predate account-mask persistence. An exact
    # masked display label signals a likely match but is not strong enough to
    # merge automatically; fail closed instead of creating a second readable
    # warehouse partition. Generic labels are included for the same reason.
    label = (account_name or "").strip()
    if label and any(
        (row.get("account_name") or "").strip() == label for row in reconnectable
    ):
        raise _SnapTradeTenantIdentityConflict(
            "a retained tenant has the same account label but no stable identity"
        )
    return None


def _ensure_snaptrade_tenant_id(
    user_id, snaptrade_account_id, account_name, *,
    snaptrade_connection_id=None,
    institution_account_id=None,
    account_mask=None,
    broker_label=None,
    preferred_tenant_id=None,
    allow_disconnected_match=False,
    claimed_tenant_ids=None,
    allow_account_identity_match=True,
):
    """Resolve (and persist) the v2 ``tenant_id`` for a SnapTrade account.

    ``snaptrade_account_id`` is SnapTrade's per-account UUID — stable
    only for the life of the broker connection. Deleted/re-added connections
    receive a new UUID, so a persisted or safely matched canonical tenant may
    intentionally differ from ``snaptrade:<current uuid>``.

    Idempotent: calls ``get_or_create_broker_tenant`` which upserts
    ``broker_tenants``. See ``docs/V2_TENANT_KEY_DESIGN.md``.
    """
    ext_id = (snaptrade_account_id or "").strip()
    if not ext_id:
        raise ValueError("SnapTrade account row has no snaptrade_account_id")
    label = (account_name or "SnapTrade Account").strip() or "SnapTrade Account"
    preferred = (preferred_tenant_id or "").strip()
    direct_tenant_id = build_tenant_id(SNAPTRADE_BROKER_SLUG, ext_id)
    from app.demo_guard import numeric_user_id
    uid = numeric_user_id(user_id)
    if uid is None:
        raise ValueError("user_id is required")
    if preferred:
        row = get_broker_tenant(preferred)
        if not row or int(row["user_id"]) != uid:
            raise ValueError("stored SnapTrade tenant mapping is missing or not owned")
        return reactivate_snaptrade_tenant(
            user_id, preferred,
            account_name=label,
            account_mask=account_mask,
            broker_label=broker_label,
            institution_account_id=institution_account_id,
            snaptrade_connection_id=snaptrade_connection_id,
        )

    direct = get_broker_tenant(direct_tenant_id)
    if direct:
        if int(direct["user_id"]) != uid:
            raise ValueError("SnapTrade account tenant is owned by another user")
        return reactivate_snaptrade_tenant(
            user_id, direct_tenant_id,
            account_name=label,
            account_mask=account_mask,
            broker_label=broker_label,
            institution_account_id=institution_account_id,
            snaptrade_connection_id=snaptrade_connection_id,
        )

    if allow_disconnected_match:
        match = _matching_retained_tenant(
            get_broker_tenants_for_user(user_id, include_inactive=True),
            institution_account_id=institution_account_id,
            account_mask=account_mask,
            broker_label=broker_label,
            account_name=label,
            claimed_tenant_ids=claimed_tenant_ids,
            allow_account_identity_match=allow_account_identity_match,
        )
        if match:
            return reactivate_snaptrade_tenant(
                user_id, match["tenant_id"],
                account_name=label,
                account_mask=account_mask,
                broker_label=broker_label,
                institution_account_id=institution_account_id,
                snaptrade_connection_id=snaptrade_connection_id,
            )

    tenant_id = get_or_create_broker_tenant(
        user_id=user_id,
        broker_slug=SNAPTRADE_BROKER_SLUG,
        broker_uuid=ext_id,
        account_name=label,
        account_mask=account_mask,
        broker_label=broker_label,
        institution_account_id=institution_account_id,
        snaptrade_connection_id=snaptrade_connection_id,
    )
    clear_tenant_connection_broken(tenant_id)
    return tenant_id

# Full-history cap for first sync UX. Per-broker depth varies — we ask
# for the full window and let SnapTrade clamp to what the broker carries.
SYNC_FULL_HISTORY_LOOKBACK_DAYS = 1825
SNAPTRADE_FULL_HISTORY_LOOKBACK_DAYS = SYNC_FULL_HISTORY_LOOKBACK_DAYS


def _routine_lookback_days() -> int:
    """Calendar days of transactions to request each routine sync."""
    raw = (
        os.environ.get("SNAPTRADE_SYNC_TRANSACTION_DAYS")
        or os.environ.get("SCHWAB_SYNC_TRANSACTION_DAYS")
        or "60"
    ).strip() or "60"
    try:
        days = int(raw)
    except ValueError:
        days = 60
    return max(1, min(days, SYNC_FULL_HISTORY_LOOKBACK_DAYS))


def _bulk_sync_lookback_days(first_done, *, force_full_history, routine_days, full_days):
    """Pick the per-row lookback for bulk sync loops."""
    if force_full_history or not first_done:
        return full_days
    return routine_days


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

def _snaptrade_config() -> Optional[tuple[str, str, str]]:
    """Return ``(client_id, consumer_key, redirect_uri)`` or None when
    the SnapTrade integration is not configured. Mirrors the
    ``_schwab_config`` shape so the Connect button / callback gate the
    same way."""
    client_id = os.environ.get("SNAPTRADE_CLIENT_ID", "").strip()
    consumer_key = os.environ.get("SNAPTRADE_CONSUMER_KEY", "").strip()
    redirect_uri = os.environ.get("SNAPTRADE_REDIRECT_URI", "").strip()
    if not client_id or not consumer_key:
        return None
    return client_id, consumer_key, redirect_uri


def snaptrade_enabled() -> bool:
    """Helper used by templates to decide whether to show the Connect
    button at all. Returns True iff env is configured AND the SnapTrade
    SDK is importable. Lazy import keeps the package optional during
    tests / dev shells where the dependency isn't installed yet."""
    if not _snaptrade_config():
        return False
    try:
        import snaptrade_client  # noqa: F401
        return True
    except ImportError:
        return False


# Per HTTP call, not per sync. urllib3 treats timeout=None as "wait
# forever", and the SDK's request() default is None — a stalled broker
# call then holds a gunicorn worker until the worker kill. A single
# number is both the connect and the read budget. Three seconds is the
# cap for page loads (quotes, practice polls) so one slow broker cannot
# pin a worker for the whole site.
_SNAPTRADE_HTTP_TIMEOUT = 3
# Sync reads a multi-year activities archive. The page-load cap above
# aborts that pull (urllib3 then retries, and Sync now dies around 27s
# with no SnapTrade status). Sync uses this longer budget instead.
_SNAPTRADE_SYNC_HTTP_TIMEOUT = int(
    os.environ.get("SNAPTRADE_SYNC_HTTP_TIMEOUT", "60") or "60"
)
_snaptrade_http_timeout: contextvars.ContextVar[int | None] = contextvars.ContextVar(
    "snaptrade_http_timeout", default=None,
)


def _current_snaptrade_timeout() -> int:
    override = _snaptrade_http_timeout.get()
    if override is not None:
        return override
    return _SNAPTRADE_HTTP_TIMEOUT


@contextmanager
def snaptrade_sync_timeout():
    """Use the long sync budget for the enclosed SnapTrade calls."""
    token = _snaptrade_http_timeout.set(_SNAPTRADE_SYNC_HTTP_TIMEOUT)
    try:
        yield
    finally:
        _snaptrade_http_timeout.reset(token)


def _apply_snaptrade_timeout(client):
    """Give every SDK call a connect/read timeout when the caller omitted one.

    The generated client passes ``timeout`` through to urllib3. Wrapping
    ``api_client.request`` leaves endpoint choice, signatures, and retries
    alone. Failures here are logged and ignored so a future SDK shape
    cannot take broker connect down.
    """
    seen = set()
    apis = (
        "account_information",
        "api_status",
        "authentication",
        "connections",
        "experimental_endpoints",
        "options",
        "reference_data",
        "trading",
        "transactions_and_reporting",
    )
    for name in apis:
        api = getattr(client, name, None)
        api_client = getattr(api, "api_client", None)
        if api_client is None or id(api_client) in seen:
            continue
        seen.add(id(api_client))
        original = getattr(api_client, "request", None)
        if not callable(original):
            continue

        def _request(*args, _orig=original, **kwargs):
            if kwargs.get("timeout") is None:
                kwargs["timeout"] = _current_snaptrade_timeout()
            from app.request_timing import add_outbound
            started = time.perf_counter()
            try:
                return _orig(*args, **kwargs)
            finally:
                add_outbound(time.perf_counter() - started)

        api_client.request = _request
    return len(seen)


def _get_snaptrade_client():
    """Lazily build a configured SnapTrade SDK client.

    Returns the client OR None when the integration is not configured
    or the SDK is missing. Never raises — callers should treat None as
    "feature disabled" the same way ``_get_schwab_client`` returning
    None means "session expired".
    """
    cfg = _snaptrade_config()
    if not cfg:
        return None
    client_id, consumer_key, _redirect = cfg
    try:
        from snaptrade_client import SnapTrade
    except ImportError:
        _log.warning("snaptrade_client not installed; pip install snaptrade-python-sdk")
        return None
    try:
        client = SnapTrade(consumer_key=consumer_key, client_id=client_id)
    except Exception as exc:
        _log.warning("SnapTrade client init failed: %s", exc)
        return None
    try:
        _apply_snaptrade_timeout(client)
    except Exception as exc:
        _log.warning("SnapTrade timeout wrapper skipped: %s", exc)
    return client


def _unwrap_body(resp):
    """Extract the JSON payload from a SnapTrade SDK response.

    Empirically (snaptrade-python-sdk 11.0.193) the SDK returns
    ``ApiResponseFor200`` with the parsed JSON under ``.body`` —
    NOT ``.data`` as you'd expect from python-openapi-generator
    conventions. Earlier prototype code used ``.data`` and silently
    fell back to the response object itself, which caused a real
    production bug: ``register_snap_trade_user`` returned a fresh
    ``userSecret`` in ``.body``, our code looked at ``.data`` (None),
    fell through to the bare response (no ``userSecret`` attribute),
    and we threw away the secret while SnapTrade had already created
    the user — leaving an orphan we couldn't authenticate against.

    Order of preference:
    1. ``resp.body`` — current SDK shape (dict or list).
    2. ``resp.data`` — older SDK / fallback for future drift.
    3. ``resp`` itself — last-resort for any code path that already
       handed us a plain dict / list (test mocks).

    Always returns the raw payload; callers decide whether they
    expect a dict vs a list.
    """
    body = getattr(resp, "body", None)
    if body is not None:
        return body
    data = getattr(resp, "data", None)
    if data is not None:
        return data
    return resp


# ---------------------------------------------------------------------------
# Account name helpers
# ---------------------------------------------------------------------------

def _preserved_display_nickname(*rows) -> Optional[str]:
    """First non-blank user nickname among these rows.

    Callers pass the surviving SnapTrade row, then any row about to be
    deleted, then the tenant. A later row never replaces an earlier
    nickname, and a broker label is not a nickname.
    """
    for row in rows:
        if not isinstance(row, dict):
            continue
        nick = (row.get("display_nickname") or "").strip()
        if nick:
            return nick
    return None


def _stable_account_name(broker_slug: str, account_number_masked: Optional[str]) -> str:
    """Build the warehouse-facing ``account_name`` label. Once written
    into seed.Account, this string is the tenancy key joined to every
    trade and position row — never rename it for an existing account.

    Format: ``{Broker} ••••{last4}`` when we have a masked number, else
    ``{Broker} Account``. Mirrors the Schwab pattern (``Schwab ••••5989``)
    so users see a consistent shape across both connectors.
    """
    raw = (broker_slug or "Broker").strip()
    folded = raw.casefold().replace("_", "-")
    # ALPACA-PAPER is the SnapTrade slug. Title-casing it keeps the hyphen
    # ("Alpaca-Paper Account"), which the warehouse reads as broker
    # ``alpaca-paper`` and routes to the catch-all, skipping Alpaca's
    # duplicate-fill drop and 100x option repair. Other hyphenated
    # institution names stay one token on purpose.
    if folded == "alpaca-paper" or folded.startswith("alpaca-paper "):
        raw = "Alpaca Paper"
    broker = raw.title()
    last4 = (account_number_masked or "").strip()[-4:]
    if last4 and last4.isdigit():
        return f"{broker} ••••{last4}"
    return f"{broker} Account"


# Alpaca Paper practice orders use their own Connection Portal session.
# The read-only portal (Schwab and every other broker) must not pick up
# connectionType=trade. Slug is SnapTrade's, not a display label.
ALPACA_PAPER_BROKER = "ALPACA-PAPER"
PRACTICE_PORTAL_SESSION_KEY = "snaptrade_practice_return"
DEMO_MIRROR_TENANT_ID = "demo:demo-account"


def portal_login_kwargs(
    snap,
    custom_redirect,
    *,
    reconnect=None,
    broker=None,
    connection_type=None,
    immediate_redirect=False,
):
    """Body for ``login_snap_trade_user``.

    Defaults are the read-only portal: user id, secret, and redirect only.
    ``broker`` and ``connection_type`` are opt-in so a practice session
    cannot leak into Schwab connects.
    """
    kwargs = {
        "user_id": snap["snaptrade_user_id"],
        "user_secret": snap["snaptrade_secret"],
        "custom_redirect": custom_redirect,
    }
    if reconnect:
        kwargs["reconnect"] = reconnect
    if broker:
        kwargs["broker"] = broker
    if connection_type:
        kwargs["connection_type"] = connection_type
    if immediate_redirect:
        kwargs["immediate_redirect"] = True
    return kwargs


def read_only_portal_login_kwargs(snap, custom_redirect, reconnect=None):
    """Schwab and every other connect. No broker, no trading permission."""
    return portal_login_kwargs(
        snap, custom_redirect, reconnect=reconnect,
    )


def practice_portal_login_kwargs(snap, custom_redirect):
    """Alpaca Paper, trading access, skip SnapTrade's finished screen."""
    return portal_login_kwargs(
        snap,
        custom_redirect,
        broker=ALPACA_PAPER_BROKER,
        connection_type="trade",
        immediate_redirect=True,
    )


def _portal_custom_redirect() -> str:
    cfg = _snaptrade_config()
    return (cfg[2] if cfg and cfg[2] else "") or url_for(
        "snaptrade_callback", _external=True
    )


def _ensure_snaptrade_user(client, user_id) -> dict:
    """Return ``{snaptrade_user_id, snaptrade_secret}``, registering once."""
    snap = get_snaptrade_user(user_id)
    if snap:
        return snap
    # SnapTrade userIds are GLOBAL to the clientId. Dev and prod share
    # one clientId, so a bare happytrader-{user_id} collides. The
    # namespace (empty in prod) keeps those users disjoint.
    _snap_ns = os.environ.get("SNAPTRADE_USER_NAMESPACE", "").strip()
    snap_user_label = (
        f"happytrader-{_snap_ns}-{user_id}" if _snap_ns
        else f"happytrader-{user_id}"
    )
    try:
        resp = client.authentication.register_snap_trade_user(
            user_id=snap_user_label
        )
    except Exception as exc:
        # Orphan from a previous attempt that lost the secret: SnapTrade
        # returns 1010 / "User already exists". Delete and register once.
        if "1010" in str(exc) or "already exists" in str(exc).lower():
            _log.warning(
                "SnapTrade register said user '%s' already exists — "
                "deleting orphan and retrying once.",
                snap_user_label,
            )
            try:
                client.authentication.delete_snap_trade_user(
                    user_id=snap_user_label
                )
            except Exception as del_exc:
                _log.warning("orphan delete failed (continuing): %s", del_exc)
            import time as _time
            _time.sleep(2.0)
            resp = client.authentication.register_snap_trade_user(
                user_id=snap_user_label
            )
        else:
            raise
    payload = _unwrap_body(resp)
    if not isinstance(payload, dict):
        raise RuntimeError(
            f"SnapTrade register returned unexpected payload type "
            f"{type(payload).__name__}"
        )
    snap_user_id = payload.get("userId") or snap_user_label
    snap_secret = payload.get("userSecret") or ""
    if not snap_secret:
        raise RuntimeError("SnapTrade did not return a userSecret on register")
    save_snaptrade_user(user_id, snap_user_id, snap_secret)
    return {"snaptrade_user_id": snap_user_id, "snaptrade_secret": snap_secret}


def open_connection_portal(client, user_id, login_kwargs) -> str:
    """Register if needed and return the Connection Portal URL."""
    snap = _ensure_snaptrade_user(client, user_id)
    login_kwargs = dict(login_kwargs)
    login_kwargs["user_id"] = snap["snaptrade_user_id"]
    login_kwargs["user_secret"] = snap["snaptrade_secret"]
    login_resp = client.authentication.login_snap_trade_user(**login_kwargs)
    login_payload = _unwrap_body(login_resp)
    portal_url = (
        login_payload.get("redirectURI")
        if isinstance(login_payload, dict)
        else None
    )
    if not portal_url:
        raise RuntimeError("SnapTrade did not return a Connection Portal URL")
    return portal_url


def remember_portal_session(
    user_id, *, reconnect_label=None, practice=False, return_to=None,
):
    """One-shot callback binding. A practice session never leaves the
    read-only marker set, and a read-only session clears a stale one.

    ``return_to`` is where an already-onboarded user should land after
    adding another brokerage (Settings or Connected accounts).
    """
    session["snaptrade_callback_user_id"] = user_id
    if practice:
        session[PRACTICE_PORTAL_SESSION_KEY] = "1"
    else:
        session.pop(PRACTICE_PORTAL_SESSION_KEY, None)
    if reconnect_label:
        session["snaptrade_reconnect_label"] = reconnect_label
    else:
        session.pop("snaptrade_reconnect_label", None)
    if return_to:
        session["snaptrade_return_to"] = return_to
    else:
        session.pop("snaptrade_return_to", None)


def portal_return_target(practice: bool, default: str) -> str:
    """Where the callback sends the browser. Practice returns to the ticket."""
    return "paper_practice" if practice else default


# ---------------------------------------------------------------------------
# Routes — connect / callback
# ---------------------------------------------------------------------------

def _connect_return_to() -> str:
    """Where Cancel on the pre-portal screen should land."""
    explicit = safe_internal_next(request.values.get("return_to"))
    if explicit:
        return explicit
    try:
        if get_snaptrade_accounts(current_user.id):
            return url_for("snaptrade_accounts_page")
    except Exception as exc:
        _log.warning("connect return target lookup failed: %s", exc)
    return url_for("get_started")


def _portal_cancel_flash(had_existing: bool) -> None:
    """Honest copy when the Connection Portal comes back with nothing new.

    A cancel still hits ``/snaptrade/callback`` and SnapTrade lists the
    accounts that were already linked. That used to flash "Connected N
    accounts" and dump the user on name-now.
    """
    if had_existing:
        flash(
            "You closed the connection portal without adding a brokerage. "
            "Your existing accounts are unchanged.",
            "info",
        )
    else:
        flash(
            "No brokerage was connected. If you closed the portal, nothing "
            "changed. If you finished signing in, the broker can take a few "
            "minutes to show the new account — try Connect again shortly.",
            "info",
        )


@app.route("/snaptrade/connect", methods=["GET", "POST"])
@login_required
def snaptrade_connect():
    """Start a SnapTrade connection.

    GET (and a POST that has not confirmed the interstitial) shows a short
    in-app explanation, then a confirmed POST registers the user if needed
    and redirects to the SnapTrade-hosted Connection Portal. SnapTrade
    redirects back to ``/snaptrade/callback``.

    RECONNECT MODE: when the form carries ``reconnect_authorization_id``
    (a broken connection's SnapTrade brokerage-authorization UUID), we pass
    SnapTrade's ``reconnect`` param so the portal goes straight to repairing
    THAT connection instead of adding a brand-new one. One broker grant backs
    many accounts, so fixing the grant clears every sibling account at once.
    Falls back to the normal "add a brokerage" portal when no id is supplied
    (e.g. the auth id was never cached because the account never refreshed).
    """
    blocked = demo_block_writes("connecting a brokerage account")
    if blocked:
        return blocked
    # Frozen trial: a new connection would immediately sync — same gate as
    # syncing itself (app/plan.py). The existing connection stays alive
    # through the grace window, so subscribing resumes instantly.
    blocked = plan_block_writes("connecting a brokerage account")
    if blocked:
        return blocked
    from app.auth import email_block_writes
    blocked = email_block_writes("connecting a brokerage account")
    if blocked:
        return blocked
    reconnect_auth_id = (request.form.get("reconnect_authorization_id") or "").strip()
    reconnect_broker_label = (request.form.get("reconnect_broker_label") or "").strip()
    is_reconnect = bool(reconnect_auth_id or reconnect_broker_label)
    confirmed = (
        request.method == "POST"
        and (request.form.get("portal_confirmed") or "").strip() == "1"
    )
    if not confirmed:
        if not snaptrade_enabled():
            flash(
                "Multi-broker connect is not configured. Contact the administrator.",
                "danger",
            )
            return redirect(url_for("profile", tab="account"))
        return render_template(
            "snaptrade_connect.html",
            title="Connect your brokerage",
            return_to=_connect_return_to(),
            reconnect_authorization_id=reconnect_auth_id,
            reconnect_broker_label=reconnect_broker_label,
        )
    client = _get_snaptrade_client()
    if not client:
        flash("Multi-broker connect is not configured. Contact the administrator.", "danger")
        return redirect(url_for("profile", tab="account"))

    user_id = current_user.id
    try:
        # Read-only portal. No broker slug and no connectionType, so
        # Schwab and every other connect stay data-only. Practice orders
        # open a separate session in app/paper_practice.py.
        snap = _ensure_snaptrade_user(client, user_id)
        login_kwargs = read_only_portal_login_kwargs(
            snap,
            _portal_custom_redirect(),
            reconnect=reconnect_auth_id or None,
        )
        if reconnect_auth_id:
            _log.info(
                "SnapTrade reconnect requested for user_id=%s auth_id=%s",
                user_id, reconnect_auth_id,
            )
        portal_url = open_connection_portal(client, user_id, login_kwargs)
    except Exception as exc:
        _log.exception("SnapTrade connect failed for user_id=%s: %s", user_id, exc)
        flash(
            "Couldn't open the broker connection portal. Try again, or "
            "contact support if it keeps happening.",
            "danger",
        )
        return redirect(url_for("profile", tab="account"))

    # One-shot callback state: /snaptrade/callback requires and consumes this
    # marker. Besides binding the return to the same login, that prevents a
    # bare callback replay from launching another background broker sync.
    remember_portal_session(
        user_id,
        reconnect_label=(reconnect_broker_label or "broker") if is_reconnect else None,
        practice=False,
        return_to=safe_internal_next(request.values.get("return_to")),
    )
    return redirect(portal_url)


@app.route("/snaptrade/callback")
@login_required
def snaptrade_callback():
    """Handle SnapTrade's redirect after the user finishes the
    Connection Portal flow. Requires the one-shot session marker set by
    ``snaptrade_connect``, then lists the user's accounts via SnapTrade and
    persists each one as a row in ``snaptrade_accounts``.
    """
    expected_user_id = session.pop("snaptrade_callback_user_id", None)
    # Pop the reconnect marker unconditionally so it can never leak into a
    # later unrelated connect; only the success path below uses it.
    reconnect_label = session.pop("snaptrade_reconnect_label", None)
    return_to = session.pop("snaptrade_return_to", None)
    # Practice portal returns to the ticket. Pop immediately so a later
    # read-only connect cannot inherit it.
    practice_return = bool(session.pop(PRACTICE_PORTAL_SESSION_KEY, None))

    def _after_portal(default, **kwargs):
        return redirect(url_for(portal_return_target(practice_return, default), **kwargs))
    # This marker is the callback's one-shot state token.  Missing must fail
    # closed as well as mismatched: since post-connect now launches a daemon
    # full-history sync, accepting a bare replay of this GET would let any
    # signed-in user repeatedly spawn unbounded broker-sync threads.
    if expected_user_id is None or expected_user_id != current_user.id:
        flash("Connection session expired or changed. Please try again.", "danger")
        return _after_portal("profile", tab="account")

    user_id = current_user.id
    snap = get_snaptrade_user(user_id)
    if not snap:
        flash("Your SnapTrade session expired. Try Connect again.", "warning")
        return _after_portal("snaptrade_connect")

    client = _get_snaptrade_client()
    if not client:
        flash("Multi-broker connect is not configured.", "danger")
        return _after_portal("profile", tab="account")

    try:
        accounts, accounts_complete = _list_snaptrade_accounts(client, snap)
    except Exception as exc:
        _log.exception("SnapTrade list_accounts failed for user_id=%s: %s", user_id, exc)
        flash(
            "Connected, but couldn't fetch your accounts. Try Sync again "
            "from the manage page in a moment.",
            "warning",
        )
        return _after_portal("snaptrade_accounts_page")

    existing_accounts = get_snaptrade_accounts(user_id) or []
    # Snapshot before this portal return writes the new connection.
    # The survey decision has to use what was already linked, not the
    # account count after the save.
    prior_accounts = list(existing_accounts)
    try:
        from app.models import get_tenant_ids_for_user
        prior_tenant_ids = list(get_tenant_ids_for_user(user_id) or [])
    except Exception:
        prior_tenant_ids = []
    prior_ids = {
        str(row.get("snaptrade_account_id") or "")
        for row in existing_accounts
        if row.get("snaptrade_account_id")
    }
    remote_ids = {
        str(acc.get("id") or "").strip()
        for acc in (accounts or [])
        if isinstance(acc, dict) and str(acc.get("id") or "").strip()
    }
    new_ids = remote_ids - prior_ids
    from app.onboarding_gate import account_still_awaiting_first_sync
    # A broken grant of any age is a recovery. An unfinished first sync
    # is a recovery only while the row is still "this connect" (inside
    # 12 hours). An older account whose flag was never set must not turn
    # "add another broker" into the first-sync waiting room, and must
    # not turn a cancelled portal into a catch-up sync.
    recovery_existing = any(
        str(row.get("snaptrade_account_id") or "") in remote_ids
        and (
            bool(row.get("connection_broken_at"))
            or account_still_awaiting_first_sync(row)
        )
        for row in existing_accounts
    )

    if not accounts:
        # Empty list: the portal was closed, or a brand-new connection has
        # not surfaced yet. Do not claim a successful connect.
        _portal_cancel_flash(had_existing=bool(prior_ids))
        return _after_portal("snaptrade_accounts_page")

    practice_paper_return = bool(
        practice_return
        and any(
            _account_is_alpaca_paper(acc)
            for acc in accounts
            if isinstance(acc, dict)
        )
    )
    if not reconnect_label and not new_ids and not recovery_existing:
        # Only accounts we already had. A cancel (or a no-op re-auth)
        # must not flash "Connected N" or open the name-now step.
        # A practice return that already has the paper account is the
        # learner coming back, not a cancelled Schwab connect.
        if practice_return:
            if practice_paper_return:
                flash("Paper account connected. Pick a call or a put.", "success")
            else:
                _portal_cancel_flash(had_existing=True)
            return redirect(url_for("paper_practice"))
        _portal_cancel_flash(had_existing=True)
        return _after_portal("snaptrade_accounts_page")

    saved = 0
    newly_saved = 0
    paper_saved = 0
    new_broker_labels = []
    from app.early_broker import display_name as _broker_display_name
    # Before any new tenant is written, so "first connection" is still true.
    from app.plan import user_has_real_brokerage
    had_real = user_has_real_brokerage(user_id)
    identity_conflicts = 0
    remote_account_ids = {
        str(acc.get("id") or "").strip()
        for acc in accounts
        if isinstance(acc, dict) and acc.get("id")
    }
    existing_by_id = {
        str(row.get("snaptrade_account_id") or ""): row
        for row in existing_accounts
    }
    claimed_tenant_ids = {
        str(row.get("tenant_id") or "")
        for row in existing_accounts
        if row.get("tenant_id")
        and str(row.get("snaptrade_account_id") or "") in remote_account_ids
    }
    for acc in accounts:
        snaptrade_account_id = str(acc.get("id") or "").strip()
        if not snaptrade_account_id:
            continue
        broker_slug = _broker_label_for_account(acc)
        masked = (acc.get("number") or acc.get("account_number") or "").strip() or None
        account_name = _stable_account_name(broker_slug, masked)
        institution_account_id = (
            str(acc.get("institution_account_id") or "").strip() or None
        )
        auth_id = (
            (acc.get("brokerage_authorization") or "").strip()
            if isinstance(acc.get("brokerage_authorization"), str)
            else ""
        )

        existed = existing_by_id.get(snaptrade_account_id)
        try:
            tenant_id = _ensure_snaptrade_tenant_id(
                user_id=user_id,
                snaptrade_account_id=snaptrade_account_id,
                account_name=account_name,
                account_mask=masked,
                broker_label=broker_slug,
                institution_account_id=institution_account_id,
                snaptrade_connection_id=auth_id or None,
                preferred_tenant_id=(existed or {}).get("tenant_id"),
                allow_disconnected_match=True,
                claimed_tenant_ids=claimed_tenant_ids,
                allow_account_identity_match=accounts_complete,
            )
            canonical_tenant = get_broker_tenant(tenant_id)
            if not canonical_tenant:
                raise ValueError("canonical SnapTrade tenant was not persisted")
            account_name = canonical_tenant["account_name"]
            stale_rows = [
                stale for stale in existing_accounts
                if str(stale.get("snaptrade_account_id") or "")
                and str(stale.get("snaptrade_account_id") or "")
                != snaptrade_account_id
                and str(stale.get("snaptrade_account_id") or "")
                not in remote_account_ids
                and stale.get("tenant_id") == tenant_id
            ]
            stale_account_ids = [
                str(stale.get("snaptrade_account_id") or "")
                for stale in stale_rows
            ]
        except _SnapTradeTenantIdentityConflict as exc:
            identity_conflicts += 1
            app.logger.error(
                "Refusing to create a duplicate SnapTrade tenant for user_id=%s "
                "snaptrade_account_id=%s: %s",
                user_id, snaptrade_account_id, exc,
            )
            continue
        except Exception as exc:
            app.logger.exception(
                "SnapTrade tenant registration failed for user_id=%s "
                "snaptrade_account_id=%s: %s",
                user_id, snaptrade_account_id, exc,
            )
            continue
        kept_nickname = _preserved_display_nickname(
            existed, *stale_rows, canonical_tenant,
        )
        upsert_snaptrade_account(
            user_id,
            snaptrade_account_id,
            tenant_id=tenant_id,
            institution_account_id=institution_account_id,
            display_nickname=kept_nickname,
            broker_slug=broker_slug,
            account_number_masked=masked,
            account_name=account_name,
        )
        tenant_nick = (canonical_tenant.get("display_nickname") or "").strip()
        if kept_nickname and not tenant_nick:
            update_broker_tenant_display_nickname(
                user_id, tenant_id, kept_nickname,
            )
        claimed_tenant_ids.add(tenant_id)
        for stale_account_id in stale_account_ids:
            try:
                remove_snaptrade_account(user_id, stale_account_id)
            except Exception as exc:
                app.logger.warning(
                    "Could not retire obsolete SnapTrade account row "
                    "user_id=%s account=%s: %s",
                    user_id, stale_account_id, exc,
                )
        if not existed:
            from app.early_broker import maybe_stamp_early_broker_cohort
            maybe_stamp_early_broker_cohort(
                user_id, snaptrade_account_id, broker_slug,
            )
        # Stash the brokerage_authorization UUID on the row so the
        # "Refresh from broker" button doesn't have to spend an extra
        # ``get_user_account_details`` round-trip on first press. The
        # per-auth iteration in _list_snaptrade_accounts always
        # populates this field (see backstop in that function).
        if auth_id:
            set_snaptrade_brokerage_authorization_id(
                user_id, snaptrade_account_id, auth_id,
            )
        # Being returned by the relist means SnapTrade has an AUTHORIZED
        # grant for this account, so clear any stale "Reconnect needed"
        # flag immediately — the page banner shouldn't linger until the
        # next sync. No-op on a fresh connect (flag was already NULL); on a
        # reconnect this is what makes the red banner disappear right away.
        try:
            clear_snaptrade_connection_broken(user_id, snaptrade_account_id)
        except Exception as exc:
            app.logger.warning(
                "clear_snaptrade_connection_broken failed for user_id=%s "
                "snaptrade_account_id=%s: %s",
                user_id, snaptrade_account_id, exc,
            )
        add_account_for_user(user_id, account_name)
        saved += 1
        if not existed:
            newly_saved += 1
            shown = _broker_display_name(broker_slug)
            if shown and shown not in new_broker_labels:
                new_broker_labels.append(shown)
            if _account_is_alpaca_paper(acc):
                paper_saved += 1

    if identity_conflicts:
        flash(
            "We kept a prior account separate because the broker did not "
            "provide enough identity to reconnect it safely. Contact support "
            "before syncing that account.",
            "warning",
        )
    if saved and (reconnect_label or newly_saved or recovery_existing):
        from app.paper_accounts import note_connect_view
        note_connect_view(
            user_id,
            had_real=had_real,
            newly_saved=newly_saved,
            paper_saved=paper_saved,
        )
        _kick_post_connect_sync(user_id)
        from app.onboarding_gate import first_connect_needs_quiz
        # Survey only when onboarding is still genuinely not done.
        # A new account's first_sync_completed flag is false for every
        # additional broker; that used to set ?first=1 and reopen the quiz.
        # Paper does not count as already onboarded. A practice-portal
        # return still shows the survey on a first paper connect.
        needs_quiz = first_connect_needs_quiz(
            user_id, prior_accounts, prior_tenant_ids,
        )
        if practice_return and not needs_quiz:
            flash("Paper account connected. Pick a call or a put.", "success")
            return redirect(url_for("paper_practice"))
        # Already onboarded, and this was a new brokerage (not a
        # reconnect or a recovery of an account we already had).
        # Go back to Settings/accounts, or Overview, with a toast.
        # The pull is already running in the background.
        if needs_quiz is False and newly_saved and not reconnect_label and not recovery_existing:
            flash(_connected_syncing_message(new_broker_labels), "success")
            return redirect(_additional_broker_return_url(return_to))
        all_accounts = get_snaptrade_accounts(user_id) or []
        qp = {"connecting": 1}
        if needs_quiz:
            qp["first"] = 1
        # A new paper account has no trades. Don't send it through the
        # history-and-Overview waiting room. The survey still shows
        # (``first=1``); Practice is where they go after Save or Skip.
        paper_only = bool(newly_saved and paper_saved == newly_saved)
        practice_paper_quiz = bool(practice_paper_return and needs_quiz)
        if paper_only or practice_paper_quiz:
            qp["paper"] = 1
        if reconnect_label:
            flash(
                f"{reconnect_label} reconnected. We're pulling the latest "
                "data now.",
                "success",
            )
        elif paper_only or practice_paper_quiz:
            flash("Paper account connected.", "success")
        elif recovery_existing:
            flash(
                "Broker connection refreshed. We're pulling the latest "
                "data now.",
                "success",
            )
        else:
            flash(
                f"Connected {newly_saved} account{'s' if newly_saved != 1 else ''}. "
                "We're pulling your trade history now.",
                "success",
            )
        # Ask for nicknames right after the portal, before Overview — a
        # fresh connect (never a reconnect, which is just re-auth on
        # already-named accounts) with at least one account that still
        # reads generic (Schwab Account, Robinhood ••••1876). Skippable;
        # continues to the exact same sync_processing URL either way.
        if not reconnect_label:
            from app.routes import _snaptrade_accounts_needing_nickname
            if _snaptrade_accounts_needing_nickname(all_accounts):
                return redirect(url_for("snaptrade_name_accounts", **qp))
        return redirect(url_for("sync_processing", **qp))
    return _after_portal("snaptrade_accounts_page")


@app.route("/snaptrade/accounts/name-now", methods=["GET", "POST"])
@login_required
def snaptrade_name_accounts():
    """One-time "name your accounts" step right after the Connection
    Portal, before the user ever sees a generic ``Schwab Account`` label
    on Overview. Only shown once per connect (whatever is still generic
    after Save/Skip never comes back here automatically — the ongoing
    rename affordance lives inline on Overview / Positions via
    ``account_rename_urls``).
    """
    qp = {}
    # ``paper`` has to survive this step. A paper connect sets it so the
    # processing page opens Practice. Dropping it sent that person into
    # the brokerage waiting room (and, with ``first=1``, the survey).
    for key in ("connecting", "first", "paper"):
        val = (request.args.get(key) or "").strip()
        if val:
            qp[key] = val
    continue_url = url_for("sync_processing", **qp)

    if request.method == "POST":
        blocked = demo_block_writes("naming a brokerage account")
        if blocked:
            return blocked
        rows = get_snaptrade_accounts(current_user.id) or []
        attempted = 0
        saved = 0
        for r in rows:
            acct_id = r.get("snaptrade_account_id")
            if not acct_id:
                continue
            field = f"nickname_{acct_id}"
            if field not in request.form:
                continue
            nickname = (request.form.get(field) or "").strip()
            if not nickname:
                continue
            attempted += 1
            if update_snaptrade_account_nickname(
                current_user.id, acct_id, nickname,
            ):
                saved += 1
        if attempted and saved == attempted:
            flash("Got it — nicknames saved.", "success")
        elif attempted and saved == 0:
            flash("Couldn't save those nicknames. Try again.", "danger")
            return redirect(request.url)
        elif attempted:
            flash(
                "Some nicknames couldn't be saved. The ones that saved "
                "are kept. You can finish the rest from Accounts.",
                "warning",
            )
        return redirect(continue_url)

    from app.routes import _snaptrade_accounts_needing_nickname
    rows = get_snaptrade_accounts(current_user.id) or []
    generic = _snaptrade_accounts_needing_nickname(rows)
    if not generic:
        return redirect(continue_url)
    from app.privacy import sort_rows_by_masked_label
    generic = sort_rows_by_masked_label(
        generic,
        lambda r: (r.get("account_name"), r.get("tenant_id")),
    )
    return render_template(
        "name_accounts.html",
        title="Name your accounts",
        generic_accounts=generic,
        continue_url=continue_url,
    )


def _kick_post_connect_sync(user_id):
    """Start a full pull in the background after the Connection Portal.

    The callback HTTP request must not wait on SnapTrade + seed write
    (four full-history accounts can outlive the web timeout). No
    force-refresh: the real-time plan already has the new grant, and
    that endpoint 403s. First-sync rows still get the long lookback.
    Nightly ``happytrader-snaptrade-sync`` is the backstop if this
    worker dies with the gunicorn process.
    """
    def _worker():
        with app.app_context():
            try:
                rows = get_snaptrade_accounts(user_id) or []
                if not rows:
                    return
                routine_days = _routine_lookback_days()
                full_days = SNAPTRADE_FULL_HISTORY_LOOKBACK_DAYS
                for acc_row in rows:
                    first_done = bool(acc_row.get("first_sync_completed"))
                    lookback = _bulk_sync_lookback_days(
                        first_done,
                        force_full_history=False,
                        routine_days=routine_days,
                        full_days=full_days,
                    )
                    _sync_one_connection(
                        user_id, acc_row, lookback_days=lookback,
                    )
            except Exception as exc:
                app.logger.exception(
                    "post-connect SnapTrade sync failed user_id=%s: %s",
                    user_id, exc,
                )

    threading.Thread(
        target=_worker,
        name=f"snaptrade-connect-sync-{user_id}",
        daemon=True,
    ).start()


def _list_snaptrade_accounts(client, snap):
    """Return ``(accounts, complete)`` for one SnapTrade user.

    Modern flow (post-deprecation of ``account_information.list_user_accounts``):
    iterate ``connections.list_brokerage_authorizations`` and for each
    auth call ``connections.list_brokerage_authorization_accounts``.
    SnapTrade SDK 11.0.193 logs a deprecation warning on every
    ``list_user_accounts`` call; the per-auth iteration is the
    documented replacement and returns the SAME record shape (verified
    against Alpaca + Robinhood live, May 2026: same keys, same
    ``brokerage_authorization`` field, same ``id`` UUIDs).

    Cost trade-off: 1 API call → (1 + N_auths) calls. For typical
    users (1–3 brokerages) this is 2–4 calls vs the old 1 — well
    inside SnapTrade's per-user rate limits and actually cheaper than
    the back-and-forth that would happen if SnapTrade fully removes
    the old endpoint and we have to scramble.

    Bonus: every account record from this path carries
    ``brokerage_authorization`` (the auth UUID) directly, which
    callers can stash on the snaptrade_accounts row to back the
    "Refresh from broker" button without an extra
    ``get_user_account_details`` round-trip.

    Defensive: any per-auth exception is logged and skipped — one broken
    connection must not blank out the other linked brokerages. ``complete`` is
    then False so the callback will not use account-number fallback to rebind a
    retained tenant from a partial remote view.
    """
    auth_resp = client.connections.list_brokerage_authorizations(
        user_id=snap["snaptrade_user_id"],
        user_secret=snap["snaptrade_secret"],
    )
    auth_body = _unwrap_body(auth_resp)
    if isinstance(auth_body, dict):
        auths = auth_body.get("authorizations", []) or []
        complete = True
    elif isinstance(auth_body, list):
        auths = auth_body
        complete = True
    else:
        auths = []
        complete = False

    out: list[dict] = []
    for auth in auths:
        if not isinstance(auth, dict):
            try:
                auth = auth.to_dict() if hasattr(auth, "to_dict") else {}
            except Exception:
                complete = False
                continue
        auth_id = (auth.get("id") or "").strip()
        if not auth_id:
            complete = False
            continue
        connection_broker = _connection_broker_name(auth)
        try:
            acc_resp = client.connections.list_brokerage_authorization_accounts(
                user_id=snap["snaptrade_user_id"],
                user_secret=snap["snaptrade_secret"],
                authorization_id=auth_id,
            )
        except Exception as exc:
            complete = False
            app.logger.warning(
                "SnapTrade list_brokerage_authorization_accounts failed for "
                "auth=%s: %s — skipping this brokerage's accounts; the rest "
                "still flow through.",
                auth_id, exc,
            )
            continue
        body = _unwrap_body(acc_resp)
        if isinstance(body, dict):
            items = body.get("accounts", []) or []
        elif isinstance(body, list):
            items = body
        else:
            items = []
            complete = False
        for item in items:
            if isinstance(item, dict):
                # Backstop the brokerage_authorization field in case
                # a future API revision drops it from the per-account
                # payload — without it the auth-id cache backfill in
                # _sync_one_connection wouldn't fire.
                item.setdefault("brokerage_authorization", auth_id)
                if connection_broker:
                    item["connection_broker"] = connection_broker
                out.append(item)
            elif hasattr(item, "to_dict"):
                try:
                    d = item.to_dict()
                    d.setdefault("brokerage_authorization", auth_id)
                    if connection_broker:
                        d["connection_broker"] = connection_broker
                    out.append(d)
                except Exception:
                    complete = False
                    continue
            else:
                complete = False
    return out, complete


def _account_is_alpaca_paper(acc) -> bool:
    """True when this SnapTrade account record is Alpaca Paper.

    The authorization name (``connection_broker``) is the grant the
    person just finished. The account's own ``institution_name`` has
    come back as plain ``Alpaca`` on that same paper grant. Checking
    only the account field sent a first paper connect through the
    real-brokerage waiting room.
    """
    if not isinstance(acc, dict):
        return False
    parts = (
        acc.get("institution_name"),
        acc.get("connection_broker"),
        acc.get("broker_slug"),
        _institution_slug_from(acc),
    )
    blob = " ".join(str(part or "") for part in parts)
    folded = blob.casefold().replace("_", " ").replace("-", " ")
    return "alpaca paper" in folded


def _institution_slug_from(acc) -> str:
    """SnapTrade puts the brokerage either under ``institution_name``
    or under a nested ``brokerage_authorization``. Normalize."""
    auth = acc.get("brokerage_authorization") or {}
    if isinstance(auth, dict):
        b = auth.get("brokerage") or {}
        if isinstance(b, dict):
            return (b.get("name") or b.get("slug") or "").strip()
    return ""


def _connection_broker_name(auth) -> str:
    """Brokerage on the authorization the user just granted.

    ``list_brokerage_authorization_accounts`` is called per grant, so
    this name is the broker they connected, even when the account's
    own ``institution_name`` names a different firm.
    """
    if not isinstance(auth, dict):
        return ""
    brokerage = auth.get("brokerage") or {}
    if not isinstance(brokerage, dict):
        try:
            brokerage = brokerage.to_dict() if hasattr(brokerage, "to_dict") else {}
        except Exception:
            brokerage = {}
    if not isinstance(brokerage, dict):
        return ""
    return (
        (brokerage.get("display_name") or "").strip()
        or (brokerage.get("name") or "").strip()
        or (brokerage.get("slug") or "").strip()
    )


def _broker_label_for_account(acc) -> str:
    """Label stored as ``snaptrade_accounts.broker_slug``.

    Prefer the authorization's brokerage. When that name and the
    account ``institution_name`` disagree, the grant wins — the
    account field has come back as a different brokerage than the
    one the user just connected.
    """
    if not isinstance(acc, dict):
        return "BROKER"
    connection = (acc.get("connection_broker") or "").strip()
    institution = (acc.get("institution_name") or "").strip()
    nested = _institution_slug_from(acc)
    if connection and institution:
        from app.early_broker import broker_key
        if broker_key(connection) != broker_key(institution):
            return connection
    return connection or institution or nested or "BROKER"


def _connected_syncing_message(labels) -> str:
    """Success toast after an already-onboarded user adds a broker."""
    names = [str(label).strip() for label in (labels or []) if str(label or "").strip()]
    if not names:
        return "Brokerage connected, syncing now"
    if len(names) == 1:
        return f"{names[0]} connected, syncing now"
    if len(names) == 2:
        return f"{names[0]} and {names[1]} connected, syncing now"
    return f"{', '.join(names[:-1])}, and {names[-1]} connected, syncing now"


def _additional_broker_return_url(return_to) -> str:
    """Settings or Connected accounts when that's where they started.

    Anywhere else (Get started, a bare portal return) goes to Overview.
    """
    from urllib.parse import urlparse

    path = safe_internal_next(return_to) or ""
    route = (urlparse(path).path or "").rstrip("/")
    if route in ("/snaptrade/accounts", "/profile"):
        return path
    return url_for("weekly_review")


def _mapping(obj):
    if isinstance(obj, dict):
        return obj
    if hasattr(obj, "to_dict"):
        try:
            return obj.to_dict()
        except Exception:
            return {}
    return {}


def alpaca_paper_trade_account(user_id):
    """The learner's trade-enabled Alpaca Paper account, or None.

    Read-only grants are ignored. The public demo mirror is never a
    practice account. Does not call ``refresh_brokerage_authorization``.
    """
    snap = get_snaptrade_user(user_id)
    client = _get_snaptrade_client()
    if not snap or not client:
        return None
    try:
        auth_resp = client.connections.list_brokerage_authorizations(
            user_id=snap["snaptrade_user_id"],
            user_secret=snap["snaptrade_secret"],
        )
    except Exception as exc:
        _log.warning("Alpaca Paper auth list failed for user_id=%s: %s", user_id, exc)
        return None
    auth_body = _unwrap_body(auth_resp)
    if isinstance(auth_body, dict):
        auths = auth_body.get("authorizations") or []
    elif isinstance(auth_body, list):
        auths = auth_body
    else:
        auths = []
    local_rows = {
        str(row.get("snaptrade_account_id") or ""): row
        for row in (get_snaptrade_accounts(user_id) or [])
    }
    for auth in auths:
        auth = _mapping(auth)
        if (auth.get("type") or "").strip().lower() != "trade":
            continue
        if auth.get("disabled"):
            continue
        brokerage = _mapping(auth.get("brokerage"))
        slug = (brokerage.get("slug") or "").strip().upper()
        name = (brokerage.get("name") or "").strip().casefold()
        if slug != ALPACA_PAPER_BROKER and name != "alpaca paper":
            continue
        auth_id = (auth.get("id") or "").strip()
        if not auth_id:
            continue
        try:
            acc_resp = client.connections.list_brokerage_authorization_accounts(
                user_id=snap["snaptrade_user_id"],
                user_secret=snap["snaptrade_secret"],
                authorization_id=auth_id,
            )
        except Exception as exc:
            _log.warning(
                "Alpaca Paper account list failed for user_id=%s: %s",
                user_id, exc,
            )
            continue
        body = _unwrap_body(acc_resp)
        if isinstance(body, dict):
            items = body.get("accounts") or []
        elif isinstance(body, list):
            items = body
        else:
            items = []
        for item in items:
            item = _mapping(item)
            account_id = str(item.get("id") or "").strip()
            local = local_rows.get(account_id)
            if not local:
                continue
            if (local.get("tenant_id") or "") == DEMO_MIRROR_TENANT_ID:
                continue
            return {
                "snaptrade_account_id": account_id,
                "tenant_id": local.get("tenant_id"),
                "account_name": local.get("display_nickname") or local.get("account_name"),
                "authorization_id": auth_id,
                "row": local,
            }
    return None


def _form_query_value(value) -> str:
    """Encode one SnapTrade query value the way their verifier signs it.

    The Python SDK uses ``quote``, which turns a space into ``%20``.
    SnapTrade form-decodes the query and checks the signature against
    ``+`` for those spaces. An OCC symbol is space-padded, so the SDK
    quote call is rejected with 401 code 1076. ``+`` and ``%20`` are
    the only difference that matters here.
    """
    return quote(str(value), safe="").replace("%20", "+")


def option_quote_request_path(user_id, user_secret, account_id, occ, client_id, timestamp) -> str:
    """Path plus query for one option quote, already in signature form."""
    pairs = (
        ("userId", user_id),
        ("userSecret", user_secret),
        ("symbol", occ),
        ("clientId", client_id),
        ("timestamp", timestamp),
    )
    query = "&".join(f"{key}={_form_query_value(val)}" for key, val in pairs)
    return f"/accounts/{account_id}/quotes/options?{query}"


def quote_option_premium(user_id, account_id, occ_symbol):
    """SnapTrade's derived per-share premium for one OCC contract.

    Alpaca Paper does not support an option-order preview. This quote is
    the number the confirm step shows and the limit the order sends.
    Returns None when the quote is missing. Does not place an order.

    Sent outside the SDK. The SDK signs spaces as ``%20``; SnapTrade
    rejects that signature on this endpoint.
    """
    snap = get_snaptrade_user(user_id)
    cfg = _snaptrade_config()
    if not snap or not cfg:
        return None
    client_id, consumer_key, _redirect = cfg
    resource = option_quote_request_path(
        snap["snaptrade_user_id"],
        snap["snaptrade_secret"],
        account_id,
        occ_symbol,
        client_id,
        int(time.time()),
    )
    try:
        from snaptrade_client.request_after_hook import compute_request_signature
    except ImportError:
        _log.warning("snaptrade_client not installed; pip install snaptrade-python-sdk")
        return None
    signature = compute_request_signature(resource, consumer_key, None)
    import json
    import urllib.error
    import urllib.request
    req = urllib.request.Request(
        "https://api.snaptrade.com" + resource,
        headers={"Signature": signature, "Accept": "application/json"},
    )
    from app.request_timing import add_outbound
    started = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=_SNAPTRADE_HTTP_TIMEOUT) as resp:
            payload = resp.read()
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", "replace")[:300]
        code = _option_quote_error_code(detail)
        _log.warning(
            "SnapTrade option quote failed account=%s occ=%s status=%s code=%s body=%s",
            account_id, occ_symbol, exc.code, code, detail,
        )
        raise RuntimeError(f"option quote {exc.code}: {detail}") from None
    except urllib.error.URLError as exc:
        _log.warning(
            "SnapTrade option quote failed account=%s occ=%s status=none code=none error=%s",
            account_id, occ_symbol, exc.reason,
        )
        raise
    finally:
        add_outbound(time.perf_counter() - started)
    body = json.loads(payload)
    if isinstance(body, list):
        body = body[0] if body else {}
    body = _mapping(body)
    raw = body.get("synthetic_price")
    if raw is None:
        _log.warning(
            "SnapTrade option quote empty account=%s occ=%s status=200 code=none keys=%s",
            account_id, occ_symbol, sorted(body) if isinstance(body, dict) else "",
        )
        return None
    try:
        price = float(raw)
    except (TypeError, ValueError):
        _log.warning(
            "SnapTrade option quote empty account=%s occ=%s status=200 code=none keys=%s",
            account_id, occ_symbol, sorted(body) if isinstance(body, dict) else "",
        )
        return None
    if price <= 0:
        _log.warning(
            "SnapTrade option quote empty account=%s occ=%s status=200 code=none keys=%s",
            account_id, occ_symbol, sorted(body) if isinstance(body, dict) else "",
        )
        return None
    return price


def _option_quote_error_code(detail: str):
    """SnapTrade's error code from a quote response body, when it sent one."""
    import json
    try:
        parsed = json.loads(detail)
    except Exception:
        return None
    if isinstance(parsed, list) and parsed:
        parsed = parsed[0]
    if not isinstance(parsed, dict):
        return None
    for key in ("code", "error_code", "status_code"):
        if parsed.get(key) not in (None, ""):
            return parsed.get(key)
    return None


def single_leg_buy_to_open(occ_symbol, limit_price):
    """One SnapTrade option leg: buy to open, limit, one contract."""
    return {
        "order_type": "LIMIT",
        "time_in_force": "Day",
        "limit_price": str(limit_price),
        "price_effect": "DEBIT",
        "legs": [{
            "instrument": {
                "symbol": occ_symbol,
                "instrument_type": "OPTION",
            },
            "action": "BUY_TO_OPEN",
            "units": 1,
        }],
    }


def place_single_leg_option_order(user_id, account_id, occ_symbol, limit_price):
    """BUY_TO_OPEN one contract, limit at the premium the learner confirmed.

    ``limit_price`` is a string of dollars per share, already shown on
    the confirm step. One request. No refresh call.
    """
    snap = get_snaptrade_user(user_id)
    client = _get_snaptrade_client()
    if not snap or not client:
        raise RuntimeError("SnapTrade is not configured")
    order = single_leg_buy_to_open(occ_symbol, limit_price)
    resp = client.trading.place_mleg_order(
        user_id=snap["snaptrade_user_id"],
        user_secret=snap["snaptrade_secret"],
        account_id=account_id,
        **order,
    )
    body = _unwrap_body(resp)
    return _mapping(body) if not isinstance(body, dict) else body


def list_account_recent_orders(user_id, account_id, *, raise_on_error=False, recent_only=False):
    """Open, cancelled, filled, and rejected orders for one account.

    ``recent_orders`` is the last 24 hours and defaults to executed-only,
    so an open paper order never appears unless ``only_executed`` is false.
    Orders older than that window come from the account orders endpoint
    (``state=all``, 30 days). The recent row wins when both feeds list
    the same brokerage order id.

    Practice status polling passes ``raise_on_error`` so a 403 or a rate
    limit can show a friendly error instead of looking like the order
    disappeared. The older feed stays best-effort: a failure there is
    empty and the 24-hour rows still return. The open-page poll passes
    ``recent_only`` so it does not also call the 30-day orders endpoint.
    """
    snap = get_snaptrade_user(user_id)
    client = _get_snaptrade_client()
    if not snap or not client or not account_id:
        return []
    recent = _fetch_recent_orders(
        client,
        snap["snaptrade_user_id"],
        snap["snaptrade_secret"],
        account_id,
        only_executed=False,
        raise_on_error=raise_on_error,
    )
    if recent_only:
        return recent or []
    older = _fetch_account_orders(
        client,
        snap["snaptrade_user_id"],
        snap["snaptrade_secret"],
        account_id,
        state="all",
        days=30,
    )
    return _merge_order_rows(recent, older)


def cancel_account_order(user_id, account_id, brokerage_order_id):
    """Cancel one order on the account the server already resolved.

    ``account_id`` must be the paper SnapTrade account id from
    ``alpaca_paper_trade_account``, never a value from the form.
    """
    snap = get_snaptrade_user(user_id)
    client = _get_snaptrade_client()
    if not snap or not client:
        raise RuntimeError("SnapTrade is not configured")
    if not account_id or not brokerage_order_id:
        raise RuntimeError("Missing paper order")
    resp = client.trading.cancel_user_account_order(
        user_id=snap["snaptrade_user_id"],
        user_secret=snap["snaptrade_secret"],
        account_id=account_id,
        brokerage_order_id=str(brokerage_order_id),
    )
    body = _unwrap_body(resp)
    return _mapping(body) if not isinstance(body, dict) else body


def account_buying_power(user_id, account_id):
    """Buying power, else cash, from the paper account. None when unknown."""
    snap = get_snaptrade_user(user_id)
    client = _get_snaptrade_client()
    if not snap or not client or not account_id:
        return None
    try:
        balances = _fetch_balances(
            client,
            snap["snaptrade_user_id"],
            snap["snaptrade_secret"],
            account_id,
        )
    except Exception as exc:
        _log.warning("paper buying power failed for user_id=%s: %s", user_id, exc)
        return None
    power = None
    cash = 0.0
    saw_cash = False
    for bal in balances or []:
        if not isinstance(bal, dict):
            continue
        for key in ("buying_power", "buyingPower"):
            raw = bal.get(key)
            if raw is not None:
                try:
                    power = float(raw)
                except (TypeError, ValueError):
                    power = None
                if power is not None:
                    return power
        if bal.get("cash") is not None:
            try:
                cash += float(bal.get("cash") or 0)
                saw_cash = True
            except (TypeError, ValueError):
                continue
    if saw_cash:
        return cash
    return None


def queue_account_read_sync(user_id, acc_row):
    """Read the new order back through the existing sync.

    ``force_refresh`` stays false. The real-time plan 403s on
    ``refresh_brokerage_authorization``, and activities are T+1 anyway.
    Same-day fills come from the orders feed inside ``_sync_one_connection``.
    """
    def _worker():
        with app.app_context():
            try:
                result = _sync_one_connection(
                    user_id,
                    acc_row,
                    lookback_days=_routine_lookback_days(),
                    force_refresh=False,
                )
            except Exception as exc:
                _log.warning(
                    "Practice order sync failed for user_id=%s: %s",
                    user_id, exc,
                )
                return
            if isinstance(result, dict) and result.get("ok"):
                # Overview is close-based, so the fill itself waits for the
                # next settled mart. Drop this user's cached Overview queries
                # now so the next load is not a 24h L2 hit of the pre-sync book.
                try:
                    from app.query_cache import bump_user_query_epoch
                    bump_user_query_epoch(user_id)
                except Exception as exc:
                    _log.warning(
                        "Practice order cache bump failed for user_id=%s: %s",
                        user_id, exc,
                    )
    threading.Thread(target=_worker, daemon=True, name="paper-practice-sync").start()


# ---------------------------------------------------------------------------
# Routes — multi-account UI
# ---------------------------------------------------------------------------

@app.route("/snaptrade/accounts", methods=["GET"])
@login_required
def snaptrade_accounts_page():
    """Multi-account manager: list every linked broker, sync each,
    rename, disconnect. Mirrors ``schwab_accounts.html``.

    Accounts are grouped by BROKER CONNECTION (the SnapTrade brokerage
    authorization) because a single broker grant authorizes many accounts
    and reconnection is a connection-level action — showing "Reconnect
    needed" on every individual account is confusing and wrong (the user
    reconnects the broker once, not each account). See
    ``_group_accounts_by_connection``.
    """
    rows = get_snaptrade_accounts(current_user.id) or []
    groups = _group_accounts_by_connection(rows)
    csv_accounts = []
    try:
        from app.linked_accounts import profile_account_rows
        from app.models import get_broker_tenants_for_user

        tenant_rows = get_broker_tenants_for_user(current_user.id) or []
        csv_accounts = [
            row for row in profile_account_rows(rows, tenant_rows)
            if row.get("removable")
        ]
    except Exception as exc:
        _log.warning(
            "CSV-only accounts unavailable on connected accounts for user_id=%s: %s",
            current_user.id, exc,
        )
        csv_accounts = []
    from app.early_broker import early_broker_notice_for_user
    return render_template(
        "snaptrade_accounts.html",
        title="Connected brokerages",
        accounts=rows,
        csv_accounts=csv_accounts,
        connection_groups=groups,
        any_reconnect_needed=any(g["needs_reconnect"] for g in groups),
        snaptrade_enabled=snaptrade_enabled(),
        early_broker=early_broker_notice_for_user(current_user.id),
    )


def _group_accounts_by_connection(rows):
    """Group SnapTrade account rows by broker connection.

    Grouping key is the SnapTrade ``brokerage_authorization_id`` (the
    per-grant connection UUID) when known, else the ``broker_slug`` (so
    accounts whose auth id hasn't been cached yet still collapse under
    their broker instead of each rendering a standalone "reconnect"
    prompt). Order is preserved by first-seen ``created_at`` so the page
    layout is stable.

    Each group exposes:
      - ``broker_slug`` / ``broker_label`` — for the header + reconnect copy
      - ``authorization_id`` — first known auth id in the group, passed to
        the reconnect flow so SnapTrade fixes THIS connection directly
      - ``needs_reconnect`` — True if any account in the group is broken
      - ``accounts`` — the member rows (unchanged shape)
    """
    groups = []
    by_key = {}
    for r in rows:
        slug = (r.get("broker_slug") or "").strip()
        auth_id = (r.get("brokerage_authorization_id") or "").strip()
        key = auth_id or f"slug:{slug.lower()}"
        g = by_key.get(key)
        if g is None:
            g = {
                "key": key,
                "broker_slug": slug,
                "broker_label": (slug.title() if slug else "Brokerage"),
                "authorization_id": auth_id or None,
                "needs_reconnect": False,
                "accounts": [],
            }
            by_key[key] = g
            groups.append(g)
        # Fill in the first known auth id for the group (used for reconnect).
        if auth_id and not g["authorization_id"]:
            g["authorization_id"] = auth_id
        cache_false = _holdings_cache_false_reconnect(r)
        r["holdings_cache_false_reconnect"] = cache_false
        # A holdings timestamp from before this connection is not a revoked
        # login. Keep the row, but do not demand a reconnect for the group
        # unless some other account on the grant is actually broken.
        if r.get("connection_broken_at") and not cache_false:
            g["needs_reconnect"] = True
        g["accounts"].append(r)
    from app.privacy import sort_rows_by_masked_label
    for g in groups:
        g["accounts"] = sort_rows_by_masked_label(
            g["accounts"],
            lambda r: (
                r.get("display_nickname") or r.get("account_name"),
                r.get("tenant_id"),
            ),
        )
    return groups


@app.route("/snaptrade/accounts/nickname", methods=["POST"])
@login_required
def snaptrade_account_nickname():
    """UI-only label. Never touches ``account_name`` (the warehouse
    tenancy key). Mirrors the Schwab nickname endpoint."""
    blocked = demo_block_writes("renaming a brokerage account")
    if blocked:
        return blocked
    snaptrade_account_id = (request.form.get("snaptrade_account_id") or "").strip()
    nickname = (request.form.get("nickname") or "").strip()
    if not snaptrade_account_id:
        flash("Missing account id.", "warning")
        return redirect(url_for("snaptrade_accounts_page"))
    owned = get_snaptrade_account(current_user.id, snaptrade_account_id)
    if not owned:
        flash("That account isn't on your login. Nothing was renamed.", "warning")
        return redirect(url_for("snaptrade_accounts_page"))
    if not update_snaptrade_account_nickname(
        current_user.id, snaptrade_account_id, nickname,
    ):
        flash("Couldn't save that nickname. Try again.", "danger")
        return redirect(url_for("snaptrade_accounts_page"))
    flash("Nickname saved.", "success")
    return redirect(url_for(
        "snaptrade_accounts_page",
        _anchor=f"acct-{snaptrade_account_id}",
    ))


def _remote_authorization_ids(client, snap):
    """Return a complete set of the user's current authorization UUIDs.

    Disconnect uses this to distinguish a failed revoke from a request whose
    response was lost after SnapTrade had already completed the deletion.
    Unexpected shapes raise instead of treating an incomplete response as
    proof that an authorization is gone.
    """
    response = client.connections.list_brokerage_authorizations(
        user_id=snap["snaptrade_user_id"],
        user_secret=snap["snaptrade_secret"],
    )
    body = _unwrap_body(response)
    if isinstance(body, dict):
        rows = body.get("authorizations")
    elif isinstance(body, list):
        rows = body
    else:
        rows = None
    if not isinstance(rows, list):
        raise ValueError("unexpected brokerage authorization list shape")

    ids = set()
    for row in rows:
        if not isinstance(row, dict):
            try:
                row = row.to_dict()
            except Exception as exc:
                raise ValueError(
                    "unexpected brokerage authorization row shape"
                ) from exc
        authorization_id = (row.get("id") or "").strip()
        if not authorization_id:
            raise ValueError("brokerage authorization row has no id")
        ids.add(authorization_id)
    return ids


def _remote_account_ids_for_authorization(client, snap, authorization_id):
    """Return every account UUID owned by one SnapTrade authorization."""
    response = client.connections.list_brokerage_authorization_accounts(
        user_id=snap["snaptrade_user_id"],
        user_secret=snap["snaptrade_secret"],
        authorization_id=authorization_id,
    )
    body = _unwrap_body(response)
    if isinstance(body, dict):
        rows = body.get("accounts")
    elif isinstance(body, list):
        rows = body
    else:
        rows = None
    if not isinstance(rows, list):
        raise ValueError("unexpected brokerage account list shape")

    ids = set()
    for row in rows:
        if not isinstance(row, dict):
            try:
                row = row.to_dict()
            except Exception as exc:
                raise ValueError(
                    "unexpected brokerage account row shape"
                ) from exc
        account_id = (row.get("id") or "").strip()
        if not account_id:
            raise ValueError("brokerage account row has no id")
        ids.add(account_id)
    return ids


@app.route("/snaptrade/accounts/disconnect", methods=["POST"])
@login_required
def snaptrade_disconnect():
    """Disconnect the broker authorization that owns one linked account.

    SnapTrade revokes brokerage *authorizations*, not individual account
    UUIDs. One authorization can contain several accounts, so a successful
    revoke removes every local account row on that authorization. Local rows
    are retained when the remote revoke cannot be confirmed; otherwise a
    still-billable authorization would be hidden from both the user and the
    next cleanup attempt.
    """
    blocked = demo_block_writes("disconnecting a brokerage account")
    if blocked:
        return blocked
    snaptrade_account_id = (request.form.get("snaptrade_account_id") or "").strip()
    if not snaptrade_account_id:
        flash("Missing account id.", "warning")
        return redirect(url_for("snaptrade_accounts_page"))

    owned = get_snaptrade_account(current_user.id, snaptrade_account_id)
    if not owned:
        flash("That account isn't on your login. Nothing was disconnected.", "warning")
        return redirect(url_for("snaptrade_accounts_page"))

    snap = get_snaptrade_user(current_user.id)
    try:
        client = _get_snaptrade_client()
    except Exception as exc:
        client = None
        _log.warning(
            "SnapTrade client unavailable during disconnect for user_id=%s: %s",
            current_user.id, exc,
        )
    if not snap or not client:
        flash(
            "Couldn't reach SnapTrade, so nothing was disconnected. Try again.",
            "warning",
        )
        return redirect(url_for("snaptrade_accounts_page"))

    authorization_id = (
        owned.get("brokerage_authorization_id") or ""
    ).strip()
    prepared_account_ids = set()
    if not authorization_id:
        try:
            detail = client.account_information.get_user_account_details(
                user_id=snap["snaptrade_user_id"],
                user_secret=snap["snaptrade_secret"],
                account_id=snaptrade_account_id,
            )
        except Exception as exc:
            _log.warning(
                "SnapTrade authorization lookup failed during disconnect "
                "for user_id=%s account=%s: %s",
                current_user.id, snaptrade_account_id, exc,
            )
            flash(
                "Couldn't verify this brokerage connection, so nothing was "
                "disconnected. Try again.",
                "warning",
            )
            return redirect(url_for("snaptrade_accounts_page"))
        body = _unwrap_body(detail)
        if isinstance(body, dict):
            authorization_id = (
                body.get("brokerage_authorization") or ""
            ).strip()
        if not authorization_id:
            flash(
                "SnapTrade didn't identify this brokerage connection, so "
                "nothing was disconnected. Try syncing first.",
                "warning",
            )
            return redirect(url_for("snaptrade_accounts_page"))
        if not set_snaptrade_brokerage_authorization_id(
            current_user.id, snaptrade_account_id, authorization_id,
        ):
            flash(
                "Couldn't prepare this brokerage connection for disconnect, "
                "so nothing was changed. Try again.",
                "warning",
            )
            return redirect(url_for("snaptrade_accounts_page"))
        prepared_account_ids.add(snaptrade_account_id)

    account_rows = get_snaptrade_accounts(current_user.id) or []
    try:
        remote_authorization_ids = _remote_authorization_ids(client, snap)
    except Exception as exc:
        _log.warning(
            "SnapTrade authorization list failed during disconnect for "
            "user_id=%s account=%s: %s",
            current_user.id, snaptrade_account_id, exc,
        )
        flash(
            "Couldn't verify this brokerage connection, so nothing was "
            "disconnected. Try again.",
            "warning",
        )
        return redirect(url_for("snaptrade_accounts_page"))

    if authorization_id in remote_authorization_ids:
        try:
            remote_account_ids = _remote_account_ids_for_authorization(
                client, snap, authorization_id,
            )
        except Exception as exc:
            _log.warning(
                "SnapTrade connection account list failed during disconnect "
                "for user_id=%s account=%s: %s",
                current_user.id, snaptrade_account_id, exc,
            )
            flash(
                "Couldn't verify every account on this brokerage connection, "
                "so nothing was disconnected. Try again.",
                "warning",
            )
            return redirect(url_for("snaptrade_accounts_page"))
        if snaptrade_account_id not in remote_account_ids:
            _log.warning(
                "Refusing SnapTrade disconnect because account=%s is not on "
                "authorization=%s for user_id=%s",
                snaptrade_account_id, authorization_id, current_user.id,
            )
            flash(
                "This account no longer matches that brokerage connection, "
                "so nothing was disconnected. Sync or reconnect first.",
                "warning",
            )
            return redirect(url_for("snaptrade_accounts_page"))
    else:
        # A prior request may have completed remotely but failed locally (or
        # lost its response). Cached authorization IDs make that retryable.
        remote_account_ids = set()

    affected_rows = []
    for row in account_rows:
        row_account_id = row.get("snaptrade_account_id")
        row_authorization_id = (
            row.get("brokerage_authorization_id") or ""
        ).strip()
        if (
            row_account_id == snaptrade_account_id
            or row_account_id in remote_account_ids
            or row_authorization_id == authorization_id
        ):
            affected_rows.append(row)

    if not affected_rows:
        affected_rows = [owned]

    # Persist the connection key on every sibling before the destructive API
    # call. If local cleanup later fails, a retry can still identify all rows
    # even though SnapTrade no longer has an authorization to enumerate.
    for row in affected_rows:
        row_account_id = row["snaptrade_account_id"]
        if row_account_id in prepared_account_ids:
            continue
        if (
            row.get("brokerage_authorization_id") or ""
        ).strip() == authorization_id:
            continue
        if not set_snaptrade_brokerage_authorization_id(
            current_user.id, row_account_id, authorization_id,
        ):
            flash(
                "Couldn't prepare this brokerage connection for disconnect, "
                "so nothing was changed. Try again.",
                "warning",
            )
            return redirect(url_for("snaptrade_accounts_page"))

    if authorization_id in remote_authorization_ids:
        try:
            client.connections.remove_brokerage_authorization(
                user_id=snap["snaptrade_user_id"],
                user_secret=snap["snaptrade_secret"],
                authorization_id=authorization_id,
            )
        except Exception as exc:
            # The delete is synchronous, but a timeout can lose the response
            # after SnapTrade completed it. Re-list before preserving local
            # rows; an absent authorization is positive confirmation that
            # cleanup should continue.
            try:
                still_remote = authorization_id in _remote_authorization_ids(
                    client, snap,
                )
            except Exception:
                still_remote = True
            if still_remote:
                _log.warning(
                    "SnapTrade remove_brokerage_authorization failed for "
                    "user_id=%s account=%s: %s",
                    current_user.id, snaptrade_account_id, exc,
                )
                flash(
                    "SnapTrade couldn't disconnect this brokerage, so nothing "
                    "was removed from HappyTrader. Try again.",
                    "warning",
                )
                return redirect(url_for("snaptrade_accounts_page"))

    for row in affected_rows:
        remove_snaptrade_account(
            current_user.id, row["snaptrade_account_id"],
        )

    count = len(affected_rows)
    if count == 1:
        flash("Account disconnected.", "success")
    else:
        flash(
            f"Brokerage connection disconnected. {count} linked accounts "
            "were removed; already-synced data is kept.",
            "success",
        )
    return redirect(url_for("snaptrade_accounts_page"))


# ---------------------------------------------------------------------------
# Force refresh — Connections.refresh_brokerage_authorization
# ---------------------------------------------------------------------------

# Throttle window for the manual "Refresh from broker" button. SnapTrade
# bills per refresh call (see SDK docstring: "each call to this endpoint
# incurs an additional charge"), so a misbehaving client could otherwise
# rack up cost in seconds. Ten minutes per authorization is generous for
# a user-initiated nudge — refreshes are async and SnapTrade typically
# completes the holding update in 30–60 seconds anyway, so a second
# press inside the throttle adds no real-time information.
SNAPTRADE_FORCE_REFRESH_THROTTLE_SECONDS = 600

# How long an interactive "Sync now" waits after asking SnapTrade to repoll the
# broker before reading holdings. The refresh is async; SnapTrade typically
# pushes the fresh snapshot within ~30-60s, but tying up a Flask worker that
# long is bad UX, so we give the broker a short head start and accept that a
# just-placed trade may need one more sync to appear (the next routine sync
# catches it). Env-overridable. Mirrors the value the old standalone
# "Refresh from broker" route used.
SNAPTRADE_FORCE_REFRESH_SETTLE_SECONDS = int(
    os.environ.get("SNAPTRADE_FORCE_REFRESH_SETTLE_SECONDS", "5") or "5"
)

# Settle window for the DORMANT --force-refresh CLI pass. On our real-time plan
# refresh_brokerage_authorization is a no-op (cached-plan-only; 403s), and trade
# ACTIVITIES are T+1 for every broker regardless (SnapTrade support 2026-07-10 —
# see docs / broker-sync-safety SKILL). So this window is only meaningful if we
# ever downgrade to a cached plan; the market-close cron that used it was removed.
# Kept longer than the interactive "Sync now" settle so a batch repoll would land
# in the SAME run rather than leaning on the follow-up webhook. Env-overridable.
SNAPTRADE_CRON_FORCE_REFRESH_SETTLE_SECONDS = int(
    os.environ.get("SNAPTRADE_CRON_FORCE_REFRESH_SETTLE_SECONDS", "90") or "90"
)


def _force_refresh_brokerage(user_id, snaptrade_account_id, *, throttle_seconds=None):
    """Trigger a SnapTrade ``refresh_brokerage_authorization`` for one
    linked brokerage account, with billing-aware throttle.

    Returns ``(ok: bool, message: str, throttle_remaining_s: int|None)``.

    Side effects:
      - On first call ever for this account, fetches and caches the
        ``brokerage_authorization_id`` via ``get_user_account_details``
        so subsequent presses skip that round-trip.
      - On API success, stamps ``last_force_refresh_at = NOW()``.
      - **Important**: refresh is async on SnapTrade's side. The caller
        sleeps briefly (5s) before chaining into the regular sync so
        the broker has a head start on returning fresh data — but this
        does NOT guarantee the next sync sees the refreshed snapshot.
        The honest UX is "we asked the broker to repoll; this sync may
        already include it, the next definitely will."

    Failure is non-fatal: caller should still proceed to the regular
    sync (the existing flow returns whatever SnapTrade has cached, which
    is the same outcome as before this feature shipped).
    """
    if throttle_seconds is None:
        throttle_seconds = SNAPTRADE_FORCE_REFRESH_THROTTLE_SECONDS

    cfg = _snaptrade_config()
    if not cfg:
        return (False, "Multi-broker connect is not configured.", None)

    snap = get_snaptrade_user(user_id)
    if not snap:
        return (False, "Reconnect SnapTrade — your session is no longer valid.", None)

    acc_row = get_snaptrade_account(user_id, snaptrade_account_id)
    if not acc_row:
        return (False, "Couldn't find that brokerage connection on your account.", None)

    # Throttle check — anchor on last_force_refresh_at, not last_sync_at.
    # The two are independent: a user who called "Sync now" 30 seconds
    # ago should still be allowed to press "Refresh from broker" if they
    # haven't pressed THAT button recently. Different cost profiles.
    last_refresh = acc_row.get("last_force_refresh_at")
    if last_refresh is not None:
        from datetime import datetime, timezone
        try:
            now = datetime.now(timezone.utc)
            elapsed = (now - last_refresh).total_seconds()
        except Exception:
            elapsed = float("inf")
        if elapsed < throttle_seconds:
            remaining = int(throttle_seconds - elapsed)
            mins = max(1, (remaining + 59) // 60)
            return (
                False,
                f"Already refreshed recently — try again in about {mins} "
                f"minute{'s' if mins != 1 else ''}. (SnapTrade bills per "
                f"refresh, so we space them out.)",
                remaining,
            )

    client = _get_snaptrade_client()
    if client is None:
        return (False, "SnapTrade SDK isn't installed on this server.", None)

    # Resolve the brokerage_authorization_id. Prefer the cached value;
    # fetch it via account_details on the first refresh ever for this
    # account, then cache it.
    auth_id = (acc_row.get("brokerage_authorization_id") or "").strip()
    if not auth_id:
        try:
            detail = client.account_information.get_user_account_details(
                user_id=snap["snaptrade_user_id"],
                user_secret=snap["snaptrade_secret"],
                account_id=snaptrade_account_id,
            )
        except Exception as exc:
            # Best-effort pre-pass — log the raw exception so the exact
            # status/body is diagnosable, but do NOT mark the connection
            # broken from here. Broken-detection is owned by the read path's
            # authoritative _brokerage_authorization_disabled check; inferring
            # "broken" from a per-endpoint 401/403 is the first-Fidelity
            # misclassification (see broker-sync-safety SKILL.md).
            app.logger.warning(
                "_force_refresh_brokerage: get_user_account_details failed for "
                "user_id=%s account=%s: %s: %s",
                user_id, snaptrade_account_id, type(exc).__name__, exc,
            )
            if _looks_like_auth_error(exc):
                return (
                    False,
                    "SnapTrade wouldn't look up this connection to refresh it "
                    "(it may not be permitted on the current plan).",
                    None,
                )
            return (
                False,
                "Couldn't reach SnapTrade to look up the brokerage. "
                "Try again in a minute.",
                None,
            )
        body = _unwrap_body(detail)
        if not isinstance(body, dict):
            return (False, "SnapTrade returned an unexpected account shape.", None)
        auth_id = (body.get("brokerage_authorization") or "").strip()
        if not auth_id:
            # No auth id on the account detail payload? Treat as an
            # API contract drift. Don't proceed.
            return (
                False,
                "SnapTrade didn't return a brokerage authorization for this "
                "account. Try a regular sync instead.",
                None,
            )
        # Best-effort cache. If this fails, we'll just re-fetch on the
        # next refresh — not catastrophic.
        set_snaptrade_brokerage_authorization_id(
            user_id, snaptrade_account_id, auth_id,
        )

    # Fire the refresh. SnapTrade returns ``{"detail": "Connection ...
    # scheduled for refresh"}`` on success.
    try:
        client.connections.refresh_brokerage_authorization(
            authorization_id=auth_id,
            user_id=snap["snaptrade_user_id"],
            user_secret=snap["snaptrade_secret"],
        )
    except Exception as exc:
        # Always log the raw exception first — the refresh endpoint is BILLED
        # + entitlement-gated, so its exact status/body (401 vs 403 vs 425) is
        # the only way to tell "plan doesn't allow manual refresh" from "broker
        # rate-limited" from "genuinely revoked". The auth-error branch used to
        # swallow the body entirely, leaving us blind (2026-07-09).
        app.logger.warning(
            "_force_refresh_brokerage: refresh call failed for user_id=%s "
            "auth=%s account=%s: %s: %s",
            user_id, auth_id, snaptrade_account_id, type(exc).__name__, exc,
        )
        msg = str(exc)
        # SnapTrade returns 425 / 429 when refreshes happen too often
        # broker-side (not our throttle — the broker's). Surface that
        # honestly so the user knows it's not on us.
        if any(s in msg for s in ("425", "429", "rate", "Too Many")):
            stamp_snaptrade_force_refresh_attempt(user_id, snaptrade_account_id)
            return (
                False,
                "Your broker is rate-limiting refresh requests. Wait a few "
                "minutes and try again — this is the broker's limit, not ours.",
                None,
            )
        if _looks_like_auth_error(exc):
            # 401/403 on the REFRESH endpoint ONLY. This does NOT mean the
            # connection is dead — reads on the same authorization keep working
            # when manual refresh simply isn't permitted on the plan (real case
            # 2026-07-09: every broker 403'd on refresh while holdings reads
            # returned 200). So we do NOT mark_snaptrade_connection_broken here
            # — that would false-flag every user "reconnect your broker" off an
            # entitlement error and fire reconnect emails. The read that follows
            # this pre-pass (_brokerage_authorization_disabled + the sync error
            # handler) owns authoritative broken-detection. Same lesson as the
            # first-Fidelity 402/403 misclassification (broker-sync-safety).
            return (
                False,
                "SnapTrade wouldn't refresh this connection right now (it may "
                "not be permitted on the current plan). Showing the latest data "
                "SnapTrade already has.",
                None,
            )
        return (
            False,
            "SnapTrade couldn't reach the broker to refresh right now. "
            "Try again in a minute.",
            None,
        )

    stamp_snaptrade_force_refresh_attempt(user_id, snaptrade_account_id)
    return (
        True,
        "Asked your broker to send fresh data. Continuing to sync now…",
        None,
    )


def _public_sync_label(label, tenant_id=None):
    """Account nickname, or ``Account N`` when privacy mode is on."""
    from app.privacy import shown_account
    shown = shown_account(label, tenant_id)
    return shown if shown else (label or "Account")


def _flash_and_redirect_after_sync(res, *, first_done, refreshed=False):
    """Shared post-sync UX for the single-account sync routes.

    Centralizes the three terminal outcomes so "Sync now" and "Refresh from
    broker" behave identically:

    * sync failed            → danger flash, back to accounts page.
    * pushed a seed change    → success flash + redirect to the processing
                                page (a dbt build is now running).
    * NO seed change          → info flash, NO redirect to processing. The
                                whole point of the user's request: if nothing
                                changed there's nothing to rebuild, so we don't
                                send them to a "we're processing…" page that
                                waits on a build that will never run.
    """
    if not res["ok"]:
        flash(
            res.get("user_message")
            or "SnapTrade sync didn't finish. Try again in a minute, or reconnect "
            "the broker if it keeps happening.",
            "danger",
        )
        return redirect(url_for("snaptrade_accounts_page"))

    hr, cr = res["history_rows"], res["current_rows"]
    trade_word = "trade" if hr == 1 else "trades"
    pos_word = "position" if cr == 1 else "positions"
    verb = "Refresh + sync" if refreshed else "Sync"
    label = _public_sync_label(res.get("label"), res.get("tenant_id"))
    summary = (
        f"{verb} complete for {label}. Pulled {hr:,} {trade_word} "
        f"and {cr} open {pos_word}."
    )

    if res["github_pushed"]:
        tail = (
            " We're processing now — refresh in a minute."
            if not refreshed else
            " We're processing now — refresh in a minute. If a just-placed "
            "trade still doesn't appear, that broker takes a few minutes to "
            "push to SnapTrade — try one more sync shortly."
        )
        flash(summary + tail, "success")
        qp = {}
        h = (res["github_head_sha"] or "").strip()
        if h:
            qp["sha"] = h
        # first_sync_completed is false on every newly added broker.
        # That flag used to reopen the survey for someone already onboarded.
        if not first_done:
            from app.onboarding_gate import onboarding_quiz_still_pending
            if onboarding_quiz_still_pending(current_user.id):
                qp["first"] = 1
        return redirect(url_for("sync_processing", **qp))

    if res.get("github_no_changes"):
        # Nothing changed since the last sync — broker returned the same
        # holdings/trades, so the seed is byte-identical and we deliberately
        # skipped the commit (no dbt build needed). Tell the user honestly
        # instead of pretending a rebuild is in flight.
        flash(
            f"{summary} Nothing has changed since your last sync, so there's "
            f"nothing new to process.",
            "info",
        )
        return redirect(url_for("snaptrade_accounts_page"))

    if res["github_error"]:
        _log.warning(
            "seed store write failed after sync: %s", res["github_error"],
        )
        flash(
            f"{summary} We read the broker, but couldn't store the update. "
            "Try again in a minute.",
            "warning",
        )
    elif res["github_seed_push_skipped"]:
        flash(
            f"{summary} Live dashboard updates are not turned on for this "
            f"environment.",
            "info",
        )
    return redirect(url_for("snaptrade_accounts_page"))


@app.route("/snaptrade/refresh-broker", methods=["POST"])
@login_required
def snaptrade_refresh_broker():
    """User-initiated "Refresh from broker".

    Kept as a backward-compatible alias now that **every** "Sync now" forces
    a broker repoll (see ``_sync_one_connection(force_refresh=True)``). Both
    buttons run the identical path; the per-authorization throttle inside
    ``_force_refresh_brokerage`` means pressing both within the window won't
    double-charge.

    Form fields:
        snaptrade_account_id (required): which brokerage to refresh.
        full_history_again ("1"): forwarded to the sync.
    """
    blocked = demo_block_writes("refreshing brokerage data")
    if blocked:
        return blocked
    blocked = plan_block_writes("refreshing brokerage data")
    if blocked:
        return blocked
    from app.auth import email_block_writes
    blocked = email_block_writes("refreshing brokerage data")
    if blocked:
        return blocked
    if not _snaptrade_config():
        flash("Multi-broker connect is not configured.", "danger")
        return redirect(url_for("profile", tab="account"))

    snaptrade_account_id = (request.form.get("snaptrade_account_id") or "").strip()
    if not snaptrade_account_id:
        flash("Missing account id.", "warning")
        return redirect(url_for("snaptrade_accounts_page"))

    acc_row = get_snaptrade_account(current_user.id, snaptrade_account_id)
    if not acc_row:
        flash("Couldn't find that brokerage connection on your account.", "warning")
        return redirect(url_for("snaptrade_accounts_page"))

    force_full = request.form.get("full_history_again") == "1"
    first_done = bool(acc_row.get("first_sync_completed"))
    lookback_days = _bulk_sync_lookback_days(
        first_done,
        force_full_history=force_full,
        routine_days=_routine_lookback_days(),
        full_days=SNAPTRADE_FULL_HISTORY_LOOKBACK_DAYS,
    )
    res = _sync_one_connection(
        current_user.id, acc_row, lookback_days=lookback_days, force_refresh=True,
    )
    return _flash_and_redirect_after_sync(res, first_done=first_done, refreshed=True)


# ---------------------------------------------------------------------------
# Routes — sync
# ---------------------------------------------------------------------------

@app.route("/snaptrade/sync", methods=["POST"])
@login_required
def snaptrade_sync():
    """Sync one or all SnapTrade-managed broker accounts.

    Form fields:
        sync_all: "1" to sync every linked SnapTrade account.
        snaptrade_account_id (optional, ignored when ``sync_all=1``).
        full_history_again: "1" to force the full ~5-year window for
            every row regardless of first-sync state.
    """
    blocked = demo_block_writes("syncing brokerage data")
    if blocked:
        return blocked
    blocked = plan_block_writes("syncing brokerage data")
    if blocked:
        return blocked
    from app.auth import email_block_writes
    blocked = email_block_writes("syncing brokerage data")
    if blocked:
        return blocked
    if not _snaptrade_config():
        flash("Multi-broker connect is not configured.", "danger")
        return redirect(url_for("profile", tab="account"))

    sync_all = request.form.get("sync_all") == "1"
    force_full = request.form.get("full_history_again") == "1"

    if sync_all:
        return _sync_all_for_user(current_user.id, force_full_history=force_full)

    snaptrade_account_id = (request.form.get("snaptrade_account_id") or "").strip()
    if not snaptrade_account_id:
        flash("Missing account id.", "warning")
        return redirect(url_for("snaptrade_accounts_page"))

    acc_row = get_snaptrade_account(current_user.id, snaptrade_account_id)
    if not acc_row:
        flash("Couldn't find that brokerage connection on your account.", "warning")
        return redirect(url_for("snaptrade_accounts_page"))

    first_done = bool(acc_row.get("first_sync_completed"))
    lookback_days = _bulk_sync_lookback_days(
        first_done,
        force_full_history=force_full,
        routine_days=_routine_lookback_days(),
        full_days=SNAPTRADE_FULL_HISTORY_LOOKBACK_DAYS,
    )
    # "Sync now" forces a broker repoll — a sync that only re-reads SnapTrade's
    # cache is pointless when the cache is stale (the whole point of syncing is
    # to get fresh data). Throttled + non-fatal inside _sync_one_connection.
    res = _sync_one_connection(
        current_user.id, acc_row, lookback_days=lookback_days, force_refresh=True,
    )
    return _flash_and_redirect_after_sync(res, first_done=first_done, refreshed=True)


# ---------------------------------------------------------------------------
# Sync orchestration
# ---------------------------------------------------------------------------

def _market_closed_all_day(now=None):
    """True when the US equity market is closed for the ENTIRE current ET day
    (i.e. a weekend).

    Used to make the webhook auto-sync HISTORY-ONLY on days with no live
    session: broker marks/balances drift on every read, and pushing that drift
    triggers a full dbt build for ZERO trade activity. On a weekend we still
    ingest new fills (Friday's T+1 activities post Saturday) but skip the
    snapshot rewrite. Weekday holidays are intentionally NOT special-cased — a
    holiday just does one full sync that mostly no-ops; not worth a calendar.
    """
    from zoneinfo import ZoneInfo

    et = ZoneInfo("America/New_York")
    now_et = now or datetime.now(et)
    if now_et.tzinfo is None:
        now_et = now_et.replace(tzinfo=et)
    now_et = now_et.astimezone(et)
    return now_et.weekday() >= 5


def _sync_one_connection(user_id, acc_row, *, lookback_days, force_refresh=False, defer_push=False,
                         skip_activities=False, history_only=False):
    """Sync ONE SnapTrade-managed broker account end-to-end.

    Returns a structured dict like ``_sync_one_connection`` in
    app.schwab. Never raises — failures land as
    ``{"ok": False, "error": "...", ...}`` so multi-account loops
    survive one bad row.

    ``force_refresh`` — when True, ask SnapTrade to repoll the broker
    (``refresh_brokerage_authorization``) and wait a short settle window
    BEFORE reading holdings. This is what an interactive "Sync now" wants:
    a sync that only re-reads SnapTrade's cache is pointless if the cache
    is stale (June 2026: user_id=9 frozen on a 7-day-old cache while every
    sync "succeeded"). The refresh is BILLED PER CALL and THROTTLED per
    authorization (see ``SNAPTRADE_FORCE_REFRESH_THROTTLE_SECONDS``), so a
    rapid double-click won't double-charge, and a throttled/failed refresh
    is NON-FATAL — we fall through to the normal read (same outcome as
    before this feature). The daily cron leaves this False on purpose:
    SnapTrade already auto-refreshes connections on its own cadence, and
    forcing a (billed, async) refresh per connection per night would
    multiply cost for data that lands too late for that same run anyway —
    stalled connections are caught instead by the holdings-freshness
    backstop in ``_run_sync``.

    ``skip_activities`` — pass True for the INTRADAY POLL (read the real-time
    ``recent_orders`` feed only, skip the T+1 ``activities`` feed). See
    ``_run_sync`` for the full rationale.

    ``history_only`` — pass True to push only new trade fills and leave the
    positions/balances snapshots untouched (the WEEKEND auto-sync uses this to
    avoid rebuilding the warehouse on snapshot drift while markets are closed,
    yet still ingest Friday's T+1 fills). See ``_run_sync``.
    """
    snaptrade_account_id = acc_row["snaptrade_account_id"]
    label = (
        acc_row.get("display_nickname")
        or acc_row.get("account_name")
        or snaptrade_account_id
    )
    out = {
        "ok": False,
        "label": label,
        "snaptrade_account_id": snaptrade_account_id,
        "first_done_before": bool(acc_row.get("first_sync_completed")),
        "history_rows": 0,
        "current_rows": 0,
        "lookback_days": lookback_days,
        "github_pushed": False,
        "github_head_sha": None,
        "github_error": None,
        "github_seed_push_skipped": False,
        "github_skip_reason": None,
        "github_no_changes": False,
        "transactions_initial_sync_completed": False,
        "error": None,
        "user_message": None,
        "tenant_id": acc_row.get("tenant_id"),
    }

    # MANDATORY plan gate (reverse trial, see app/plan.py): a lapsed trial
    # freezes the mirror — no syncs, however they were triggered (webhook,
    # cron, manual route). This chokepoint covers every entry point. Fails
    # OPEN inside user_sync_allowed, and deliberately does NOT record a sync
    # attempt/error: a frozen skip is a plan state, not a connection problem,
    # and must never trip the broken-connection banner or reminder emails.
    try:
        from app.plan import user_sync_allowed
        _plan_allowed = user_sync_allowed(user_id)
    except Exception:
        _plan_allowed = True
    if not _plan_allowed:
        out["error"] = "plan_frozen"
        app.logger.info(
            "SnapTrade sync skipped (trial lapsed, mirror frozen) "
            "user_id=%s account=%s", user_id, snaptrade_account_id,
        )
        return out

    snapshot_generation = None
    if not history_only:
        try:
            # Reserve ordering before any broker snapshot read. Seed writers
            # later accept positions/balances and health metadata only while
            # no newer fetch has started for this account.
            snapshot_generation = begin_snaptrade_snapshot_sync(
                user_id, snaptrade_account_id,
            )
            if snapshot_generation is None:
                raise RuntimeError(
                    "Could not reserve SnapTrade snapshot write generation."
                )
        except Exception as exc:
            out["error"] = "snapshot_ordering_unavailable"
            app.logger.warning(
                "SnapTrade sync could not reserve snapshot generation "
                "user_id=%s account=%s: %s",
                user_id, snaptrade_account_id, exc,
            )
            return out

    snap = get_snaptrade_user(user_id)
    client = _get_snaptrade_client()
    if not snap or not client:
        out["error"] = "session_expired"
        record_snaptrade_sync_attempt(
            user_id, snaptrade_account_id, error="session_expired",
            snapshot_generation=snapshot_generation,
        )
        return out

    # Interactive "Sync now" / "Refresh from broker": ask SnapTrade to repoll
    # the broker first, then give it a short head start before reading. A sync
    # that only re-reads SnapTrade's cache is worthless when the cache is
    # stale. Non-fatal: a throttled/failed refresh falls through to the normal
    # read (same outcome as before this feature). The per-authorization
    # throttle inside _force_refresh_brokerage protects us from double-billing
    # on rapid clicks.
    if force_refresh:
        try:
            with snaptrade_sync_timeout():
                ok_r, msg_r, _rem = _force_refresh_brokerage(user_id, snaptrade_account_id)
            app.logger.info(
                "SnapTrade force-refresh before sync user_id=%s account=%s: ok=%s (%s)",
                user_id, snaptrade_account_id, ok_r, msg_r,
            )
            if ok_r:
                import time
                time.sleep(SNAPTRADE_FORCE_REFRESH_SETTLE_SECONDS)
        except Exception as _exc:
            app.logger.warning(
                "SnapTrade force-refresh raised (non-fatal) user_id=%s account=%s: %s",
                user_id, snaptrade_account_id, _exc,
            )

    try:
        with snaptrade_sync_timeout():
            result = _run_sync(
                user_id,
                client,
                snap=snap,
                acc_row=acc_row,
                lookback_days=lookback_days,
                defer_push=defer_push,
                skip_activities=skip_activities,
                history_only=history_only,
                snapshot_generation=snapshot_generation,
            )
        # A successful SnapTrade read is not yet a completed first sync:
        # SnapTrade's authoritative transaction-status flag must confirm that
        # its historical archive is fully indexed, and the resulting seed write
        # must be durable. Positions and recent orders can arrive before that
        # flag, so neither a snapshot nor non-empty combined history proves the
        # multi-year activities archive is ready.
        # Deferred cron pushes are marked by the batch caller only after its
        # single commit succeeds.
        write_landed = bool(
            result.get("github_pushed") or result.get("github_no_changes")
        )
        snapshot_superseded = bool(result.get("snapshot_superseded"))
        # A newer fetch owns the snapshot slot. History may still have
        # landed, but this generation must not start the trial clock or
        # flip first-sync — and it is not a failed write to retry.
        seed_write_confirmed = write_landed and not snapshot_superseded
        no_seed_write_required = (
            result.get("github_skip_reason")
            == "history_only_no_new_trades"
        )
        if (
            not result.get("deferred")
            and not write_landed
            and not no_seed_write_required
        ):
            # A broker read is not a successful sync until the normalized
            # frames are durable.  Webhook callers retry only ``ok=False``;
            # returning green here permanently loses transient option marks
            # when the inline seed write fails.
            detail = str(
                result.get("github_error")
                or result.get("github_skip_reason")
                or "seed write was not confirmed"
            )
            sync_error = f"seed_write_failed:{detail}"[:500]
            app.logger.error(
                "SnapTrade seed write failed for user_id=%s account=%s: %s",
                user_id, snaptrade_account_id, detail,
            )
            record_snaptrade_sync_attempt(
                user_id, snaptrade_account_id, error=sync_error,
                snapshot_generation=snapshot_generation,
            )
            record_snaptrade_sync_observation(
                user_id, snaptrade_account_id,
                broker_slug=acc_row.get("broker_slug"), ok=False,
            )
            out.update({
                "history_rows": int(result.get("history_rows", 0) or 0),
                "current_rows": int(result.get("current_rows", 0) or 0),
                "github_error": result.get("github_error") or detail,
                "github_seed_push_skipped": bool(
                    result.get("github_seed_push_skipped")
                ),
                "github_skip_reason": result.get("github_skip_reason"),
                "error": "seed_write_failed",
            })
            return out
        history_ready = bool(
            result.get("transactions_initial_sync_completed")
        )
        if (
            not result.get("deferred")
            and seed_write_confirmed
            and history_ready
        ):
            mark_snaptrade_first_sync_completed(
                user_id, snaptrade_account_id,
                snapshot_generation=snapshot_generation,
            )
        clear_snaptrade_connection_broken(
            user_id, snaptrade_account_id,
            snapshot_generation=snapshot_generation,
        )
        record_snaptrade_sync_attempt(
            user_id, snaptrade_account_id, error=None,
            snapshot_generation=snapshot_generation,
        )
        # Reverse trial: the 30-day clock starts when a real brokerage has
        # data, not on Alpaca Paper and not merely after a broker read.
        # start_trial_clock no-ops the stamp without a non-paper tenant
        # (and clears a stale paper-only date). It never rewrites a date
        # that already belongs to a real brokerage. Deferred cron reads
        # have not written their batch yet, so the caller starts the clock
        # only after that batch is durable (including a byte-identical no-op).
        if not result.get("deferred") and seed_write_confirmed:
            try:
                from app.plan import start_trial_clock
                start_trial_clock(user_id)
            except Exception:
                pass
        # Persist SnapTrade's honest "broker data as of" timestamp (best-effort;
        # None is a no-op so a missing signal never clobbers a good value).
        record_snaptrade_holdings_sync(
            user_id, snaptrade_account_id,
            result.get("holdings_last_successful_sync"),
            snapshot_generation=snapshot_generation,
        )
        # Append a per-run observation row (CLOSE-BASED REPORTING Phase 3):
        # full history of how late after the close SnapTrade's
        # holdings_last_successful_sync actually advances, so we can retime
        # the cron precisely. Best-effort — never breaks a successful sync.
        record_snaptrade_sync_observation(
            user_id, snaptrade_account_id,
            broker_slug=acc_row.get("broker_slug"),
            holdings_last_successful_sync=result.get("holdings_last_successful_sync"),
            ok=True,
        )
        out.update({
            "ok": True,
            "history_rows": int(result.get("history_rows", 0) or 0),
            "current_rows": int(result.get("current_rows", 0) or 0),
            "lookback_days": int(result.get("lookback_days", lookback_days) or lookback_days),
            "github_pushed": bool(result.get("github_pushed")),
            "github_head_sha": (result.get("github_head_sha") or None),
            "github_error": result.get("github_error"),
            "github_seed_push_skipped": bool(result.get("github_seed_push_skipped")),
            "github_skip_reason": result.get("github_skip_reason"),
            "github_no_changes": bool(result.get("github_no_changes")),
            "snapshot_superseded": bool(result.get("snapshot_superseded")),
            "transactions_initial_sync_completed": history_ready,
        })
        # Deferred-push mode: carry the normalized frames back so the batch
        # caller (nightly cron) can merge every account into ONE commit. The
        # per-account push has NOT happened yet (github_pushed stays False).
        if result.get("deferred"):
            out["deferred"] = True
            out["frames"] = {
                "account_name": result.get("account_name"),
                "tenant_id": result.get("tenant_id"),
                "history_df": result.get("history_df"),
                "current_df": result.get("current_df"),
                "balances_df": result.get("balances_df"),
                "skip_history": bool(result.get("skip_history")),
                "user_id": user_id,
                "snapshot_account_id": snaptrade_account_id,
                "snapshot_generation": result.get("snapshot_generation"),
                # #292 keeps prior bond rows when positions/all is down.
                # The inline writer already receives this. The nightly batch
                # only sees what is copied onto the deferred frames.
                "preserve_current_security_types": result.get(
                    "preserve_current_security_types"
                ) or (),
            }
        # data_ready email fires after the warehouse rebuild flushes the
        # cache (app/cache_ops.py), not here — seed write is not yet
        # queryable on Overview.
    except _SnapTradeAuthError as auth_exc:
        # Log the SDK exception we classified as auth-revoked BEFORE
        # flagging the row, so admin debugging of "why is this brand-new
        # connection flagged broken" is a one-line grep rather than
        # silent state. See broker-sync-safety SKILL.md (first-Fidelity-
        # connection misclassification, May 2026): the `_looks_like_auth_error`
        # heuristic catches any "401"/"403" substring, which is too broad
        # for Fidelity's first-sync handshake window where SnapTrade
        # sometimes returns 4xx for non-revocation reasons.
        orig = getattr(auth_exc, "original", auth_exc)
        endpoint = getattr(auth_exc, "endpoint", "unknown")
        broker_slug = acc_row.get("broker_slug") or "unknown"

        # DEBOUNCE the disabled-flag signal specifically (2026-09-04 incident:
        # SnapTrade's own `list_brokerage_authorizations.disabled` boolean was
        # observed flapping true -> false -> true within a single Schwab
        # authorization's ~15-min intraday-poll cadence — user_id=9 got 3
        # separate "reconnect your broker" email bursts (6 accounts each) in
        # under 3 hours while the connection was never actually dead (it
        # self-healed on the very next poll every time). A single disabled=
        # true read is no longer enough to trip the user-facing banner/email;
        # require the SAME signal on two CONSECUTIVE sync attempts for this
        # account first. `acc_row["last_sync_error"]` reflects the PREVIOUS
        # attempt (this row was fetched before this run began), while
        # `connection_broken_at` distinguishes a still-broken connection
        # from a stale pre-reconnect error marker. Together they are a free,
        # already-persisted debounce state — no schema change. The
        # activities-feed auth-error path (revoked/expired grant, a real API
        # rejection) is NOT debounced — that signal has never been observed
        # to flap and delaying it would leave a genuinely revoked connection
        # silently unsynced for an extra cycle.
        prior_error = acc_row.get("last_sync_error") or ""
        prior_pending = (
            prior_error
            == f"connection_broken_pending:{_DISABLED_FLAG_ENDPOINT}"
        )
        already_broken = bool(acc_row.get("connection_broken_at"))
        # A 401/403, a stale holdings timestamp, or a warehouse-write
        # failure must not flip connection_broken_at. Only SnapTrade's
        # disabled-authorization flag (debounced below) or text that the
        # grant itself is revoked does. The reason is still stored, under
        # a prefix the reconnect badge does not treat as "reconnect".
        real_disable = (
            endpoint == _DISABLED_FLAG_ENDPOINT
            or _disabled_authorization_message(orig)
        )
        from app.sync_log import log_sync_failure, redact_sync_log
        if not real_disable:
            log_sync_failure(
                "auth",
                detail=(
                    "endpoint=%s exc_type=%s msg=%s"
                    % (endpoint, type(orig).__name__, redact_sync_log(orig))
                ),
                broker=broker_slug,
            )
            record_snaptrade_sync_attempt(
                user_id, snaptrade_account_id,
                error=f"sync_error:{endpoint}"[:500],
                snapshot_generation=snapshot_generation,
            )
            record_snaptrade_sync_observation(
                user_id, snaptrade_account_id,
                broker_slug=acc_row.get("broker_slug"), ok=False,
            )
            out["error"] = "sync_error"
            return out
        if (
            endpoint == _DISABLED_FLAG_ENDPOINT
            and not prior_pending
            and not already_broken
        ):
            log_sync_failure(
                "connection_pending",
                detail=(
                    "pending endpoint=%s exc_type=%s msg=%s"
                    % (endpoint, type(orig).__name__, redact_sync_log(orig))
                ),
                broker=broker_slug,
            )
            record_snaptrade_sync_attempt(
                user_id, snaptrade_account_id,
                error=f"connection_broken_pending:{endpoint}",
                snapshot_generation=snapshot_generation,
            )
            record_snaptrade_sync_observation(
                user_id, snaptrade_account_id,
                broker_slug=acc_row.get("broker_slug"), ok=False,
            )
            out["error"] = "connection_broken_pending"
            return out

        log_sync_failure(
            "connection_broken",
            detail=(
                "endpoint=%s exc_type=%s msg=%s"
                % (endpoint, type(orig).__name__, redact_sync_log(orig))
            ),
            broker=broker_slug,
        )
        mark_snaptrade_connection_broken(
            user_id, snaptrade_account_id,
            snapshot_generation=snapshot_generation,
        )
        record_snaptrade_sync_attempt(
            user_id, snaptrade_account_id, error=f"connection_broken:{endpoint}",
            snapshot_generation=snapshot_generation,
        )
        record_snaptrade_sync_observation(
            user_id, snaptrade_account_id,
            broker_slug=acc_row.get("broker_slug"), ok=False,
        )
        out["error"] = "connection_broken"
    except _SnapTradeStepError as step_exc:
        out["error"] = f"{step_exc.step}:{step_exc.status}"
        out["user_message"] = step_exc.user_message
        from app.sync_log import redact_sync_log
        record_snaptrade_sync_attempt(
            user_id, snaptrade_account_id,
            error=redact_sync_log(step_exc)[:500],
            snapshot_generation=snapshot_generation,
        )
        record_snaptrade_sync_observation(
            user_id, snaptrade_account_id,
            broker_slug=acc_row.get("broker_slug"), ok=False,
        )
    except Exception as exc:
        # Stderr, not logger.exception: the cron's Render log is the only
        # place this survives, and the line must not carry account ids,
        # user ids, or the raw exception text.
        from app.sync_log import log_sync_failure, redact_sync_log
        log_sync_failure(
            "unexpected", exc=exc, broker=acc_row.get("broker_slug"),
        )
        record_snaptrade_sync_attempt(
            user_id, snaptrade_account_id,
            error=redact_sync_log(exc)[:500],
            snapshot_generation=snapshot_generation,
        )
        record_snaptrade_sync_observation(
            user_id, snaptrade_account_id,
            broker_slug=acc_row.get("broker_slug"), ok=False,
        )
        out["error"] = "unknown"
    return out


def _sync_all_for_user(user_id, *, force_full_history=False):
    """Iterate every SnapTrade account for ``user_id`` and sync each.

    Returns a Flask redirect. Mirrors ``_schwab_sync_all_for_user``
    exactly — same per-row lookback decision, same redirect to
    ``sync_processing`` when at least one push lands, same flash
    summary phrasing.
    """
    rows = get_snaptrade_accounts(user_id) or []
    if not rows:
        flash("No brokerage accounts connected via SnapTrade yet.", "warning")
        return redirect(url_for("snaptrade_accounts_page"))

    routine_days = _routine_lookback_days()
    full_days = SNAPTRADE_FULL_HISTORY_LOOKBACK_DAYS
    successes = []
    failures = []
    last_pushed_sha = None
    any_first_run = False

    # "Sync All" forces a broker repoll like single-account Sync now. Fire all
    # refreshes UP FRONT and sleep ONCE afterward so the bulk request adds a
    # single settle window, not one per account (a 5-account user would
    # otherwise tie up a worker for 5 × the settle window). Each refresh is
    # throttled + non-fatal; the per-account syncs below then read the freshly
    # repolled snapshot with force_refresh=False (no further per-account wait).
    refreshed_any = False
    for acc_row in rows:
        try:
            with snaptrade_sync_timeout():
                ok_r, _msg_r, _rem = _force_refresh_brokerage(
                    user_id, acc_row["snaptrade_account_id"],
                )
            refreshed_any = refreshed_any or bool(ok_r)
        except Exception as _exc:
            app.logger.warning(
                "SnapTrade bulk force-refresh raised (non-fatal) user_id=%s "
                "account=%s: %s",
                user_id, acc_row.get("snaptrade_account_id"), _exc,
            )
    if refreshed_any:
        import time
        time.sleep(SNAPTRADE_FORCE_REFRESH_SETTLE_SECONDS)

    for acc_row in rows:
        first_done = bool(acc_row.get("first_sync_completed"))
        if not first_done:
            any_first_run = True
        lookback = _bulk_sync_lookback_days(
            first_done,
            force_full_history=force_full_history,
            routine_days=routine_days,
            full_days=full_days,
        )
        res = _sync_one_connection(user_id, acc_row, lookback_days=lookback)
        if res["ok"]:
            successes.append(res)
            if res["github_pushed"] and res["github_head_sha"]:
                last_pushed_sha = res["github_head_sha"]
        else:
            failures.append({
                "label": _public_sync_label(res.get("label"), res.get("tenant_id")),
                "reason": public_sync_failure_reason(
                    res.get("error"), res.get("user_message"),
                ),
            })

    parts = []
    history_pending_accounts = []  # accounts where positions came through but trades didn't
    if successes:
        per_account = ", ".join(
            f"{_public_sync_label(s.get('label'), s.get('tenant_id'))}: "
            f"{s['history_rows']:,} {'trade' if s['history_rows'] == 1 else 'trades'}, "
            f"{s['current_rows']} open {'position' if s['current_rows'] == 1 else 'positions'}"
            for s in successes
        )
        n_ok = len(successes)
        account_word = "account" if n_ok == 1 else "accounts"
        parts.append(f"Synced {n_ok} broker {account_word} — {per_account}.")
        # Detect the rare case where SnapTrade has positions but no
        # trades from EITHER source (activities or orders). Now that
        # we read both endpoints, ``history_rows == 0`` means SnapTrade
        # hasn't ingested ANY trade signal yet — either a brand-new
        # connection still being backfilled, or an account that
        # genuinely has zero recent trades. Tell the user honestly
        # rather than letting them stare at an empty positions page.
        history_pending_accounts = [
            _public_sync_label(s.get("label"), s.get("tenant_id"))
            for s in successes
            if int(s.get("history_rows") or 0) == 0
            and int(s.get("current_rows") or 0) > 0
        ]
        # If every successful account was a no-op (broker returned identical
        # data), say so — no commit, no dbt build. Avoids implying a rebuild
        # is in flight when nothing changed.
        if not last_pushed_sha and all(
            s.get("github_no_changes") for s in successes
        ):
            parts.append(
                "Nothing has changed since your last sync, so there's nothing "
                "new to process."
            )
    if failures:
        per_failure = ", ".join(f"{f['label']} ({f['reason']})" for f in failures)
        parts.append(f"Failed: {per_failure}.")
    if history_pending_accounts:
        parts.append(
            f"Heads up: current positions are in for "
            f"{', '.join(history_pending_accounts)}, but trade history "
            f"hasn't arrived yet. That's common on a new connection. "
            f"Sync again in 30 minutes. If it's still empty after a few "
            f"hours, the broker may not have recent trades on file."
        )
    summary = " ".join(parts) or "Nothing to sync."

    if last_pushed_sha:
        flash(
            f"{summary} We're processing your data now — refresh in a minute.",
            "success" if not failures else "warning",
        )
        qp = {"sha": last_pushed_sha}
        if any_first_run:
            from app.onboarding_gate import onboarding_quiz_still_pending
            if onboarding_quiz_still_pending(user_id):
                qp["first"] = 1
        return redirect(url_for("sync_processing", **qp))

    if failures and not successes:
        flash(summary, "danger")
    elif failures:
        flash(summary, "warning")
    else:
        flash(summary, "info")
    return redirect(url_for("snaptrade_accounts_page"))


# ---------------------------------------------------------------------------
# The sync itself — broker fetches, normalize, push
# ---------------------------------------------------------------------------

# Endpoint tag used for the AUTHORITATIVE disabled-connection gate (see
# ``_brokerage_authorization_disabled`` / ``_run_sync``). Shared constant so
# the raise site and the debounce check in ``_sync_one_connection`` can never
# drift apart on the literal string.
_DISABLED_FLAG_ENDPOINT = "connections.list_brokerage_authorizations[disabled=true]"


class _SnapTradeAuthError(RuntimeError):
    """Raised when SnapTrade reports the broker connection is broken
    (user revoked access at the broker, MFA expired, etc). Caught by
    ``_sync_one_connection`` to flag the account for reconnection.

    Carries ``endpoint`` (which SnapTrade call failed) and the original
    exception so the caller can log a single line that pinpoints which
    surface SnapTrade rejected. Without this, the silent flagging of
    ``connection_broken_at`` was a debugging black box — see
    broker-sync-safety SKILL.md note on first-Fidelity-connection
    misclassification (May 2026)."""

    def __init__(self, endpoint: str, exc: Exception):
        self.endpoint = endpoint
        self.original = exc
        super().__init__(f"{endpoint}: {exc}")


class _SnapTradeStepError(RuntimeError):
    """A sync read failed. ``step`` is accounts, holdings, activities, or orders."""

    def __init__(self, step: str, endpoint: str, status, exc: Exception):
        self.step = step
        self.endpoint = endpoint
        self.status = status
        self.original = exc
        self.user_message = _sync_user_reason(step, status)
        super().__init__(f"{step} {endpoint} status={status}: {exc}")


def _snaptrade_http_status(exc) -> str:
    """HTTP status, or ``timeout``, from a SnapTrade SDK / urllib3 error."""
    status = getattr(exc, "status", None)
    if status not in (None, ""):
        return str(status)
    name = type(exc).__name__.lower()
    text = str(exc).lower()
    if "timeout" in name or "timed out" in text or "timeout" in text:
        return "timeout"
    import re
    match = re.search(r"\((\d{3})\)", str(exc))
    if match:
        return match.group(1)
    return "none"


def _log_snaptrade_sync_error(step: str, endpoint: str, _account_id, exc) -> str:
    """One grep-able line: step, endpoint, and status. Returns the status.

    The account id is not printed.
    """
    status = _snaptrade_http_status(exc)
    from app.sync_log import log_sync_failure, redact_sync_log, sync_failure_category
    detail = (
        f"step={step} endpoint={endpoint} status={status} "
        f"error={type(exc).__name__}: {redact_sync_log(exc)}"
    )
    log_sync_failure(sync_failure_category(detail, exc), detail=detail)
    return status


def public_sync_failure_reason(error, user_message=None) -> str:
    """Clause for a sync-failure flash. Never a stack trace or raw exception.

    A prepared ``user_message`` is shown as-is when it is a short single
    line. Internal codes (``connection_broken``, ``unknown``, a stored
    exception string) become a sentence the trader can act on.
    """
    text = str(user_message or "").strip()
    if text and "Traceback" not in text and "\n" not in text and len(text) <= 240:
        return text
    code = str(error or "").strip()
    known = {
        "connection_broken": "reconnect the broker first",
        "connection_broken_pending": "the broker didn't answer. Try again in a minute",
        "session_expired": "the sign-in session expired. Connect again",
        "plan_frozen": "updates are paused until the plan is active",
        "seed_write_failed": "the update could not be stored",
        "snapshot_ordering_unavailable": "another sync is already running",
        "unknown": "the sync didn't finish. Try again in a minute",
    }
    if code in known:
        return known[code]
    return "the sync didn't finish. Try again in a minute"


def _sync_user_reason(step: str, status) -> str:
    """Short sentence for the sync flash. No account name, no response body."""
    what = {
        "accounts": "your accounts",
        "holdings": "your holdings",
        "activities": "your trade history",
        "orders": "today's orders",
    }.get(step, "SnapTrade")
    code = str(status or "")
    if code == "timeout":
        return f"SnapTrade timed out while reading {what}. Try again in a minute."
    if code in ("429", "425"):
        return "Your broker is rate-limiting this sync. Wait a few minutes and try again."
    if code in ("401", "403"):
        return "SnapTrade refused this sync. Reconnect the broker if it keeps happening."
    if code.isdigit():
        return f"SnapTrade couldn't read {what} (HTTP {code}). Try again in a minute."
    return f"SnapTrade couldn't read {what}. Try again in a minute."


def _disabled_authorization_message(exc) -> bool:
    """True when SnapTrade's own text says the brokerage grant is dead.

    A bare HTTP 401/403 is not enough. Those show up on endpoints a
    broker does not offer (option holdings, recent orders) and on
    transient refusals. Only the disabled-authorization wording, the
    ``disabled=true`` flag, and the CONNECTION_BROKEN webhook may mark
    a connection broken.
    """
    low = str(exc or "").lower()
    needles = (
        "authorization disabled",
        "authorization expired",
        "auth revoked",
        "reconnect required",
    )
    return any(needle in low for needle in needles)


def _raise_snaptrade_step(step, endpoint, account_id, exc):
    """Log the SnapTrade failure, then raise a step error (or auth error).

    A bare 401/403 stays a step error so the account records the miss
    without ``connection_broken_at``. Wording that the grant itself is
    disabled still raises ``_SnapTradeAuthError``.
    """
    status = _log_snaptrade_sync_error(step, endpoint, account_id, exc)
    if _disabled_authorization_message(exc):
        raise _SnapTradeAuthError(endpoint, exc)
    raise _SnapTradeStepError(step, endpoint, status, exc)


def _brokerage_authorization_disabled(client, snap, acc_row, *, user_id):
    """Authoritative health check: has SnapTrade DISABLED this brokerage
    authorization (broker requires reconnection)?

    Returns:
      ``True``  — SnapTrade explicitly reports the authorization disabled.
      ``False`` — SnapTrade reports it enabled.
      ``None``  — couldn't determine (no auth id, API error, unexpected
                  shape). ``None`` means "change nothing", so a transient
                  metadata blip never false-flags a healthy connection.

    Why this exists: a disabled SnapTrade connection keeps serving the
    LAST-CACHED positions/balances, so the authoritative fetch helpers in
    ``_run_sync`` succeed with stale data and the row silently freezes
    (real case June 2026: ``user_id=9`` Schwab accounts stuck on a June 8
    snapshot while ``connection_status`` still read 'active' and no
    reconnect banner ever fired). The brokerage authorization's own
    ``disabled`` boolean is the ONLY reliable signal that separates "live"
    from "serving stale cache". We deliberately do NOT infer this from the
    recent-orders 402/403 — that endpoint's permissions are broker-specific
    and a prior fix removed it from auth classification (see
    broker-sync-safety SKILL.md, first-Fidelity misclassification).
    """
    snap_user_id = snap.get("snaptrade_user_id") if snap else None
    snap_secret = snap.get("snaptrade_secret") if snap else None
    snaptrade_account_id = acc_row.get("snaptrade_account_id")
    if not (snap_user_id and snap_secret):
        return None

    auth_id = (acc_row.get("brokerage_authorization_id") or "").strip()
    # Resolve + cache the auth id on first use (mirrors
    # _force_refresh_brokerage) so later runs skip this round-trip.
    if not auth_id and snaptrade_account_id:
        try:
            detail = client.account_information.get_user_account_details(
                user_id=snap_user_id,
                user_secret=snap_secret,
                account_id=snaptrade_account_id,
            )
            body = _unwrap_body(detail)
            if isinstance(body, dict):
                auth_id = (body.get("brokerage_authorization") or "").strip()
                if auth_id:
                    try:
                        set_snaptrade_brokerage_authorization_id(
                            user_id, snaptrade_account_id, auth_id,
                        )
                    except Exception as exc:
                        # Cache write only — resolution still succeeded,
                        # we just re-pay the lookup next run.
                        _log.warning(
                            "could not cache brokerage_authorization_id for "
                            "account %s: %s", snaptrade_account_id, exc,
                        )
        except Exception as exc:
            _log.warning(
                "auth-id resolution failed for snaptrade account %s "
                "(disabled-check skipped this run): %s",
                snaptrade_account_id, exc,
            )
            return None
    if not auth_id:
        return None

    try:
        auth_resp = client.connections.list_brokerage_authorizations(
            user_id=snap_user_id,
            user_secret=snap_secret,
        )
    except Exception:
        return None
    auth_body = _unwrap_body(auth_resp)
    if isinstance(auth_body, dict):
        auths = auth_body.get("authorizations", []) or []
    elif isinstance(auth_body, list):
        auths = auth_body
    else:
        return None
    for auth in auths:
        if not isinstance(auth, dict):
            try:
                auth = auth.to_dict() if hasattr(auth, "to_dict") else {}
            except Exception:
                continue
        if (auth.get("id") or "").strip() == auth_id:
            return bool(auth.get("disabled"))
    return None


def _run_sync(user_id, client, *, snap, acc_row, lookback_days, defer_push=False,
              skip_activities=False, history_only=False,
              snapshot_generation=None):
    """Pull activities + positions + balances from SnapTrade,
    normalize, push to GitHub seeds.

    Mirrors ``app.schwab._run_sync`` shape so the orchestration layer
    can treat the two connectors identically.

    ``defer_push`` — when True, do everything EXCEPT the GitHub commit:
    return the normalized frames (``history_df`` / ``current_df`` /
    ``balances_df`` + tenant metadata) so a multi-account caller (the nightly
    backstop cron) can merge every account and push ONE commit instead of one
    per account. The single-account webhook / Sync-now paths leave this False
    and push inline as before.

    ``skip_activities`` — when True, DON'T read the ``activities`` feed; use
    only the real-time ``recent_orders`` feed for trade history (positions +
    balances still read as normal). This is the INTRADAY POLL path. Rationale
    (SnapTrade support 2026-07-10): ``activities`` are T+1 for every broker —
    reading them every few minutes is wasted work and never carries today's
    fill. ``recent_orders`` IS real-time on read even for brokers whose
    background holdings poll (and thus the ACCOUNT_HOLDINGS_UPDATED webhook)
    lags — proven live for a Schwab account whose ``holdings_last_successful_
    sync`` was ~19h stale yet ``recent_orders`` returned the just-closed
    contracts. So the intraday poll reads orders to surface same-day trades
    without waiting on the daily Schwab holdings webhook; the 23:00 backstop
    and webhook syncs (which DO read activities) reconcile the authoritative
    copy overnight. The seed merge is monotonic + cross-source-deduped, so a
    later activities row for the same fill collapses onto the order row.

    ``history_only`` — when True, push ONLY new trade fills (trade_history);
    NEVER rewrite the positions/balances snapshots. Same push shape as the
    intraday poll, but DECOUPLED from ``skip_activities`` so a caller can still
    READ activities (e.g. the WEEKEND auto-sync, which must catch Friday's T+1
    fills that post Saturday) while suppressing the snapshot churn that would
    otherwise trigger a full dbt build for nothing but drifting marks. A sync
    with no new fills then becomes a true no-op. (``skip_activities`` implies
    ``history_only`` — the intraday poll wants both.)
    """
    snaptrade_account_id = acc_row["snaptrade_account_id"]
    account_name = acc_row["account_name"]
    snap_user_id = snap["snaptrade_user_id"]
    snap_secret = snap["snaptrade_secret"]

    # v2 tenancy: resolve tenant_id BEFORE any external API calls so a
    # SnapTrade error doesn't leave us without a stable tenant key.
    tenant_id = _ensure_snaptrade_tenant_id(
        user_id=user_id,
        snaptrade_account_id=snaptrade_account_id,
        account_name=account_name,
        account_mask=acc_row.get("account_number_masked"),
        broker_label=acc_row.get("broker_slug"),
        institution_account_id=acc_row.get("institution_account_id"),
        snaptrade_connection_id=acc_row.get("brokerage_authorization_id"),
        preferred_tenant_id=acc_row.get("tenant_id"),
    )

    # AUTHORITATIVE disabled-connection gate — run FIRST, every sync.
    # A disabled SnapTrade connection keeps serving the LAST-CACHED
    # everything: not just positions/balances but also the historical
    # activities/orders inside the lookback window. So row counts can NEVER
    # distinguish "live" from "serving stale cache" (real case June 2026:
    # user_id=9 frozen on a June 12 balance while re-returning 45 cached
    # transactions every sync — the same physical accounts under other
    # logins advanced to June 18). The only reliable signal is the brokerage
    # authorization's own ``disabled`` flag. Checking it up front (one cheap
    # metadata read — NOT the billed refresh endpoint) also skips the wasted
    # fetch/normalize/push of stale rows. We deliberately do NOT infer this
    # from the orders-endpoint 402/403 (broker-specific; see
    # broker-sync-safety SKILL.md first-Fidelity misclassification).
    if _brokerage_authorization_disabled(client, snap, acc_row, user_id=user_id) is True:
        raise _SnapTradeAuthError(
            _DISABLED_FLAG_ENDPOINT,
            RuntimeError(
                "SnapTrade reports this brokerage authorization is disabled; "
                "it is serving stale cached holdings until the user reconnects."
            ),
        )

    end_date = date.today()
    start_date = end_date - timedelta(days=int(lookback_days))

    # Intraday poll skips the T+1 activities feed (never carries today's fill)
    # and leans on the real-time recent_orders read instead. See docstring.
    if skip_activities:
        activities = []
    else:
        activities = _fetch_activities(client, snap_user_id, snap_secret, snaptrade_account_id, start_date, end_date)
    orders = _fetch_sync_orders(client, snap_user_id, snap_secret, snaptrade_account_id)
    # Full UTC fill clocks, one row per executed leg. trade_history still
    # stores the calendar date. Intraday and nightly both reach this line
    # (defer_push returns later). A failure here does not fail the sync.
    _record_synced_order_executions(
        orders,
        account_name=account_name,
        user_id=user_id,
        tenant_id=tenant_id,
    )
    positions = _fetch_positions(client, snap_user_id, snap_secret, snaptrade_account_id)
    option_holdings = _fetch_option_holdings(client, snap_user_id, snap_secret, snaptrade_account_id)
    option_holdings_available = option_holdings is not None
    # Bonds and other non-equity instruments. Best-effort: a 403 or an
    # SDK without this method must not fail the sync or mark the
    # connection broken. Classic positions stay the auth signal.
    all_positions = _fetch_all_positions(client, snap_user_id, snap_secret, snaptrade_account_id)
    all_positions_available = all_positions is not None
    # A failed supplemental read is unknown, not an empty book. Preserve
    # the last option rows and every row stamped as positions/all-origin.
    # An authoritative empty list does not. Provenance matters because an
    # all-only future option still normalizes to security_type=Option.
    from app.upload import PRESERVE_SUPPLEMENTAL_SECURITY_TYPES
    preserve_current_security_types = tuple(
        security_type
        for available, security_type in (
            (option_holdings_available, "Option"),
            (all_positions_available, PRESERVE_SUPPLEMENTAL_SECURITY_TYPES),
        )
        if not available
    )
    balances = _fetch_balances(client, snap_user_id, snap_secret, snaptrade_account_id)
    account_summary = _fetch_account_summary(client, snap_user_id, snap_secret, snaptrade_account_id)
    summary_institution_account_id = (
        str(account_summary.get("institution_account_id") or "").strip()
        if isinstance(account_summary, dict)
        else ""
    )
    if (
        summary_institution_account_id
        and summary_institution_account_id
        != (acc_row.get("institution_account_id") or "").strip()
    ):
        record_snaptrade_account_identity(
            user_id,
            snaptrade_account_id,
            tenant_id=tenant_id,
            institution_account_id=summary_institution_account_id,
        )

    # An old ``last_successful_sync`` used to raise the same auth error as
    # a disabled grant and set ``connection_broken_at``. That flagged live
    # logins (a holdings cache can lag without the authorization being
    # disabled). The disabled flag and the CONNECTION_BROKEN webhook are
    # the only signals that mark a connection broken. A stale timestamp is
    # logged and the sync continues. Threshold <= 0 skips the log.
    # None-is-safe: a missing timestamp never logs. Runs only AFTER the
    # disabled gate (which raises first when disabled is True).
    holdings_unavailable = _holdings_unavailable(account_summary)
    if SNAPTRADE_HOLDINGS_STALE_AFTER_DAYS > 0 and holdings_unavailable:
        # Vanguard employer plans (and any account SnapTrade marks
        # holdings_unavailable) ship an old last_successful_sync because the
        # brokerage cannot be read — not because the login is dead. Do not
        # take the reconnect path. Activities, orders, and the account total
        # are still usable; empty positions are expected.
        app.logger.info(
            "SnapTrade holdings unavailable for account=%s (snaptrade_id=%s); "
            "not treating an old last_successful_sync as a broken connection",
            account_name, snaptrade_account_id,
        )
    elif SNAPTRADE_HOLDINGS_STALE_AFTER_DAYS > 0:
        raw_stale_days = _holdings_stale_days(account_summary, today=end_date)
        stale_days = _holdings_stall_days(
            account_summary,
            connected_on=acc_row.get("created_at"),
            today=end_date,
        )
        if raw_stale_days is not None and stale_days is None:
            # The timestamp predates THIS connection. SnapTrade is reporting
            # a historical cache date, not a stall of the grant we just
            # opened. Flagging it sends the user to reconnect a login that
            # is not dead (Vanguard, Oct 2026: four new accounts, banner
            # "stale for 1 day" the evening after connect).
            app.logger.info(
                "SnapTrade holdings last_successful_sync predates connection "
                "for account=%s (snaptrade_id=%s, %s days on the timestamp); "
                "not marking the login broken",
                account_name, snaptrade_account_id, raw_stale_days,
            )
        elif stale_days is not None and stale_days >= SNAPTRADE_HOLDINGS_STALE_AFTER_DAYS:
            # An old holdings timestamp is not a disabled grant. Logging it
            # is enough. Raising _SnapTradeAuthError here set
            # connection_broken_at and showed a reconnect prompt for a
            # login SnapTrade had not actually disabled.
            app.logger.warning(
                "SnapTrade holdings last_successful_sync is %s days old for "
                "account=%s (snaptrade_id=%s, threshold %s); not marking "
                "the login broken",
                stale_days, account_name, snaptrade_account_id,
                SNAPTRADE_HOLDINGS_STALE_AFTER_DAYS,
            )

    # SnapTrade has TWO sources for trade history:
    # - ``activities``: authoritative; includes dividends/fees/splits
    #   in addition to fills. Lags hours-to-days behind the broker.
    # - ``recent_orders``: real-time-ish; only carries equity/option
    #   fills, no dividends or fees. Fresh within seconds of execution.
    # Read both and merge. The cross-source dedup in
    # ``app.upload._dedup_history_rows`` collapses overlapping rows by
    # (Date, Action, Symbol, Quantity, Price, Amount) and keeps the
    # richer-description row (activities wins on tie-break). See
    # https://docs.snaptrade.com/demo/get-transactions for the lag
    # acknowledgment. Real bug repro: 2026-05-14 NVDA trade visible in
    # orders 2 min after execution but absent from activities for hours.
    # Holdings SnapTrade already counts inside cash: the cash_equivalent
    # flag, plus an unflagged money-market fund when the reported account
    # total matches without that fund. Share buys of those symbols are
    # not equity lots. Dividends and interest stay.
    # Cash-equivalent detection stays on the classic list. positions/all
    # only appends identifiers the classic feed did not already return,
    # so a money-market decision for an existing equity does not move.
    classic_held = list(positions or []) + list(option_holdings or [])
    held_for_cash = merge_holdings_with_all_positions(classic_held, all_positions)
    inside_cash = symbols_already_in_cash(
        classic_held, balances=balances, account_summary=account_summary,
    )
    activities_df = activities_to_history_df(
        activities, account_name=account_name, user_id=user_id,
        tenant_id=tenant_id,
        cash_equivalent_symbols=inside_cash,
    )
    orders_df = orders_to_history_df(
        orders, account_name=account_name, user_id=user_id,
        tenant_id=tenant_id,
        fee_rates=recent_option_fee_rates(activities_df),
        cash_equivalent_symbols=inside_cash,
    )
    import pandas as pd
    # Concat only the non-empty frames — pandas deprecates concatenating
    # empty/all-NA frames in a future version, and during the lag window
    # one or both of these will routinely be empty.
    non_empty = [df for df in (activities_df, orders_df) if not df.empty]
    if not non_empty:
        history_df = activities_df  # canonical empty frame with columns
    elif len(non_empty) == 1:
        history_df = non_empty[0]
    else:
        history_df = pd.concat(non_empty, ignore_index=True)

    # Surface the lag situation in the log so admin debugging is easy.
    # Helpful taxonomy:
    #   - activities=0, orders=0, positions>0  → SnapTrade hasn't
    #     ingested anything yet for this account. New connection.
    #   - activities=0, orders>N, positions>0  → Orders endpoint is
    #     carrying the truth; activities is still indexing. We've now
    #     captured the trades via orders source so user sees them.
    #   - activities>0, orders>N (overlap)     → Both flowed; dedup
    #     should collapse identical fills. Report the de-duped count
    #     downstream so the user-facing summary is honest.
    if not activities and not orders and positions:
        app.logger.warning(
            "SnapTrade sync: 0 activities AND 0 orders but %d positions "
            "for account=%s (snaptrade_id=%s). SnapTrade hasn't ingested "
            "trade history yet — sync again in 30-60 min.",
            len(positions), account_name, snaptrade_account_id,
        )
    elif not activities and orders:
        app.logger.info(
            "SnapTrade sync: activities=0 but orders=%d for account=%s "
            "(snaptrade_id=%s, lookback=%d days). Using orders endpoint "
            "as fresh-trade fallback — activities will catch up later.",
            len(orders), account_name, snaptrade_account_id, int(lookback_days),
        )
    # Equity/ETF positions + open option holdings share one normalizer
    # (positions_to_current_df classifies each row via _is_option). Option
    # holdings come from a SEPARATE SnapTrade endpoint — see
    # _fetch_option_holdings — so an open option leg lands in the snapshot
    # instead of only the trade-history feed. positions/all rows whose
    # identifier is new are on this same list; a repeated ticker is not.
    current_df = positions_to_current_df(
        held_for_cash,
        account_name=account_name, user_id=user_id,
        tenant_id=tenant_id,
        already_in_cash=inside_cash,
    )
    # `holdings_unavailable` means SnapTrade could not read this brokerage's
    # holdings; an empty response is not an authoritative zero-position
    # snapshot. Current-position seed merges replace the tenant wholesale, so
    # writing that empty frame would erase the last known holdings. Activities
    # and account balances remain usable, but preserve current positions until
    # a later sync returns an available holdings feed.
    current_snapshot_df = None if holdings_unavailable else current_df
    balances_df = balances_to_balance_df(
        account_summary=account_summary,
        balances=balances,
        positions=positions,
        account_name=account_name,
        user_id=user_id,
        tenant_id=tenant_id,
        already_in_cash=inside_cash,
    )

    skip_history = history_df is None or history_df.empty

    # History-only push: only new trade fills go to trade_history; the
    # positions/balances snapshots are NOT rewritten. skip_activities (intraday
    # poll) always implies this; the weekend auto-sync sets history_only
    # directly while still reading activities for Friday's T+1 fills.
    push_history_only = bool(history_only or skip_activities)

    # Deferred-push mode (nightly batch cron): hand the normalized frames back
    # to the caller instead of committing, so many accounts collapse into ONE
    # push. Everything above (fetch, staleness backstop, normalize) already ran.
    if defer_push:
        # INTRADAY POLL is TRADE-DETECTION ONLY. It pushes just new trade
        # fills (trade_history) and NEVER the positions/balances snapshots,
        # because those snapshots drift on EVERY read (intraday broker marks +
        # balances move constantly). Pushing them on a ~15-min cadence would
        # rewrite current_positions.csv / account_balances.csv every run → a
        # full dbt build every 15 minutes even when nothing traded. Snapshot
        # freshness is owned by the webhook syncs + the 23:00 backstop; daily
        # valuation of held positions is owned by the evening price refresh
        # (prices_refresh.yml). So a poll with no new fills is a true no-op
        # (empty history → skip_history → nothing appended → no commit/build).
        return {
            "deferred": True,
            "account_name": account_name,
            "tenant_id": tenant_id,
            "history_df": None if skip_history else history_df,
            "current_df": None if push_history_only else current_snapshot_df,
            "balances_df": None if push_history_only else balances_df,
            # Supplemental holdings failures are unknown, not an empty book.
            # Preserve the last option/all-origin rows while classic holdings
            # refresh.
            "preserve_current_security_types": preserve_current_security_types,
            "push_history_only": push_history_only,
            "skip_history": skip_history,
            "history_rows": 0 if skip_history else len(history_df),
            "current_rows": len(current_df),
            "lookback_days": int(lookback_days),
            "github_pushed": False,
            "github_error": None,
            "github_head_sha": None,
            "github_seed_push_skipped": False,
            "github_skip_reason": None,
            "github_no_changes": False,
            "transactions_initial_sync_completed":
                _transactions_initial_sync_completed(account_summary),
            "holdings_last_successful_sync": _holdings_last_successful_sync_dt(account_summary),
            "snapshot_generation": snapshot_generation,
        }

    github_pushed = False
    github_error = None
    github_head_sha = None
    github_skip_reason = None
    github_no_changes = False
    snapshot_superseded = False

    from app.upload import _upload_github_config_ok, merge_and_push_seeds

    ok_cfg, cfg_err = _upload_github_config_ok()
    if not ok_cfg:
        github_skip_reason = cfg_err or "GitHub seed push not configured."
        app.logger.warning(
            "SnapTrade sync: skipping GitHub push for user_id=%s account=%s — %s",
            user_id, account_name, github_skip_reason,
        )
    elif push_history_only and skip_history:
        # History-only push (weekend auto-sync / intraday) with NO new fills:
        # nothing to push. Skip the merge entirely so drifting snapshot marks
        # can't trigger a full dbt build for zero trade activity.
        github_skip_reason = "history_only_no_new_trades"
        app.logger.info(
            "SnapTrade sync (history-only, no new trades): no push for "
            "user_id=%s account=%s", user_id, account_name,
        )
    else:
        uname = "user"
        u = User.get_by_id(user_id)
        if u:
            uname = u.username
        if push_history_only:
            # Only new trade fills are pushed; snapshots left untouched.
            commit_msg = (
                f"SnapTrade sync ({uname}): {len(history_df)} tx "
                f"(orders only) ({account_name})"
            )
        elif skip_history:
            commit_msg = (
                f"SnapTrade sync ({uname}): positions only "
                f"({len(current_df)} lines) ({account_name})"
            )
        else:
            commit_msg = (
                f"SnapTrade sync ({uname}): {len(history_df)} tx, "
                f"{len(current_df)} open lines ({account_name})"
            )
        ok, err, _hr, _cr, github_head_sha, github_no_changes = merge_and_push_seeds(
            account_name,
            history_df,
            None if push_history_only else current_snapshot_df,
            commit_message=commit_msg,
            user_id=user_id,
            tenant_id=tenant_id,
            skip_history=skip_history,
            balances_df=None if push_history_only else balances_df,
            preserve_current_security_types=preserve_current_security_types,
            snapshot_account_id=snaptrade_account_id,
            snapshot_generation=snapshot_generation,
        )
        # "Pushed" means a commit (and therefore a dbt build) actually
        # happened. A no-op merge (identical seed) reports ok=True but pushes
        # nothing — callers must NOT send the user to a processing page for a
        # build that will never run.
        github_pushed = ok and not github_no_changes
        github_error = err if not ok else None
        if github_no_changes:
            github_skip_reason = "no_changes"
        if snapshot_generation is not None:
            # A newer fetch can start while this call waits for or completes
            # the short seed write. Conservatively withhold first-sync/trial
            # durability credit when this generation no longer owns the
            # snapshot slot; that newer fetch will receive the credit if it
            # commits.
            snapshot_superseded = not snaptrade_snapshot_generation_is_current(
                user_id, snaptrade_account_id, snapshot_generation,
            )

    return {
        "history_rows": 0 if skip_history else len(history_df),
        "current_rows": len(current_df),
        "lookback_days": int(lookback_days),
        "github_pushed": github_pushed,
        "github_error": github_error,
        "github_head_sha": github_head_sha,
        "github_seed_push_skipped": not ok_cfg,
        "github_skip_reason": github_skip_reason,
        "github_no_changes": bool(github_no_changes),
        "snapshot_superseded": snapshot_superseded,
        "transactions_initial_sync_completed":
            _transactions_initial_sync_completed(account_summary),
        # Honest "broker data as of" — SnapTrade's OWN holdings sync timestamp
        # (NOT when our cron read the cache). We already fetched account_summary
        # for the staleness backstop above; surface it here so the caller can
        # persist it for the freshness badge.
        "holdings_last_successful_sync": _holdings_last_successful_sync_dt(account_summary),
    }


def _fetch_activities(client, snap_user_id, snap_secret, account_id, start_date, end_date):
    """Pull SnapTrade activities for one account, paginating through
    SnapTrade's default 1000-row page size. Defensive on response
    shape (list vs paginated-object-with-data)."""
    activities = []
    offset = 0
    page_size = 1000
    while True:
        try:
            resp = client.account_information.get_account_activities(
                user_id=snap_user_id,
                user_secret=snap_secret,
                account_id=account_id,
                start_date=start_date.isoformat(),
                end_date=end_date.isoformat(),
                offset=offset,
                limit=page_size,
            )
        except Exception as exc:
            _raise_snaptrade_step(
                "activities", "get_account_activities", account_id, exc,
            )
        page = _coerce_paginated_data(resp)
        if not page:
            break
        activities.extend(page)
        if len(page) < page_size:
            break
        offset += len(page)
        # Safety bound — SnapTrade's hard cap is unstated, but if a
        # broker ever returns a runaway feed, refuse to keep paging.
        if offset > 100_000:
            break
    return activities


def _coerce_paginated_data(resp):
    """SnapTrade activities use ``PaginatedUniversalActivity`` which
    wraps the page array under ``data`` inside the response body. Some
    SDK versions surface a top-level list. Handle both shapes."""
    body = _unwrap_body(resp)
    # paginated dict shape: { "data": [...], "pagination": {...} }
    if isinstance(body, dict) and isinstance(body.get("data"), list):
        items = body["data"]
    elif isinstance(body, list):
        items = body
    elif hasattr(body, "data") and isinstance(getattr(body, "data"), list):
        items = body.data
    else:
        items = []
    out = []
    for item in items:
        if isinstance(item, dict):
            out.append(item)
        elif hasattr(item, "to_dict"):
            try:
                out.append(item.to_dict())
            except Exception:
                out.append({})
    return out


def _fetch_positions(client, snap_user_id, snap_secret, account_id):
    try:
        resp = client.account_information.get_user_account_positions(
            user_id=snap_user_id,
            user_secret=snap_secret,
            account_id=account_id,
        )
    except Exception as exc:
        _raise_snaptrade_step(
            "holdings", "get_user_account_positions", account_id, exc,
        )
    return _coerce_list(resp)


def _fetch_option_holdings(client, snap_user_id, snap_secret, account_id):
    """Pull OPEN option holdings for one account.

    SnapTrade serves equity/ETF positions and option holdings from TWO
    different endpoints: ``get_user_account_positions`` returns only
    stock/ETF/crypto, while ``options.list_option_holdings`` returns the
    open option contracts. Without this second call an open option leg
    (e.g. a long LEAP call) never lands in the current-positions snapshot
    — it shows in trade history but not as a held position. Best-effort:
    a 403 ("feature not enabled for this connection") is normal and must
    not fail the sync. Return ``None`` on a read failure and ``[]`` on an
    authoritative empty response. Tenant snapshots replace in full, so
    callers need that distinction to keep the last known open options.
    The activities feed still carries the option lifecycle.
    """
    try:
        resp = client.options.list_option_holdings(
            user_id=snap_user_id,
            user_secret=snap_secret,
            account_id=account_id,
        )
    except Exception as exc:
        # A 403 here is normal for a brokerage with no options API
        # (Fidelity, Vanguard employer plans). Returning [] would wipe
        # stored option rows. Returning None preserves them. It must not
        # raise _SnapTradeAuthError — that path sets connection_broken_at.
        _log_snaptrade_sync_error(
            "holdings", "list_option_holdings", account_id, exc,
        )
        return None
    return _coerce_list(resp)


def _fetch_all_positions(client, snap_user_id, snap_secret, account_id):
    """Pull ``GET /accounts/{id}/positions/all``.

    SnapTrade documents this as every instrument, including bonds and
    other non-equity positions that ``get_user_account_positions`` does
    not return. Best-effort on purpose: a 403, a missing SDK method, or
    a wrapped body we cannot read returns ``None``. A valid empty response
    returns ``[]``. Callers need that distinction so a transient failure
    does not delete supplemental holdings from the stored snapshot. It must
    not raise ``_SnapTradeAuthError`` — the classic positions call remains
    the auth signal. Callers dedup these rows against that classic list.
    """
    info = getattr(client, "account_information", None)
    getter = getattr(info, "get_all_account_positions", None) if info is not None else None
    if getter is None:
        return None
    try:
        resp = getter(
            user_id=snap_user_id,
            user_secret=snap_secret,
            account_id=account_id,
        )
    except Exception as exc:
        _log_snaptrade_sync_error(
            "holdings", "get_all_account_positions", account_id, exc,
        )
        return None
    return _positions_all_rows(resp)


def _positions_all_rows(resp):
    """Unwrap ``{results: [...]}`` before treating the body as a list.

    ``_coerce_list`` turns a dict into a one-element list. The positions/all
    wrapper is not a position, so a missing ``results`` array is empty
    rather than one bogus row.
    """
    body = _unwrap_body(resp)
    if isinstance(body, dict):
        results = body.get("results")
        if isinstance(results, list):
            return _coerce_list(results)
        data = body.get("data")
        if isinstance(data, list):
            return _coerce_list(data)
        return None
    if isinstance(body, list):
        return _coerce_list(body)
    return None


def _fetch_recent_orders(
    client, snap_user_id, snap_secret, account_id,
    only_executed=None, *, raise_on_error=False,
):
    """Pull SnapTrade's ``recent_orders`` endpoint for one account.

    This is the real-time-ish trade source we use to backfill the
    activities-feed lag (see ``orders_to_history_df`` and
    ``_run_sync`` for the larger flow). Response shape (verified
    against snaptrade-python-sdk 11.0.193 + Alpaca Paper):
    ``{"orders": [...]}`` where each order has ``status``, ``action``,
    ``universal_symbol``, ``filled_quantity``, ``execution_price``,
    ``time_executed``.

    The endpoint is the last 24 hours and defaults to executed orders.
    The sync path leaves ``only_executed`` unset so that default stays.
    Practice passes ``False`` so an open order is visible.
    """
    kwargs = {
        "user_id": snap_user_id,
        "user_secret": snap_secret,
        "account_id": account_id,
    }
    if only_executed is not None:
        kwargs["only_executed"] = only_executed
    try:
        resp = client.account_information.get_user_account_recent_orders(**kwargs)
    except Exception as exc:
        # Orders endpoint is the real-time fallback for the activities
        # feed (see broker-sync-safety SKILL.md, 2026-05-14 PM entry).
        # By the time we reach this helper, ``_fetch_activities`` has
        # ALREADY been called once and either succeeded (proving the
        # broker auth is intact) or raised _SnapTradeAuthError itself
        # (in which case _run_sync never gets here). So a 4xx from
        # ``get_user_account_recent_orders`` alone is endpoint-specific
        # — not a revoked grant. Don't escalate it.
        #
        # Real-world cause (2026-05-15, Fidelity first-sync via SnapTrade):
        # SnapTrade returned a bare ``(403)`` on this endpoint for a
        # brand-new Fidelity connection that had just successfully
        # answered activities/positions/balances. Likely Fidelity
        # doesn't expose the order-stream API for this account class,
        # or has no recent orders to surface. Either way, the
        # ``_looks_like_auth_error`` substring heuristic
        # over-classified the bare 403 and marked the row
        # connection_broken, locking the user out of their fresh
        # connection. Log loudly and continue — the canonical
        # activities path is the auth signal that matters.
        _log_snaptrade_sync_error(
            "orders", "get_user_account_recent_orders", account_id, exc,
        )
        if raise_on_error:
            raise
        return []
    return _order_rows(resp)


def _fetch_account_orders(client, snap_user_id, snap_secret, account_id, state="all", days=30):
    """Orders outside the 24-hour recent window.

    ``state=all`` is open, executed, cancelled, and rejected. ``days``
    is capped at SnapTrade's 90-day maximum. A failure is empty so a
    missing orders feed cannot blank the recent list.
    """
    try:
        span = int(days)
    except (TypeError, ValueError):
        span = 30
    span = min(90, max(1, span))
    try:
        resp = client.account_information.get_user_account_orders(
            user_id=snap_user_id,
            user_secret=snap_secret,
            account_id=account_id,
            state=state,
            days=span,
        )
    except Exception as exc:
        _log_snaptrade_sync_error(
            "orders", "get_user_account_orders", account_id, exc,
        )
        return []
    return _order_rows(resp)


def _order_rows(resp):
    """Normalize a recent-orders or account-orders payload to dict rows."""
    body = _unwrap_body(resp)
    if isinstance(body, dict):
        items = body.get("orders")
        if items is None and isinstance(body.get("data"), list):
            items = body["data"]
        if items is None:
            items = []
    elif isinstance(body, list):
        items = body
    else:
        items = []
    out = []
    for item in items:
        if isinstance(item, dict):
            out.append(item)
        elif hasattr(item, "to_dict"):
            try:
                out.append(item.to_dict())
            except Exception:
                continue
    return out


def _record_synced_order_executions(orders, *, account_name, user_id, tenant_id):
    """Write execution timestamps. Never raises into the seed sync."""
    try:
        from app.order_executions import record_order_executions_safe
        record_order_executions_safe(
            orders,
            account_name=account_name,
            user_id=user_id,
            tenant_id=tenant_id,
        )
    except Exception as exc:
        app.logger.error(
            "order_executions: recorder failed (%s); sync continues",
            type(exc).__name__,
        )


def _fetch_sync_orders(client, snap_user_id, snap_secret, account_id):
    """Same-day fills from recent orders and the account orders endpoint.

    ``recent_orders`` is the last 24 hours and, on Schwab, has come back
    empty for option fills that the account orders endpoint already has.
    ``state=executed`` and ``days=1`` is that endpoint's real-time window.
    Recent rows win when both list the same brokerage order id. A failure
    on either call is logged and skipped so one orders 403 cannot fail
    the sync (activities remain the authoritative history).
    """
    recent = _fetch_recent_orders(
        client, snap_user_id, snap_secret, account_id,
    )
    executed = _fetch_account_orders(
        client, snap_user_id, snap_secret, account_id,
        state="executed", days=1,
    )
    if not recent and executed:
        app.logger.info(
            "SnapTrade sync: recent_orders empty; account orders "
            "state=executed days=1 returned %d for account=%s",
            len(executed), account_id,
        )
    return _merge_order_rows(recent, executed)


def _merge_order_rows(primary, secondary):
    """``primary`` wins when both lists share a brokerage order id."""
    seen = set()
    out = []
    for item in list(primary or []) + list(secondary or []):
        if not isinstance(item, dict):
            continue
        oid = str(item.get("brokerage_order_id") or "")
        if oid:
            if oid in seen:
                continue
            seen.add(oid)
        out.append(item)
    return out


def _fetch_balances(client, snap_user_id, snap_secret, account_id):
    try:
        resp = client.account_information.get_user_account_balance(
            user_id=snap_user_id,
            user_secret=snap_secret,
            account_id=account_id,
        )
    except Exception as exc:
        _raise_snaptrade_step(
            "accounts", "get_user_account_balance", account_id, exc,
        )
    return _coerce_list(resp)


def _fetch_account_summary(client, snap_user_id, snap_secret, account_id):
    try:
        resp = client.account_information.get_user_account_details(
            user_id=snap_user_id,
            user_secret=snap_secret,
            account_id=account_id,
        )
    except Exception as exc:
        _raise_snaptrade_step(
            "accounts", "get_user_account_details", account_id, exc,
        )
    data = _unwrap_body(resp)
    if isinstance(data, dict):
        return data
    if hasattr(data, "to_dict"):
        try:
            return data.to_dict()
        except Exception:
            return {}
    return {}


def _coerce_list(resp):
    """Normalize SnapTrade SDK responses into a plain list of dicts.

    The Python SDK returns model instances for older versions and plain
    lists for newer ones. This helper hides that drift from callers.
    """
    data = _unwrap_body(resp)
    if isinstance(data, list):
        out = []
        for item in data:
            if isinstance(item, dict):
                out.append(item)
            elif hasattr(item, "to_dict"):
                try:
                    out.append(item.to_dict())
                except Exception:
                    out.append({})
        return out
    if isinstance(data, dict):
        return [data]
    return []


def _looks_like_auth_error(exc) -> bool:
    """Heuristic: does this exception look like SnapTrade saying the
    broker connection has been revoked / requires reconnection?

    SnapTrade returns 401 / 403 with messages like "Authorization
    disabled" or "Authorization expired" when the user has revoked
    access at the broker. We don't want to import the SDK exception
    classes here (lazy import keeps the dependency optional), so we
    pattern-match the string."""
    msg = str(exc)
    if "401" in msg or "403" in msg:
        return True
    needles = ("authorization disabled", "authorization expired", "auth revoked", "reconnect required")
    low = msg.lower()
    return any(n in low for n in needles)


# ---------------------------------------------------------------------------
# Banner: rows that need reconnection (parallel to Schwab banner)
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# Proactive connection-health alert ("expires in X days" / "X days stale")
# ---------------------------------------------------------------------------

# How many days before a heuristic-known token lifetime to start warning.
SNAPTRADE_CONNECTION_WARN_WINDOW_DAYS = 7

# Per-broker connection token lifetimes (calendar days from link/reconnect),
# for the FORWARD "expires in X days" countdown. SnapTrade exposes NO uniform
# expiry field on the brokerage authorization (only created/updated/disabled
# dates — verified against snaptrade_client 11.x), and ``meta`` is broker-
# specific + deprecated, so a true countdown is only honest for brokers whose
# re-auth cadence we have OPERATOR-VERIFIED. This map is intentionally empty
# by default: every connection falls back to the staleness path below until a
# real lifetime is filled in here. DO NOT guess — a wrong number ships a
# "expires in 3 days!" alarm that never comes true and burns user trust.
SNAPTRADE_BROKER_CONNECTION_LIFETIME_DAYS: dict[str, int] = {}

# How many days SnapTrade can go WITHOUT a successful holdings refresh from the
# broker before we treat the connection as stalled — even though SnapTrade
# still returns HTTP 200 from its last-cached snapshot and reports the
# authorization ``disabled=False``. This is the BACKSTOP for the
# "enabled-but-not-syncing" failure mode the ``disabled`` flag misses (real
# case June 2026: user_id=9 Schwab holdings frozen on a June-12 cache for 7
# days; every sync 200-OK; balances + every position price byte-identical
# across syncs; no reconnect banner because the authorization was never marked
# disabled). The authoritative freshness signal is SnapTrade's per-account
# ``sync_status.holdings.last_successful_sync`` from the ``/accounts/{id}``
# payload we already fetch as ``account_summary``.
#
# Conservative default (4 days) tolerates a long weekend plus a market holiday
# of SnapTrade-side refresh skew without false-flagging a healthy connection.
# Env-overridable for ops tuning; set <= 0 to disable the backstop entirely.
SNAPTRADE_HOLDINGS_STALE_AFTER_DAYS = int(
    os.environ.get("SNAPTRADE_HOLDINGS_STALE_AFTER_DAYS", "4") or "4"
)


def _as_date(value):
    """Coerce a date/datetime (or None) to a ``date``; None on failure.

    Order matters: ``datetime`` is a subclass of ``date``, so the datetime
    branch must come first or a timestamp would slip through unconverted and
    break date arithmetic against a plain ``date``.
    """
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if hasattr(value, "date"):
        try:
            return value.date()
        except Exception:
            return None
    return None


def _as_et_date(value):
    """Calendar date in America/New_York for a freshness stamp.

    Naive datetimes are treated as UTC (SnapTrade ISO after tz-strip;
    ``post_close_broker_tenant_ids`` uses the same convention). A UTC
    Monday 21:00 ET stamp stored as Tuesday 01:00Z must not publish as
    Tuesday on the strip.
    """
    from zoneinfo import ZoneInfo

    if value is None:
        return None
    if isinstance(value, datetime):
        stamp = value if value.tzinfo is not None else value.replace(
            tzinfo=ZoneInfo("UTC"))
        return stamp.astimezone(ZoneInfo("America/New_York")).date()
    return _as_date(value)


def _et_today():
    from zoneinfo import ZoneInfo
    return datetime.now(ZoneInfo("America/New_York")).date()


def _parse_iso_datetime(value):
    """Parse a SnapTrade ISO-8601 timestamp (possibly ``Z``-suffixed) into a
    naive ``datetime``; ``None`` on failure. Tolerates already-parsed
    ``datetime``/``date`` values and a bare ``YYYY-MM-DD`` prefix."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=None) if value.tzinfo is not None else value
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day)
    s = str(value).strip()
    if not s:
        return None
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        try:
            return datetime.strptime(s[:10], "%Y-%m-%d")
        except ValueError:
            return None
    return dt.replace(tzinfo=None) if dt.tzinfo is not None else dt


def _transactions_initial_sync_completed(account_summary) -> bool:
    """Whether SnapTrade has finished the account's historical import.

    ``sync_status.transactions.initial_sync_completed`` is the authoritative
    signal documented by SnapTrade for this purpose. Missing or malformed
    status is deliberately false: keeping the full-history lookback is cheaper
    than permanently truncating a newly connected account's archive.
    """
    if not isinstance(account_summary, dict):
        return False
    sync_status = account_summary.get("sync_status")
    if not isinstance(sync_status, dict):
        return False
    transactions = sync_status.get("transactions")
    if not isinstance(transactions, dict):
        return False
    value = transactions.get("initial_sync_completed")
    if isinstance(value, bool):
        return value
    return str(value or "").strip().lower() == "true"


def _holdings_last_successful_sync_dt(account_summary):
    """Extract SnapTrade's ``sync_status.holdings.last_successful_sync`` from
    the ``/accounts/{id}`` payload as a full naive ``datetime``; ``None`` if
    absent or unparseable.

    This is the authoritative "when did SnapTrade last pull fresh holdings
    from the broker" timestamp. A value many days old means the connection has
    stalled even when the brokerage authorization is not ``disabled`` — the
    failure mode the disabled flag alone misses. We persist this (see
    ``record_snaptrade_holdings_sync``) to publish an honest "broker data as
    of" badge, and reduce it to a ``date`` for the staleness backstop.
    """
    if not isinstance(account_summary, dict):
        return None
    sync_status = account_summary.get("sync_status")
    if not isinstance(sync_status, dict):
        return None
    holdings = sync_status.get("holdings")
    if not isinstance(holdings, dict):
        return None
    return _parse_iso_datetime(holdings.get("last_successful_sync"))


def _holdings_last_successful_sync(account_summary):
    """Same authoritative freshness signal as
    ``_holdings_last_successful_sync_dt`` reduced to a ``date`` (the grain the
    staleness backstop compares against); ``None`` if absent/unparseable."""
    dt = _holdings_last_successful_sync_dt(account_summary)
    return dt.date() if dt is not None else None


def _holdings_unavailable(account_summary) -> bool:
    """True when the brokerage cannot supply holdings for this account.

    SnapTrade sets ``sync_status.holdings.holdings_unavailable`` for accounts
    whose broker system cannot be read. Their docs name Vanguard
    employer-sponsored retirement plans. The same object often carries a
    years-old ``last_successful_sync`` (the published example is 2024-06-28).
    That timestamp means holdings cannot be refreshed, not that a live
    connection is serving a stalled cache. Flagging it ``connection_broken``
    on the first sync sends the user to reconnect a connection that is not
    broken.
    """
    if not isinstance(account_summary, dict):
        return False
    sync_status = account_summary.get("sync_status")
    if not isinstance(sync_status, dict):
        return False
    holdings = sync_status.get("holdings")
    if not isinstance(holdings, dict):
        return False
    value = holdings.get("holdings_unavailable")
    if isinstance(value, bool):
        return value
    return str(value or "").strip().lower() == "true"


def _holdings_stall_days(account_summary, *, connected_on=None, today=None):
    """Days since holdings refreshed, or None when that must not flag the login.

    ``None`` covers the same cases as ``_holdings_stale_days`` plus a
    ``last_successful_sync`` that falls before ``connected_on``. A date from
    before this SnapTrade grant is historical cache, not evidence the grant
    stalled. A one-day Vanguard lag on a connection that already exists does
    not reach the threshold either — that comparison stays in the caller.
    """
    days = _holdings_stale_days(account_summary, today=today)
    if days is None:
        return None
    last = _holdings_last_successful_sync(account_summary)
    connected = _as_date(connected_on)
    if last is not None and connected is not None and last < connected:
        return None
    return days


def _holdings_cache_false_reconnect(acc_row, *, today=None) -> bool:
    """True when ``connection_broken_at`` was our holdings-timestamp backstop
    on a grant that cannot yet be a stalled cache.

    The banner's "stale for N days" is calendar days since we set
    ``connection_broken_at``, not SnapTrade's holdings age. A new Vanguard
    connection flagged on the first sync (old ``last_successful_sync``, or
    one that predates ``created_at``) matches this. A later sync that no
    longer raises clears the flag; until that sync, the banner must not
    tell the user the login was revoked.

    A missing ``created_at`` does not match — the real Schwab stall (a
    timestamp that stopped advancing during a long-lived connection) keeps
    the reconnect banner.
    """
    if not isinstance(acc_row, dict):
        return False
    err = str(acc_row.get("last_sync_error") or "")
    if "last_successful_sync[stale]" not in err:
        return False
    today = today or date.today()
    created = _as_date(acc_row.get("created_at"))
    if created is None:
        return False
    if (today - created).days < SNAPTRADE_HOLDINGS_STALE_AFTER_DAYS:
        return True
    last = _as_date(acc_row.get("holdings_last_successful_sync"))
    return last is not None and last < created


@app.template_filter("holdings_cache_false_reconnect")
def _holdings_cache_false_reconnect_filter(acc_row):
    """Template twin of ``_holdings_cache_false_reconnect``. Never raises."""
    try:
        return _holdings_cache_false_reconnect(acc_row or {})
    except Exception:
        return False


def _holdings_stale_days(account_summary, *, today=None):
    """Days since SnapTrade last refreshed holdings from the broker.

    Returns ``None`` when the freshness signal is unavailable, in the future,
    or when ``holdings_unavailable`` is set — ``None`` means "change nothing",
    so a missing/odd timestamp never false-flags a healthy connection (mirrors
    the ``disabled`` helper's None-is-safe philosophy). An unavailable holdings
    feed is not a stalled cache; see ``_holdings_unavailable``.
    """
    if _holdings_unavailable(account_summary):
        return None
    last = _holdings_last_successful_sync(account_summary)
    if last is None:
        return None
    today = today or date.today()
    days = (today - last).days
    return days if days >= 0 else None


def _connection_attention(acc_row, *, today=None):
    """Classify ONE SnapTrade account row's connection health for the
    proactive alert + reminder email.

    Returns ``None`` when the connection is healthy, otherwise a dict:

      ``kind``            — "stale" (already stopped syncing) or
                            "expiring" (heuristic countdown, not yet broken).
      ``stale_days``      — days since ``connection_broken_at`` ("stale"), else None.
      ``expires_in_days`` — days until the heuristic lifetime expiry
                            ("expiring", may be 0/negative if overdue), else None.
      plus the label fields the banner/email need (``snaptrade_account_id``,
      ``account_name``, ``display_nickname``, ``broker_slug``).

    Precedence: a BROKEN connection ("stale") always wins over a heuristic
    countdown — there's no point counting down to an expiry that already
    happened.
    """
    today = today or date.today()
    broker_slug = (acc_row.get("broker_slug") or "").strip()
    base = {
        "snaptrade_account_id": acc_row.get("snaptrade_account_id"),
        "account_name": acc_row.get("account_name"),
        "display_nickname": acc_row.get("display_nickname"),
        "broker_slug": broker_slug,
    }

    broken_on = _as_date(acc_row.get("connection_broken_at"))
    if broken_on is not None:
        if _holdings_cache_false_reconnect(acc_row, today=today):
            return None
        stale_days = max(0, (today - broken_on).days)
        return {**base, "kind": "stale", "stale_days": stale_days, "expires_in_days": None}

    lifetime = SNAPTRADE_BROKER_CONNECTION_LIFETIME_DAYS.get(broker_slug)
    created_on = _as_date(acc_row.get("created_at"))
    if lifetime is not None and created_on is not None:
        expires_in_days = (created_on + timedelta(days=int(lifetime)) - today).days
        if expires_in_days <= SNAPTRADE_CONNECTION_WARN_WINDOW_DAYS:
            return {
                **base, "kind": "expiring",
                "stale_days": None, "expires_in_days": expires_in_days,
            }
    return None


def snaptrade_accounts_needing_attention(user_id, *, today=None):
    """All of ``user_id``'s SnapTrade accounts that warrant a reconnect
    alert, each enriched by :func:`_connection_attention`. Healthy
    connections are dropped. One Postgres read; safe to call per request."""
    from app.models import get_snaptrade_accounts
    out = []
    for row in get_snaptrade_accounts(user_id) or []:
        att = _connection_attention(row, today=today)
        if att is not None:
            out.append(att)
    return out


@app.context_processor
def _inject_snaptrade_reauth_needed():
    """Surface SnapTrade rows that need reconnecting — both already-stale
    (``connection_broken_at`` set) and heuristic "expiring soon" — each
    carrying a day count so the banner can say "stopped syncing X days ago"
    / "expires in X days". Templates render the same banner shape.
    """
    try:
        from flask import g as _g
        if getattr(_g, "_ht_skeleton", False):
            return {"snaptrade_reauth_needed": []}
        if not getattr(current_user, "is_authenticated", False):
            return {"snaptrade_reauth_needed": []}
        from app.request_timing import stage
        with stage("reauth"):
            rows = snaptrade_accounts_needing_attention(current_user.id)
        return {"snaptrade_reauth_needed": rows}
    except Exception:
        return {"snaptrade_reauth_needed": []}


def _snaptrade_tenant_id_for_account(acc_row):
    mapped = (acc_row.get("tenant_id") or "").strip()
    if mapped:
        return mapped
    aid = (acc_row.get("snaptrade_account_id") or "").strip()
    if not aid:
        return None
    try:
        return build_tenant_id(SNAPTRADE_BROKER_SLUG, aid)
    except ValueError:
        return None


def broker_data_freshness(user_id, *, today=None, tenant_ids=None):
    """When the numbers on the page were last pulled from the broker.

    Returns ``(as_of_date, stale_days, oldest_account)``. Dates are
    America/New_York session dates. ``(None, None, None)`` means hide
    the strip — better than a date that does not describe the accounts
    the trader is looking at. ``as_of_date`` is the newest live pull.
    ``oldest_account`` is set whenever another included stamp is older.
    ``stale_days`` is the age of that oldest stamp (or of the only
    stamp). The headline date stays the newest pull.

    Rules:
    - Broken connections are ignored (they have a reconnect banner).
    - When ``tenant_ids`` is passed, every in-scope SnapTrade tenant must
      have a holdings stamp. Local warehouse-linked Schwab with no
      ``snaptrade_accounts`` row used to let idle Robinhood say "Aug 27"
      on a page of Monday marks.
    - Do not drop a lagging account from the strip. A Thursday Robinhood
      beside a Monday Schwab keeps Monday as the headline and names
      Thursday as the oldest account, with ``stale_days`` counted from
      Thursday. Hiding that lag made a mixed book look current.
    """
    rows = [
        r for r in (get_snaptrade_accounts(user_id) or [])
        if not r.get("connection_broken_at")
    ]
    if tenant_ids is not None:
        wanted = {str(t) for t in tenant_ids if t}
        snap_wanted = {t for t in wanted if t.startswith("snaptrade:")}
        if not snap_wanted:
            return None, None, None
        by_tid = {}
        for r in rows:
            tid = _snaptrade_tenant_id_for_account(r)
            if tid:
                by_tid[tid] = r
        if any(t not in by_tid or by_tid[t].get("holdings_last_successful_sync") is None
               for t in snap_wanted):
            return None, None, None
        rows = [by_tid[t] for t in snap_wanted]

    stamps = []
    for r in rows:
        stamp = r.get("holdings_last_successful_sync")
        if stamp is None:
            continue
        d = _as_et_date(stamp)
        if d is not None:
            stamps.append(d)
    if not stamps:
        return None, None, None
    newest = max(stamps)
    oldest = min(stamps)
    oldest_account = oldest if oldest != newest else None
    today = today or _et_today()
    days = (today - oldest).days
    return newest, (days if days >= 0 else 0), oldest_account


def post_close_broker_tenant_ids(user_id, *, now=None):
    """Tenant_ids whose broker mark is a genuine POST-CLOSE mark — the scope
    for the Daily Review "After-hours movers" section.

    That section compares each holding's broker mark to today's OFFICIAL
    close to surface extended-hours drift. The comparison is only meaningful
    when the broker mark was captured AFTER the 4pm ET bell — otherwise a mark
    from earlier in the session is compared against the close and the intraday
    move is shown BACKWARDS (real case 2026-07-07: BE synced mid-session at
    ~$295, closed $269.57, and the section reported a bogus +$25.88/sh
    "after-hours" gain that was really the day's -8.6% drop inverted).

    The warehouse has no per-row capture time (``stg_current.snapshot_date``
    is just ``current_date()``), so we gate on SnapTrade's authoritative
    per-account ``holdings_last_successful_sync``. Rather than the old
    all-or-nothing weakest-link gate (one stale account — a broken connection,
    or an account that simply hasn't re-synced since the close — hid the WHOLE
    section for everyone else), we return the SET of tenant_ids that ARE
    post-close so the caller can scope the query to exactly those accounts.
    Accounts that aren't post-close are dropped from the aggregate; healthy
    post-close accounts still render. The mapped ``tenant_id`` may retain an
    earlier SnapTrade account UUID after a lifecycle reconnect, so use the
    persisted mapping rather than rebuilding it from the current transport ID.

    Returns an EMPTY set off-hours, on weekends, and on cold start / missing
    timestamps — which the caller treats as "hide the section"."""
    from zoneinfo import ZoneInfo

    et = ZoneInfo("America/New_York")
    now_et = now or datetime.now(et)
    if now_et.tzinfo is None:
        now_et = now_et.replace(tzinfo=et)
    now_et = now_et.astimezone(et)

    # U.S. regular-session close = 16:00 ET, Mon–Fri. No holiday calendar:
    # on a holiday no official close publishes, so the query is empty anyway.
    close_et = now_et.replace(hour=16, minute=0, second=0, microsecond=0)
    if now_et.weekday() >= 5 or now_et < close_et:
        return set()

    out = set()
    for r in get_snaptrade_accounts(user_id) or []:
        # Prefer SnapTrade's own broker-pull time; fall back to our
        # cache-read time (last_sync_at) for brokers/accounts that don't
        # report holdings_last_successful_sync. Under the real-time plan the
        # two are close, and both prove the mark we hold is post-close.
        stamp = r.get("holdings_last_successful_sync")
        if not isinstance(stamp, datetime):
            stamp = r.get("last_sync_at")
        if not isinstance(stamp, datetime):
            continue
        s = stamp if stamp.tzinfo is not None else stamp.replace(tzinfo=ZoneInfo("UTC"))
        if s.astimezone(et) < close_et:
            continue
        tenant_id = _snaptrade_tenant_id_for_account(r)
        if tenant_id:
            out.add(tenant_id)
    return out


_EMPTY_FRESHNESS = {
    "broker_data_as_of": None,
    "broker_data_stale_days": None,
    "broker_data_oldest": None,
}


@app.context_processor
def _inject_broker_data_freshness():
    """Global "broker data as of" strip. Hidden when we cannot date the
    accounts on the page (incomplete SnapTrade stamps, CSV-only, etc.).

    The strip is the whole book, not the URL filter. Scoping it to
    ``?tenants=`` made the same nav say Sep 20 on All and Sep 21 on
    Keeley. Best-effort; never breaks a render."""
    try:
        from flask import g as _g
        if getattr(_g, "_ht_skeleton", False):
            return dict(_EMPTY_FRESHNESS)
        if not getattr(current_user, "is_authenticated", False):
            return dict(_EMPTY_FRESHNESS)
        from app.request_timing import stage
        with stage("fresh"):
            as_of, stale_days, oldest = broker_data_freshness(current_user.id)
        return {
            "broker_data_as_of": as_of,
            "broker_data_stale_days": stale_days,
            "broker_data_oldest": oldest,
        }
    except Exception:
        return dict(_EMPTY_FRESHNESS)
