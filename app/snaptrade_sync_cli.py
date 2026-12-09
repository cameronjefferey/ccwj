"""
CLI for the SnapTrade sync BACKSTOP + INTRADAY POLL. The primary freshness
driver is the ``ACCOUNT_HOLDINGS_UPDATED`` webhook (``app/webhooks.py``); this
CLI runs on two Render crons:

  * happytrader-snaptrade-sync (23:00 UTC weekdays) — PLAIN read backstop
    (``force_refresh=False``, reads activities + orders): re-reads whatever
    SnapTrade has cached. Cheap (no billed refresh), catches missed webhooks
    off-hours and lands the authoritative T+1 ``activities`` detail overnight.

  * happytrader-snaptrade-intraday (every ~15 min during market hours,
    ``--intraday``) — REAL-TIME ORDERS poll (``skip_activities=True``). Reads
    the real-time ``recent_orders`` feed (NOT the T+1 activities feed) and
    pushes a HISTORY-ONLY seed diff: only NEW trade fills land in
    trade_history.csv — the positions/balances SNAPSHOTS are deliberately NOT
    rewritten. (Those snapshots drift on every read as intraday marks/balances
    move; pushing them on a 15-min cadence rebuilt the whole warehouse every
    run — the bug that shipped in the first cut. Snapshot freshness is owned by
    the webhook syncs + the 23:00 backstop; daily VALUATION by the evening
    prices_refresh.yml.) This exists because a broker's background holdings
    poll — and therefore its ACCOUNT_HOLDINGS_UPDATED webhook — can lag hours
    (Schwab: ~once/day evening), yet ``recent_orders`` IS real-time on read
    (proven 2026-07-10: a Schwab account with a ~19h-stale
    holdings_last_successful_sync still returned the just-closed contracts on a
    live recent_orders call). So the poll surfaces same-day trades without
    waiting on the daily Schwab webhook, and without any billed refresh. The
    merge is monotonic + cross-source-deduped so the overnight activities copy
    collapses onto the order rows. A poll with no new fills is a TRUE no-op (no
    commit → no dbt build).

PLAN NOTE (SnapTrade support, 2026-07-10): on our REAL-TIME plan, positions,
orders, and balances are already LIVE — there is nothing to force-refresh.
``refresh_brokerage_authorization`` is a CACHED-plan-only endpoint (real-time
returns 403) and even where it applies it only touches ``activities``, which are
**T+1 for EVERY brokerage** (the broker posts transactions the night after
market close). So the old market-close ``happytrader-snaptrade-refresh`` cron was
REMOVED — it could never advance same-day data. Same-day trades come from the
real-time ORDERS feed (``recent_orders`` → ``orders_to_history_df``); the settled
``activities`` detail backfills the next day.

DORMANT: the ``--force-refresh`` flag / ``_force_refresh_all`` below are kept
only in case we ever move to a cached plan. On the real-time plan every
``_force_refresh_brokerage`` call 403s (logged, non-fatal — see the auth-error
branch) and the read still runs, so passing the flag today just wastes API
calls. Do NOT wire a cron to it. When set, the flow fires a
``_force_refresh_brokerage`` per account up front, sleeps ONE settle window
(``SNAPTRADE_CRON_FORCE_REFRESH_SETTLE_SECONDS``, default 90s), then reads each
with the normal ``defer_push=True`` path and one batched push.

Each account is synced with ``defer_push=True`` (fetch + normalize, no write);
after the loop we push ONE batched seed write via ``merge_and_push_seeds_batch``
(a single atomic rewrite of the BigQuery raw seed tables + one rebuild
dispatch). This replaced the old per-account push that fanned this cron out
into ~14 GitHub commits a night → ~14 ``Update Daily Position Performance``
runs (most instantly cancelled by ``concurrency: cancel-in-progress``). One
write = one dbt build; monotonic-merge semantics are preserved because the
batch folds accounts in the same order the sequential pushes used. Manual
local invocation:
  cd /path/to/ccwj && .venv/bin/python -m app.snaptrade_sync_cli [--intraday|--force-refresh]

Requires: SNAPTRADE_CLIENT_ID, SNAPTRADE_CONSUMER_KEY in env. The
``SNAPTRADE_REDIRECT_URI`` env var is only used by the OAuth callback
flow; the cron does not need it. ``--intraday`` can also be enabled via
``SNAPTRADE_CRON_INTRADAY=1`` and ``--force-refresh`` via
``SNAPTRADE_CRON_FORCE_REFRESH=1`` for cron platforms that only set env vars.
``--intraday`` takes precedence (a plain real-time read; never force-refreshes).

Exit codes:
  0  — at least one account was published (or was already current), or
       there was nothing to sync. Nothing to sync includes an empty
       connection list, frozen trials, and unconfirmed ``disabled`` flags.
       One account whose broker read or seed write failed is logged under
       a reason category and does not fail the run when a sibling was
       published. A combined seed load that fails is retried on smaller
       subsets so the accounts that load still publish and still dispatch
       the warehouse rebuild.
  1  — nothing usable was published. Every connection that was attempted
       failed, or the shared seed store could not be read (fail closed:
       a failed read must not publish a file built as if the store were
       empty). Render flags that run red.

Failure lines go to stderr as ``snaptrade sync failure category=<bucket>``
plus a scrubbed traceback when an exception exists. They do not include
account numbers, user ids, tokens, emails, balances, or position values.
A per-account sync error used to print only the short code, and a
combined seed-load failure used to print the raw error string.
"""
import os
import sys

# Ensure we can import app when this file is launched as a script.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.sync_log import (  # noqa: E402
    log_sync_failure,
    redact_sync_log,
    safe_broker_slug,
    sync_failure_category,
)

# Minimal Flask app context for DB access
os.environ.setdefault("FLASK_APP", "app:app")


def _skipped_account_pairs(skipped):
    """``(user_id, snaptrade_account_id)`` pairs a batch merge refused.

    Entries without an account id cannot be recorded against one row, so
    they are omitted. A non-numeric user id is omitted the same way.
    """
    pairs = set()
    for item in skipped or []:
        account_id = item.get("snapshot_account_id")
        if not account_id:
            continue
        try:
            user_id = int(item.get("user_id"))
        except (TypeError, ValueError):
            continue
        pairs.add((user_id, account_id))
    return pairs


def _skipped_account_errors(skipped):
    """Map ``(user_id, account_id)`` to the merge error string."""
    errors = {}
    for item in skipped or []:
        pairs = _skipped_account_pairs([item])
        if not pairs:
            continue
        pair = next(iter(pairs))
        errors[pair] = str(item.get("error") or "seed merge skipped")
    return errors


def _is_shared_store_failure(err) -> bool:
    """True when the seed store itself could not be read.

    A failed read must fail the run. Retrying subsets would not help, and
    treating the store as empty would overwrite every other tenant.
    A load/parse failure is account-shaped: the caller retries subsets.
    """
    from app.upload import SeedFetchError

    if isinstance(err, SeedFetchError):
        return True
    text = str(err or "").lower()
    return (
        "seedfetch" in text
        or "bigquery read" in text
        or "seed rollback failed" in text
    )


def _remember_skipped(entries, err, skipped):
    """Record each entry as a seed-write miss. Ids stay off the log."""
    safe = redact_sync_log(err)[:500] or "seed write failed"
    for entry in entries or []:
        skipped.append({
            "user_id": entry.get("user_id"),
            "snapshot_account_id": entry.get("snapshot_account_id"),
            "tenant_id": entry.get("tenant_id"),
            "account_name": entry.get("account_name"),
            "error": safe,
        })


def _combine_publish(left, right):
    """Merge two subset publish results. ``ok`` is True for both."""
    _lok, _lerr, lsha, lnc, ln = left
    _rok, _rerr, rsha, rnc, rn = right
    ln = ln or 0
    rn = rn or 0
    wrote = (ln > 0 and not lnc) or (rn > 0 and not rnc)
    n = ln + rn
    if n == 0 or not wrote:
        return True, None, None, True, 0
    return True, None, rsha or lsha, False, n


def _publish_batch(entries, *, commit_message, skipped, force_refresh, intraday):
    """Write ``entries``. One bad account does not drop the others.

    Returns ``(ok, err, sha, no_changes, n_pushed)``. ``ok`` is False only
    for a shared seed-store read failure (nothing in this subset was
    published). A single account that cannot be written is appended to
    ``skipped`` and reported as an empty success so its siblings still
    publish.
    """
    from app.upload import SeedFetchError, merge_and_push_seeds_batch

    if not entries:
        return True, None, None, True, 0
    message = commit_message
    if message is None:
        message = _batch_commit_message(
            entries, force_refresh=force_refresh, intraday=intraday,
        )
    broker = None
    if len(entries) == 1:
        broker = entries[0].get("broker_slug")
    try:
        ok, err, sha, no_changes, n_pushed = merge_and_push_seeds_batch(
            entries, commit_message=message, skipped=skipped,
        )
    except SeedFetchError as exc:
        log_sync_failure("seed_read", exc=exc, broker=broker)
        return False, redact_sync_log(exc), None, False, 0
    except Exception as exc:
        ok, err, sha, no_changes, n_pushed = False, exc, None, False, 0
    if ok:
        return True, None, sha, no_changes, n_pushed or 0
    if _is_shared_store_failure(err):
        log_sync_failure("seed_read", detail=err, broker=broker)
        return False, redact_sync_log(err), None, False, 0
    if len(entries) <= 1:
        category = sync_failure_category(err)
        if category in ("broker_read", "unexpected"):
            # This function only runs after the broker read succeeded.
            category = "seed_write"
        log_sync_failure(
            category,
            exc=err if isinstance(err, BaseException) else None,
            detail=None if isinstance(err, BaseException) else err,
            broker=broker,
        )
        _remember_skipped(entries, err, skipped)
        return True, None, None, True, 0
    print(
        "snaptrade sync failure category=seed_write action=isolate",
        file=sys.stderr,
    )
    mid = len(entries) // 2
    left = _publish_batch(
        entries[:mid], commit_message=None, skipped=skipped,
        force_refresh=force_refresh, intraday=intraday,
    )
    right = _publish_batch(
        entries[mid:], commit_message=None, skipped=skipped,
        force_refresh=force_refresh, intraday=intraday,
    )
    if not left[0] and not right[0]:
        return False, redact_sync_log(left[1] or right[1]), None, False, 0
    if not left[0]:
        _remember_skipped(entries[:mid], left[1], skipped)
        return right
    if not right[0]:
        _remember_skipped(entries[mid:], right[1], skipped)
        return left
    return _combine_publish(left, right)


def _notify_connection_dropped(user_id, snaptrade_account_id, row, *, seen=None):
    """Send a one-time "reconnect your broker" email when a connection just
    broke. Idempotent via the email_sends log keyed on the account + the
    broken-at timestamp, so re-breaks after a reconnect notify again but a
    daily cron over a still-broken connection does not re-spam.

    ``seen`` — an optional set shared across ONE cron run, used to collapse
    SIBLING accounts under the same brokerage authorization. One SnapTrade
    grant commonly backs several tenant rows (e.g. one Schwab login -> 6
    accounts here), and each row is synced + flagged independently — without
    this, a single real break fired one near-identical "reconnect" email PER
    SIBLING ACCOUNT in the same run (real case: user_id=9 testingcameron got
    6 emails per break episode, 2026-09-04). Keyed on
    ``(brokerage_authorization_id or account, break date)`` so distinct
    breaks on distinct days still each notify — this only collapses the
    fan-out within one connection's one break.

    Best-effort: never raises into the sync loop.
    """
    try:
        from app.email import send_connection_dropped_email, app_base_url
        from app.models import User, get_snaptrade_account, record_email_send

        user = User.get_by_id(user_id)
        if user is None or not (user.email or "").strip():
            return  # No address on file (legacy/CLI user) — nothing to send.

        acct = get_snaptrade_account(user_id, snaptrade_account_id) or {}
        broken_at = acct.get("connection_broken_at")
        broken_key = broken_at.isoformat() if hasattr(broken_at, "isoformat") else str(broken_at or "")

        if seen is not None:
            auth_id = (
                row.get("brokerage_authorization_id")
                or acct.get("brokerage_authorization_id")
                or ""
            ).strip()
            connection_key = auth_id or f"{user_id}:{snaptrade_account_id}"
            broken_date = (
                broken_at.date().isoformat() if hasattr(broken_at, "date") else broken_key
            )
            seen_key = f"{connection_key}:{broken_date}"
            if seen_key in seen:
                return  # A sibling account under the same grant already notified.
            seen.add(seen_key)

        dedupe_key = f"{snaptrade_account_id}:{broken_key}"

        if not record_email_send(
            "connection_dropped", dedupe_key, user_id=user_id, to_email=user.email
        ):
            return  # Already notified for this break.

        broker_slug = (row.get("broker_slug") or acct.get("broker_slug") or "").strip()
        broker_label = broker_slug.title() if broker_slug else "your broker"
        account_label = (
            (row.get("display_nickname") or acct.get("display_nickname") or "")
            or (row.get("account_name") or acct.get("account_name") or "")
        ).strip()
        reconnect_url = f"{app_base_url()}/profile?tab=account#snaptrade-sync"

        send_connection_dropped_email(
            to=user.email,
            username=user.username,
            broker_label=broker_label,
            account_label=account_label,
            reconnect_url=reconnect_url,
        )
        print("snaptrade sync sent reconnect email")
    except Exception as exc:  # pragma: no cover (defensive — email never blocks sync)
        log_sync_failure("unexpected", exc=exc, broker=row.get("broker_slug"))


def _force_refresh_enabled(argv=None):
    """--force-refresh CLI flag OR SNAPTRADE_CRON_FORCE_REFRESH=1 env.

    The market-close cron passes the flag; the 23:00 backstop does not (a plain
    read is free, a force-refresh is billed per call — see module docstring).
    """
    argv = sys.argv[1:] if argv is None else argv
    if "--force-refresh" in argv:
        return True
    return (os.environ.get("SNAPTRADE_CRON_FORCE_REFRESH", "") or "").strip().lower() in (
        "1", "true", "yes", "on",
    )


def _intraday_enabled(argv=None):
    """--intraday CLI flag OR SNAPTRADE_CRON_INTRADAY=1 env.

    The intraday poll cron passes ``--intraday``: it reads the REAL-TIME
    ``recent_orders`` feed (skipping the T+1 ``activities`` feed) so same-day
    trades surface without waiting on a broker's daily holdings webhook
    (Schwab). Plain reads — no billed refresh. See the module docstring.
    """
    argv = sys.argv[1:] if argv is None else argv
    if "--intraday" in argv:
        return True
    return (os.environ.get("SNAPTRADE_CRON_INTRADAY", "") or "").strip().lower() in (
        "1", "true", "yes", "on",
    )


def _force_refresh_all(rows):
    """Fire a broker repoll for every account UP FRONT, then sleep ONE settle
    window so the bulk request adds a single wait (not one per account).

    Mirrors ``_sync_all_for_user``'s batch-refresh pattern. Each refresh is
    throttled + non-fatal; a throttled/failed refresh just falls through to the
    normal read (same outcome as the plain backstop). Returns the count of
    accounts SnapTrade accepted a refresh for.
    """
    from app.snaptrade import (
        _force_refresh_brokerage,
        SNAPTRADE_CRON_FORCE_REFRESH_SETTLE_SECONDS,
    )

    refreshed = 0
    for row in rows:
        user_id = row["user_id"]
        snaptrade_account_id = row["snaptrade_account_id"]
        try:
            ok_r, msg_r, _rem = _force_refresh_brokerage(user_id, snaptrade_account_id)
            if ok_r:
                refreshed += 1
            print(
                "snaptrade force-refresh "
                f"{'ok' if ok_r else 'skipped'} "
                f"broker={safe_broker_slug(row.get('broker_slug')) or 'unknown'}"
            )
        except Exception as exc:
            log_sync_failure(
                "unexpected", exc=exc, broker=row.get("broker_slug"),
            )

    if refreshed:
        import time
        print(
            f"Requested {refreshed} broker repoll(s); waiting "
            f"{SNAPTRADE_CRON_FORCE_REFRESH_SETTLE_SECONDS}s for SnapTrade to settle…"
        )
        time.sleep(SNAPTRADE_CRON_FORCE_REFRESH_SETTLE_SECONDS)
    return refreshed


def main():
    """Run the cron. An unexpected error is logged scrubbed and exits 1."""
    try:
        return _run_sync_cron()
    except Exception as exc:
        log_sync_failure("unexpected", exc=exc)
        return 1


def _run_sync_cron():
    from app.models import (
        init_db,
        list_all_snaptrade_accounts,
        record_snaptrade_sync_attempt,
        snaptrade_snapshot_generation_is_current,
    )

    init_db()
    rows = list_all_snaptrade_accounts() or []

    if not rows:
        print("No SnapTrade accounts to sync.")
        return 0

    from app.snaptrade import (
        _get_snaptrade_client,
        _routine_lookback_days,
        _sync_one_connection,
        SNAPTRADE_FULL_HISTORY_LOOKBACK_DAYS,
        mark_snaptrade_first_sync_completed,
        snaptrade_enabled,
    )
    from app.snaptrade import _bulk_sync_lookback_days
    from app.upload import _upload_github_config_ok

    if not snaptrade_enabled():
        print("SnapTrade is not configured (missing env or SDK). Exiting.", file=sys.stderr)
        return 1

    client = _get_snaptrade_client()
    if client is None:
        print("Could not build SnapTrade client. Exiting.", file=sys.stderr)
        return 1

    # Intraday poll: read the REAL-TIME recent_orders feed only (skip the T+1
    # activities feed) so same-day trades surface without waiting on a broker's
    # daily holdings webhook (Schwab). Plain reads — no billed refresh.
    intraday = _intraday_enabled()

    # Market-close pass: ask SnapTrade to repoll every broker BEFORE reading, so
    # brokers it does not poll in real-time (Schwab) surface the day's fills the
    # same evening. Billed per call, so gated behind --force-refresh. The DORMANT
    # force-refresh path (cached-plan-only; 403s on real-time) is mutually
    # exclusive with the intraday poll, which never refreshes.
    force_refresh = (not intraday) and _force_refresh_enabled()
    if force_refresh:
        print(f"Force-refresh pass: requesting broker repoll for {len(rows)} account(s).")
        _force_refresh_all(rows)

    total = len(rows)
    succeeded = 0
    broken = 0
    pending = 0
    errors = 0
    # Debounce for the "reconnect your broker" email: one SnapTrade
    # brokerage authorization backs many accounts (e.g. one Schwab grant ->
    # 6 tenant rows for the same login), and each row is synced + flagged
    # independently. Without this, a single real break fires one email PER
    # SIBLING ACCOUNT (6 near-identical "Action needed: reconnect Schwab"
    # emails in the same run — the exact symptom reported for user_id=9,
    # 2026-09-04). Track which (auth_id, break-date) pairs already got a
    # mail THIS run so only the first sibling notifies.
    _notified_connections_this_run = set()

    routine_days = _routine_lookback_days()
    full_days = SNAPTRADE_FULL_HISTORY_LOOKBACK_DAYS

    # Each account is synced with defer_push=True (fetch + normalize, NO
    # commit). We collect every account's frames and push ONE batched commit
    # at the end. Rationale: a per-account push fanned this cron out into ~14
    # GitHub commits a night → ~14 workflow runs (most instantly cancelled by
    # cancel-in-progress). One commit = one dbt build. Monotonic-merge
    # semantics are preserved because the batch folds accounts in the same
    # order sequential pushes did.
    batch_entries = []
    batch_account_ids = []
    pending_first_sync_marks = []

    for row in rows:
        broker = row.get("broker_slug") if isinstance(row, dict) else None
        try:
            user_id = row["user_id"]
            snaptrade_account_id = row["snaptrade_account_id"]
        except Exception as exc:
            errors += 1
            log_sync_failure("unexpected", exc=exc, broker=broker)
            continue
        # Reverse-trial gate (efficiency skip — _sync_one_connection has the
        # mandatory chokepoint): don't hit SnapTrade at all for frozen users,
        # and don't count them as errors. Fails open.
        try:
            from app.plan import user_sync_allowed
            if not user_sync_allowed(user_id):
                print(
                    "snaptrade sync skipped category=plan_frozen"
                    + (
                        f" broker={safe_broker_slug(broker)}"
                        if safe_broker_slug(broker) else ""
                    )
                )
                continue
        except Exception:
            pass
        first_done = bool(row.get("first_sync_completed"))
        # Cron uses routine semantics — never force full-history. If a
        # row hasn't completed first sync yet (e.g. user connected but
        # never clicked Sync now in the UI), the per-row decision still
        # picks the full window so day-one history lands.
        try:
            lookback = _bulk_sync_lookback_days(
                first_done,
                force_full_history=False,
                routine_days=routine_days,
                full_days=full_days,
            )
            res = _sync_one_connection(
                user_id, row, lookback_days=lookback, defer_push=True,
                # A brand-new account must land activities + snapshots before
                # it can switch to routine lookbacks. Orders-only intraday mode
                # is safe only after that initial full sync has committed.
                skip_activities=intraday and first_done,
                history_only=intraday and first_done,
            )
        except Exception as exc:
            errors += 1
            log_sync_failure("unexpected", exc=exc, broker=broker)
            continue

        if not isinstance(res, dict) or "ok" not in res:
            errors += 1
            log_sync_failure(
                "unexpected", detail="sync returned no result", broker=broker,
            )
            continue

        if res["ok"]:
            succeeded += 1
            broker_bit = (
                f" broker={safe_broker_slug(broker)}"
                if safe_broker_slug(broker) else ""
            )
            print(
                "snaptrade sync ok "
                f"history={res.get('history_rows', 0)} "
                f"positions={res.get('current_rows', 0)}{broker_bit}"
            )
            frames = res.get("frames") if isinstance(res.get("frames"), dict) else None
            # Append if there's ANYTHING to push. The intraday poll returns a
            # history-only entry (current_df=None) so a snapshot-free trade push
            # still lands. A holdings-unavailable account can return only an
            # authoritative account balance; that row is enough for onboarding
            # and must reach the batch writer too. A no-new-fills intraday run
            # returns none of the three frames and is skipped.
            balances_df = frames.get("balances_df") if frames else None
            has_balances = balances_df is not None and len(balances_df) > 0
            if frames and (
                frames.get("current_df") is not None
                or frames.get("history_df") is not None
                or has_balances
            ):
                entry = dict(frames)
                entry.setdefault("snapshot_account_id", snaptrade_account_id)
                entry.setdefault("user_id", user_id)
                if safe_broker_slug(broker):
                    entry["broker_slug"] = safe_broker_slug(broker)
                batch_entries.append(entry)
                batch_account_ids.append((user_id, snaptrade_account_id))
                # Positions and recent orders often arrive before SnapTrade
                # finishes indexing activities on a new connection. Keep that
                # account on the full-history window until SnapTrade's own
                # transaction-status flag confirms the archive is complete.
                if (
                    not first_done
                    and bool(
                        res.get("transactions_initial_sync_completed")
                    )
                ):
                    pending_first_sync_marks.append(
                        (user_id, snaptrade_account_id)
                    )
        else:
            err = res["error"] or "unknown"
            if err == "connection_broken":
                broken += 1
                log_sync_failure("connection_broken", detail=err, broker=broker)
                _notify_connection_dropped(
                    user_id, snaptrade_account_id, row,
                    seen=_notified_connections_this_run,
                )
            elif err == "connection_broken_pending":
                # First disabled=true sighting this episode — not yet
                # confirmed (see the debounce comment in
                # app.snaptrade._sync_one_connection). Quiet log line only:
                # no banner, no email, and NOT counted as a hard error so a
                # transient blip across several accounts can't fail the cron
                # (Render "notify on fail" / the ops-alert hotfix pipeline
                # would otherwise treat routine flapping as an outage).
                pending += 1
                print(
                    "snaptrade sync pending category=connection_pending"
                    + (
                        f" broker={safe_broker_slug(broker)}"
                        if safe_broker_slug(broker) else ""
                    )
                )
            else:
                errors += 1
                log_sync_failure(
                    sync_failure_category(err), detail=err, broker=broker,
                )

    # Single batched push for every account synced this run.
    pushed_note = ""
    batch_failed = False
    batch_error = None
    skipped_accounts = []
    durable_batch_account_ids = set()
    batch_generations = {
        (int(entry["user_id"]), entry.get("snapshot_account_id")):
            entry.get("snapshot_generation")
        for entry in batch_entries
        if entry.get("snapshot_account_id")
    }
    if batch_entries:
        ok_cfg, cfg_err = _upload_github_config_ok()
        if not ok_cfg:
            batch_failed = True
            batch_error = redact_sync_log(
                cfg_err or "seed store not configured"
            )
            log_sync_failure("seed_write", detail=batch_error)
            print(
                f"WARNING: {len(batch_entries)} synced account(s) did not reach "
                f"the seed store. Reason: {batch_error}",
                file=sys.stderr,
            )
        else:
            n = len(batch_entries)
            ok, err, _sha, no_changes, n_pushed = _publish_batch(
                batch_entries,
                commit_message=_batch_commit_message(
                    batch_entries, force_refresh=force_refresh, intraday=intraday,
                ),
                skipped=skipped_accounts,
                force_refresh=force_refresh,
                intraday=intraday,
            )
            if ok and n_pushed and not no_changes:
                pushed_note = f", 1 batched push ({n_pushed} accounts) → seed store"
            elif ok and no_changes and not skipped_accounts:
                pushed_note = f", no changes across {n} accounts (no push)"
            elif ok and not n_pushed:
                pushed_note = ", no accounts published"
            elif ok:
                pushed_note = f", batched push ({n_pushed} accounts) → seed store"
            else:
                batch_failed = True
                batch_error = redact_sync_log(
                    err or "unknown batch write error"
                )
                # Render's cron log is the only place this text survives.
                # The account row stores seed_write_failed:<msg> (capped
                # at 500 by the recorder below). A shared read failure is
                # the only batch error that still fails the whole run:
                # one account's load error is retried without that account.
                pushed_note = f", batched push FAILED: {batch_error}"
                print(
                    f"WARNING: batched seed push failed: {batch_error}",
                    file=sys.stderr,
                )
            skipped_pairs = _skipped_account_pairs(skipped_accounts)
            if skipped_accounts and ok:
                pushed_note += (
                    f", {len(skipped_pairs)} account(s) skipped "
                    "(seed merge)"
                )
            if ok:
                # A newer per-account fetch may have started while this cron
                # was collecting deferred frames. The batch writer drops that
                # tenant's stale positions/balances but can still merge its
                # monotonic history. Only generations that still own their
                # snapshot slot count as durable first data.
                for entry in batch_entries:
                    account_id = entry.get("snapshot_account_id")
                    generation = entry.get("snapshot_generation")
                    try:
                        entry_user_id = int(entry["user_id"])
                    except (TypeError, ValueError):
                        continue
                    if (entry_user_id, account_id) in skipped_pairs:
                        continue
                    if generation is None:
                        # History-only entries intentionally carry no snapshot
                        # generation. Older test/dry-run producers may also
                        # omit the account id; preserve their prior bookkeeping.
                        if account_id:
                            pair = (entry_user_id, account_id)
                            if pair not in skipped_pairs:
                                durable_batch_account_ids.add(pair)
                        else:
                            durable_batch_account_ids.update(
                                pair for pair in batch_account_ids
                                if pair[0] == entry_user_id
                                and pair not in skipped_pairs
                            )
                    elif (entry_user_id, account_id) not in skipped_pairs:
                        try:
                            generation_current = (
                                snaptrade_snapshot_generation_is_current(
                                    entry_user_id, account_id, generation,
                                )
                            )
                        except Exception as exc:
                            # The seed write already landed. A bookkeeping
                            # lookup must not turn that into a red cron.
                            log_sync_failure("unexpected", exc=exc)
                            generation_current = False
                        if generation_current:
                            pair = (entry_user_id, account_id)
                            durable_batch_account_ids.add(pair)
                # The broker read is not end-to-end successful until its
                # deferred frames are durable. Start the reverse-trial clock
                # here, not in _sync_one_connection, so a failed first batch
                # cannot consume trial days before any data exists. The
                # helper itself stamps only when a real (non-paper) brokerage
                # is connected. Without one it clears a stale paper-only
                # date and never rewrites a real brokerage's date.
                from app.plan import start_trial_clock
                for synced_user_id in {
                    user_id for user_id, _account_id in durable_batch_account_ids
                }:
                    try:
                        start_trial_clock(synced_user_id)
                    except Exception:
                        pass
                # The completed historical import is not durable until this
                # batch succeeds. A byte-identical no-op also proves its rows
                # are already on the seed branch.
                for pending_user_id, pending_account_id in pending_first_sync_marks:
                    if (
                        pending_user_id, pending_account_id
                    ) not in durable_batch_account_ids:
                        continue
                    try:
                        mark_snaptrade_first_sync_completed(
                            pending_user_id, pending_account_id,
                            snapshot_generation=batch_generations.get(
                                (pending_user_id, pending_account_id)
                            ),
                        )
                    except Exception as exc:
                        # Safe failure mode: leave it pending so the next cron
                        # retries the full lookback instead of truncating it.
                        log_sync_failure("unexpected", exc=exc)
    if batch_failed:
        # _sync_one_connection records a successful broker read before the
        # deferred batch is attempted. Replace that false-green status with
        # the actual end-to-end failure so the UI and operators do not claim
        # stale warehouse data was synced successfully.
        sync_error = f"seed_write_failed:{batch_error}"[:500]
        for failed_user_id, failed_account_id in batch_account_ids:
            try:
                record_snaptrade_sync_attempt(
                    failed_user_id, failed_account_id, error=sync_error,
                    snapshot_generation=batch_generations.get(
                        (failed_user_id, failed_account_id)
                    ),
                )
            except Exception as exc:
                log_sync_failure("unexpected", exc=exc)
        succeeded = max(0, succeeded - len(batch_account_ids))
        errors += len(batch_account_ids)
    elif skipped_accounts:
        # One account's frames failed to merge. The other accounts' rows
        # were written. Record the miss on that account only — do not fail
        # the cron or stamp seed_write_failed on the siblings.
        skipped_errors = _skipped_account_errors(skipped_accounts)
        for failed_user_id, failed_account_id in skipped_pairs:
            detail = skipped_errors.get(
                (failed_user_id, failed_account_id), "seed merge skipped",
            )
            sync_error = f"seed_write_failed:{detail}"[:500]
            try:
                record_snaptrade_sync_attempt(
                    failed_user_id, failed_account_id, error=sync_error,
                    snapshot_generation=batch_generations.get(
                        (failed_user_id, failed_account_id)
                    ),
                )
            except Exception as exc:
                log_sync_failure("unexpected", exc=exc)
            log_sync_failure(
                sync_failure_category(detail), detail=detail,
            )
        succeeded = max(0, succeeded - len(skipped_pairs))
        errors += len(skipped_pairs)

    mode = (
        "intraday poll" if intraday
        else "market-close force-refresh" if force_refresh
        else "backstop"
    )
    print(
        f"SnapTrade {mode} sync summary: {succeeded}/{total} succeeded, "
        f"{broken} broken connections, {pending} pending (unconfirmed), "
        f"{errors} errors{pushed_note}"
    )

    # A batch write failure must fail the cron even if some accounts synced
    # via a non-batched path (their broker read succeeded but the durable
    # write to the seed store did not) — the "succeeded" count already
    # excludes the batch-failed accounts below, but this still catches the
    # case where succeeded > 0 from other accounts while the batch itself
    # never landed.
    if batch_failed:
        return 1
    # Only an otherwise-clean run of unconfirmed disabled signals may pass
    # without a successful account. A pending account must not mask hard
    # failures on its siblings: that would make a system-wide API/session
    # outage exit green and suppress the cron/ops alert.
    if succeeded == 0 and (errors > 0 or broken > 0):
        return 1
    return 0


def _batch_commit_message(entries, *, force_refresh=False, intraday=False):
    """Human-readable one-liner + per-account detail for the batched commit."""
    n = len(entries)
    kind = (
        "intraday poll" if intraday
        else "market-close force-refresh" if force_refresh
        else "nightly backstop"
    )
    header = f"SnapTrade {kind} sync: {n} account{'s' if n != 1 else ''}"
    lines = [header]
    for e in entries:
        acct = e.get("account_name") or "?"
        cur = e.get("current_df")
        cur_n = 0 if cur is None else len(cur)
        hist = e.get("history_df")
        hist_n = 0 if hist is None else len(hist)
        if e.get("push_history_only"):
            # Intraday poll: only new trade fills were pushed (no snapshot).
            lines.append(f"- {acct}: {hist_n} tx (orders only)")
        elif e.get("skip_history"):
            lines.append(f"- {acct}: positions only ({cur_n} lines)")
        else:
            lines.append(f"- {acct}: {hist_n} tx, {cur_n} open lines")
    return "\n".join(lines)


if __name__ == "__main__":
    sys.exit(main())
