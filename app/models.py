"""
Application data model. Backed by Postgres (see ``app.db``).

Schema is created on app startup via ``init_db()``. All queries go through
``app.db.{fetch_all,fetch_one,execute,execute_returning}`` which use a
shared connection pool.
"""
import json
import logging
import os
import secrets

from flask_login import UserMixin
from werkzeug.security import generate_password_hash, check_password_hash

from app.db import execute, execute_returning, fetch_all, fetch_one, get_conn

_log = logging.getLogger(__name__)


def init_db():
    """Create tables if they don't exist. Safe to call on every startup."""
    statements = [
        """
        CREATE TABLE IF NOT EXISTS users (
            id            SERIAL PRIMARY KEY,
            username      TEXT UNIQUE NOT NULL,
            password_hash TEXT NOT NULL,
            email         TEXT
        )
        """,
        # NB: the unique index on lower(email) is created inside
        # _migrate_users_email_column() *after* the ALTER TABLE that
        # backfills the column on legacy schemas. CREATE TABLE IF NOT
        # EXISTS does not add new columns to a pre-existing table, so
        # putting the index in this list crashed startup on the prod DB
        # (UndefinedColumn: column "email" does not exist).
        """
        CREATE TABLE IF NOT EXISTS password_reset_tokens (
            id          SERIAL PRIMARY KEY,
            user_id     INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            token_hash  TEXT NOT NULL UNIQUE,
            expires_at  TIMESTAMPTZ NOT NULL,
            used_at     TIMESTAMPTZ,
            created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            requester_ip TEXT
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_password_reset_user_active
        ON password_reset_tokens (user_id) WHERE used_at IS NULL
        """,
        # Email-verification tokens (same single-use shape as password
        # reset). Confirms a signup address is real before we rely on it
        # for deliverability / recovery.
        """
        CREATE TABLE IF NOT EXISTS email_verification_tokens (
            id          SERIAL PRIMARY KEY,
            user_id     INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            token_hash  TEXT NOT NULL UNIQUE,
            expires_at  TIMESTAMPTZ NOT NULL,
            used_at     TIMESTAMPTZ,
            created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_email_verify_user_active
        ON email_verification_tokens (user_id) WHERE used_at IS NULL
        """,
        """
        CREATE TABLE IF NOT EXISTS user_accounts (
            user_id      INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            account_name TEXT NOT NULL,
            PRIMARY KEY (user_id, account_name)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS uploads (
            id            SERIAL PRIMARY KEY,
            user_id       INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            account_name  TEXT NOT NULL,
            tenant_id     TEXT,
            history_rows  INTEGER NOT NULL DEFAULT 0,
            current_rows  INTEGER NOT NULL DEFAULT 0,
            uploaded_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS insights (
            id            SERIAL PRIMARY KEY,
            user_id       INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            summary       TEXT NOT NULL,
            full_analysis TEXT NOT NULL,
            generated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS strategy_fit_insights (
            id             SERIAL PRIMARY KEY,
            user_id        INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            account_filter TEXT NOT NULL DEFAULT '',
            summary        TEXT NOT NULL,
            full_analysis  TEXT NOT NULL,
            brief_text     TEXT,
            generated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS pro_waitlist (
            id          SERIAL PRIMARY KEY,
            user_id     INTEGER REFERENCES users(id) ON DELETE SET NULL,
            email       TEXT,
            created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        # LEGACY (v1 direct Schwab): kept for idempotent init_db until Phase 6
        # cutover drops the table — see scripts/admin/v2_cutover_reset.py.
        """
        CREATE TABLE IF NOT EXISTS schwab_connections (
            id                            SERIAL PRIMARY KEY,
            user_id                       INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            account_hash                  TEXT NOT NULL,
            account_number                TEXT NOT NULL,
            account_name                  TEXT,
            token_json                    TEXT NOT NULL,
            created_at                    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at                    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            schwab_first_sync_completed   BOOLEAN NOT NULL DEFAULT FALSE,
            UNIQUE (user_id, account_number)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS weekly_mirror_scores (
            id                    SERIAL PRIMARY KEY,
            user_id               INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            week_start_date       DATE NOT NULL,
            discipline_score      REAL NOT NULL,
            intent_score          REAL NOT NULL,
            risk_alignment_score  REAL NOT NULL,
            consistency_score     REAL NOT NULL,
            mirror_score          REAL NOT NULL,
            confidence_level      TEXT NOT NULL,
            diagnostic_sentence   TEXT,
            generated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE (user_id, week_start_date)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS user_profiles (
            user_id                         INTEGER PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
            display_name                    TEXT,
            headline                        TEXT,
            bio                             TEXT,
            accent                          TEXT NOT NULL DEFAULT 'violet',
            timezone                        TEXT NOT NULL DEFAULT 'America/New_York',
            week_starts_monday              BOOLEAN NOT NULL DEFAULT TRUE,
            default_route                   TEXT NOT NULL DEFAULT 'weekly_review',
            digest_email                    BOOLEAN NOT NULL DEFAULT FALSE,
            weekly_preview_email            BOOLEAN NOT NULL DEFAULT FALSE,
            product_update_email            BOOLEAN NOT NULL DEFAULT TRUE,
            email_unsubscribe_token         TEXT,
            compact_tables                  BOOLEAN NOT NULL DEFAULT FALSE,
            privacy_mode                    BOOLEAN NOT NULL DEFAULT FALSE,
            show_account_names_on_published BOOLEAN NOT NULL DEFAULT FALSE,
            profile_visibility              TEXT NOT NULL DEFAULT 'private',
            created_at                      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at                      TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        # LEGACY (Aug 2026 surface audit): the community feature was removed.
        # user_follows / community_published_trades / community_posts stay in
        # the schema so existing rows survive until a deliberate drop
        # migration; no code reads or writes them anymore.
        """
        CREATE TABLE IF NOT EXISTS user_follows (
            follower_id  INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            following_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (follower_id, following_id),
            CHECK (follower_id <> following_id)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS community_published_trades (
            id                SERIAL PRIMARY KEY,
            user_id           INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            trade_fingerprint TEXT NOT NULL,
            account_name      TEXT NOT NULL,
            symbol            TEXT NOT NULL,
            strategy          TEXT NOT NULL,
            trade_symbol      TEXT NOT NULL DEFAULT '',
            open_date         TEXT NOT NULL,
            close_date        TEXT NOT NULL DEFAULT '',
            status            TEXT NOT NULL,
            display_pnl       REAL,
            caption           TEXT,
            published_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE (user_id, trade_fingerprint)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS community_posts (
            id                  SERIAL PRIMARY KEY,
            user_id             INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            body                TEXT NOT NULL,
            symbol              TEXT,
            strategy            TEXT,
            attached_fingerprint TEXT,
            attachment_kind     TEXT,
            attachment_json     TEXT,
            visibility          TEXT NOT NULL DEFAULT 'followers',
            created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_community_posts_author_created
        ON community_posts (user_id, created_at DESC)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_community_posts_visibility_created
        ON community_posts (visibility, created_at DESC)
        """,
        """
        CREATE TABLE IF NOT EXISTS user_review_visits (
            user_id        INTEGER PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
            last_visit_at  TIMESTAMPTZ NOT NULL,
            prev_visit_at  TIMESTAMPTZ
        )
        """,
        # Idempotency log for outbound email. Every send the app initiates
        # (connection-dropped notice, weekly digest, re-engagement) records a
        # row keyed by (kind, dedupe_key). The UNIQUE constraint + INSERT ...
        # ON CONFLICT DO NOTHING is the "send exactly once" guard so a cron
        # that runs daily doesn't re-notify on every pass.
        """
        CREATE TABLE IF NOT EXISTS email_sends (
            id          SERIAL PRIMARY KEY,
            user_id     INTEGER REFERENCES users(id) ON DELETE CASCADE,
            kind        TEXT NOT NULL,
            dedupe_key  TEXT NOT NULL,
            to_email    TEXT,
            sent_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE (kind, dedupe_key)
        )
        """,
        # Deliverability suppression list. A row here means "do not email
        # this address" — populated by the Resend webhook (hard bounces,
        # spam complaints) and optionally by hand. ``reason`` drives how
        # strictly we suppress: hard_bounce/invalid/manual block ALL mail
        # (the address is undeliverable or a person asked to stop);
        # complaint blocks only lifecycle/marketing mail (we may still send
        # critical transactional like a password reset). Email is stored
        # normalized (lower/trim) and is the primary key.
        """
        CREATE TABLE IF NOT EXISTS email_suppressions (
            email       TEXT PRIMARY KEY,
            reason      TEXT NOT NULL,
            detail      TEXT,
            created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        # Login attempt log — feeds the per-username lockout. We keep a
        # row per failed attempt rather than a single counter so we can
        # (a) auto-clear after the cooldown without scheduled work
        # (b) audit what happened during a brute-force probe.
        # Successful logins prune the attacker's prior failures.
        """
        CREATE TABLE IF NOT EXISTS login_attempts (
            id            SERIAL PRIMARY KEY,
            username_lc   TEXT NOT NULL,
            success       BOOLEAN NOT NULL,
            ip_address    TEXT,
            user_agent    TEXT,
            created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_login_attempts_username_recent
        ON login_attempts (username_lc, created_at DESC)
        """,
        # Feedback inbox — anything testers want to flag (broken numbers,
        # ugly mobile, "this is confusing"). Admin reads the table from
        # /admin/feedback and acts on it. ON DELETE SET NULL so removing
        # a user does not erase their bug reports.
        """
        CREATE TABLE IF NOT EXISTS feedback (
            id           SERIAL PRIMARY KEY,
            user_id      INTEGER REFERENCES users(id) ON DELETE SET NULL,
            username     TEXT,
            body         TEXT NOT NULL,
            page_path    TEXT,
            user_agent   TEXT,
            ip_address   TEXT,
            created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            resolved_at  TIMESTAMPTZ
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_feedback_unresolved_created
        ON feedback (created_at DESC) WHERE resolved_at IS NULL
        """,
        # SnapTrade aggregator: one row per HappyTrader user. Stores the
        # SnapTrade-issued userId/userSecret pair we need to call every
        # SnapTrade endpoint on the user's behalf. Mirrors the per-grant
        # nature of OAuth — one SnapTrade user can carry many linked
        # broker accounts (Fidelity + Vanguard + Robinhood + ...).
        # See plan: SnapTrade multi-broker integration.
        """
        CREATE TABLE IF NOT EXISTS snaptrade_connections (
            user_id            INTEGER PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
            snaptrade_user_id  TEXT NOT NULL UNIQUE,
            snaptrade_secret   TEXT NOT NULL,
            created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        # SnapTrade per-account rows. Mirrors schwab_connections grain
        # (one row per linked broker account). ``account_name`` is the
        # warehouse-facing tenant label that flows into seed.Account —
        # follow ``docs/USER_ID_TENANCY.md`` rules: never rename it
        # after first sync. ``broker_slug`` is SnapTrade's canonical
        # broker identifier ('SCHWAB', 'FIDELITY', 'VANGUARD', ...) so
        # the UI can show broker logos / branding without an extra
        # API round-trip. ``connection_broken_at`` mirrors
        # ``refresh_token_invalid_at`` from schwab_connections.
        """
        CREATE TABLE IF NOT EXISTS snaptrade_accounts (
            id                          SERIAL PRIMARY KEY,
            user_id                     INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            snaptrade_account_id        TEXT NOT NULL,
            tenant_id                   TEXT,
            institution_account_id      TEXT,
            broker_slug                 TEXT NOT NULL,
            account_number_masked       TEXT,
            account_name                TEXT NOT NULL,
            display_nickname            TEXT,
            first_sync_completed        BOOLEAN NOT NULL DEFAULT FALSE,
            snapshot_sync_generation    BIGINT NOT NULL DEFAULT 0,
            last_sync_at                TIMESTAMPTZ,
            holdings_last_successful_sync TIMESTAMPTZ,
            last_sync_error             TEXT,
            connection_broken_at        TIMESTAMPTZ,
            early_broker_cohort         BOOLEAN NOT NULL DEFAULT FALSE,
            created_at                  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at                  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE (user_id, snaptrade_account_id)
        )
        """,
        # Broker account tenancy table — see docs/BROKER_ACCOUNT_ID_MIGRATION.md.
        #
        # One row per (user, physical broker account). The SERIAL ``id``
        # is the stable, immutable tenant key that gets stamped into
        # every BigQuery seed row. After the staged migration completes,
        # the warehouse joins on this id, not on the user-typeable
        # ``account_name`` string.
        #
        # ``broker_slug`` ∈ {'schwab', 'snaptrade', 'manual', 'demo'}.
        # ``broker_external_id`` is the broker-provided immutable handle:
        #   - schwab    → schwab_connections.account_hash
        #   - snaptrade → snaptrade_accounts.snaptrade_account_id
        #   - manual    → synthetic UUID generated at first upload
        #   - demo      → hard-coded constant per demo seed
        # The pair (broker_slug, broker_external_id) is globally unique
        # — two different users linking the same physical Schwab account
        # each get their own broker_accounts row (different user_id) but
        # the same broker_external_id, which is the right model because
        # their warehouse rows are different tenants.
        """
        CREATE TABLE IF NOT EXISTS broker_accounts (
            id                   SERIAL PRIMARY KEY,
            user_id              INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            broker_slug          TEXT NOT NULL,
            broker_external_id   TEXT NOT NULL,
            account_name         TEXT NOT NULL,
            created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE (user_id, broker_slug, broker_external_id)
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_broker_accounts_user
        ON broker_accounts (user_id)
        """,
        # broker_tenants — v2 tenancy table (see docs/V2_TENANT_KEY_DESIGN.md).
        #
        # Replaces broker_accounts (Postgres SERIAL collisions on resets),
        # schwab_connections (direct Schwab is being retired), and
        # snaptrade_accounts (collapsed into this table).
        #
        # The tenant_id column is the warehouse join key:
        #     "<broker_slug>:<broker_uuid>"
        # e.g. "snaptrade:bed78305-a764-4c4d-b4c7-fe59e391f661".
        #
        # broker_uuid comes verbatim from the broker (SnapTrade
        # AccountSimple.id). It is NEVER minted, transformed, hashed,
        # or re-cased in transit. If SnapTrade rotates that UUID after a
        # deleted/re-added connection, this first UUID remains canonical and
        # snaptrade_accounts.tenant_id maps the new transport row back to it.
        #
        # The (broker_slug, broker_uuid) UNIQUE constraint enforces the
        # "one physical broker account → one tenant_id" invariant. The
        # (user_id, snaptrade_connection_id, broker_uuid) UNIQUE
        # enforces per-user-per-account uniqueness so two users sharing
        # a brokerage login get two distinct tenant_ids (correct: they
        # should see different filtered slices).
        """
        CREATE TABLE IF NOT EXISTS broker_tenants (
            tenant_id                 TEXT PRIMARY KEY,
            user_id                   INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            broker_slug               TEXT NOT NULL,
            broker_uuid               TEXT NOT NULL,
            account_name              TEXT NOT NULL,
            account_mask              TEXT,
            broker_label              TEXT,
            institution_account_id    TEXT,
            snaptrade_connection_id   TEXT,
            connection_status         TEXT NOT NULL DEFAULT 'active',
            connection_broken_at      TIMESTAMPTZ,
            first_sync_completed      BOOLEAN NOT NULL DEFAULT FALSE,
            display_nickname          TEXT,
            created_at                TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at                TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE (broker_slug, broker_uuid)
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_broker_tenants_user
        ON broker_tenants (user_id)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_broker_tenants_status
        ON broker_tenants (connection_status)
        WHERE connection_status != 'active'
        """,
        # Onboarding survey — captured during the first SnapTrade sync wait
        # on /sync/processing as a multi-section wizard. One row per user
        # (PK on user_id); resubmitting overwrites. ``answers`` is a JSONB
        # blob so the form can grow/shrink/rename questions without a
        # schema migration — the only contract is "user_id → JSON object
        # of answers". Routes validate required keys; admin views render
        # the blob. Stored for now, not yet used to personalize copy.
        """
        CREATE TABLE IF NOT EXISTS onboarding_responses (
            user_id      INTEGER PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
            answers      JSONB NOT NULL,
            submitted_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        # SnapTrade sync observation log — APPEND-ONLY (mirrors the
        # login_attempts pattern). One row per (account, sync run). Unlike
        # snaptrade_accounts.holdings_last_successful_sync, which only keeps
        # the LATEST value, this keeps the full history so we can measure
        # "how many minutes after the 4pm ET close does each broker's
        # holdings_last_successful_sync actually advance" and retime the
        # sync cron precisely (see CLOSE-BASED REPORTING plan, Phase 3/4).
        #   cron_run_at                  = when THIS sync run executed (our clock)
        #   holdings_last_successful_sync = SnapTrade's authoritative "broker
        #                                   data as of" at run time
        #   last_sync_at                 = when we last read SnapTrade's cache
        #   ok                           = whether the run succeeded
        """
        CREATE TABLE IF NOT EXISTS snaptrade_sync_observations (
            id                            SERIAL PRIMARY KEY,
            user_id                       INTEGER REFERENCES users(id) ON DELETE CASCADE,
            snaptrade_account_id          TEXT,
            broker_slug                   TEXT,
            cron_run_at                   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            holdings_last_successful_sync TIMESTAMPTZ,
            last_sync_at                  TIMESTAMPTZ,
            ok                            BOOLEAN NOT NULL DEFAULT TRUE
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_snaptrade_sync_obs_account_recent
        ON snaptrade_sync_observations (snaptrade_account_id, cron_run_at DESC)
        """,
        # User-defined tags on position LEGS (a "chapter" of trading activity
        # for a (tenant_id, symbol) from int_position_legs). Freeform, reusable,
        # multiple tags per leg. Purely user-input metadata → lives in Postgres,
        # never in the BigQuery warehouse (which is rebuilt from seeds).
        #
        # Anchor: (user_id, tenant_id, symbol, leg_open_date). ``leg_open_date``
        # is the leg's open_date at tag time. Everywhere we match a stored tag
        # back to a CURRENT leg by date-containment — the tag belongs to the leg
        # whose [open_date, last_activity_date] contains this anchor date — so a
        # tag survives dbt re-chaptering / leg_id renumbering / leg merges.
        # (tenant_id, symbol, open_date) is unique per leg by construction
        # (chapters never overlap). Isolation is always on user_id.
        """
        CREATE TABLE IF NOT EXISTS position_leg_tags (
            id            SERIAL PRIMARY KEY,
            user_id       INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            tenant_id     TEXT NOT NULL,
            symbol        TEXT NOT NULL,
            leg_open_date DATE NOT NULL,
            tag           TEXT NOT NULL,
            created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE (user_id, tenant_id, symbol, leg_open_date, tag)
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_position_leg_tags_user
        ON position_leg_tags (user_id)
        """,
        # Operator usage log — authenticated HTML navigations only.
        # Feeds /admin overview. No query strings, IPs, or bodies.
        """
        CREATE TABLE IF NOT EXISTS usage_events (
            id           SERIAL PRIMARY KEY,
            user_id      INTEGER REFERENCES users(id) ON DELETE SET NULL,
            endpoint     TEXT,
            path         TEXT NOT NULL,
            status_code  INTEGER,
            created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_usage_events_created
        ON usage_events (created_at DESC)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_usage_events_user_created
        ON usage_events (user_id, created_at DESC)
        """,
        # Options 101 resume point. One small JSON blob per account.
        # The shared demo user never writes here.
        """
        CREATE TABLE IF NOT EXISTS learn_progress (
            user_id     INTEGER PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
            progress    JSONB NOT NULL,
            updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        # Account groups — user-defined labels (kids / sara / 401ks).
        # Membership is tenant-addressed so colliding "Schwab Account"
        # labels don't fuse. An account can sit in many groups; the
        # filter is the UNION of selected groups' members.
        """
        CREATE TABLE IF NOT EXISTS account_groups (
            id         SERIAL PRIMARY KEY,
            user_id    INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            name       TEXT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_account_groups_user_lower_name
        ON account_groups (user_id, LOWER(name))
        """,
        """
        CREATE TABLE IF NOT EXISTS account_group_members (
            group_id  INTEGER NOT NULL REFERENCES account_groups(id) ON DELETE CASCADE,
            tenant_id TEXT NOT NULL REFERENCES broker_tenants(tenant_id) ON DELETE CASCADE,
            PRIMARY KEY (group_id, tenant_id)
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_account_group_members_tenant
        ON account_group_members (tenant_id)
        """,
        # Invite-only private-from-admin list. An admin inserts the row.
        # ``active`` hides the book. Turning privacy off keeps the row
        # (``active`` false, ``opted_out_at`` set) so the user can turn
        # it back on. Admins cannot delete the row. Existing databases
        # get the columns in ``_migrate_admin_hidden_users_invite``.
        """
        CREATE TABLE IF NOT EXISTS admin_hidden_users (
            user_id      INTEGER PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
            added_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            added_by     INTEGER REFERENCES users(id) ON DELETE SET NULL,
            active       BOOLEAN NOT NULL DEFAULT TRUE,
            opted_out_at TIMESTAMPTZ
        )
        """,
    ]
    with get_conn() as conn:
        with conn.cursor() as cur:
            for stmt in statements:
                cur.execute(stmt)
    _migrate_schwab_first_sync_column()
    _migrate_schwab_display_nickname_column()
    _migrate_schwab_refresh_token_invalid_at_column()
    _migrate_community_posts_strategy_column()
    _migrate_account_name_unique_index()
    _migrate_users_email_column()
    _migrate_snaptrade_force_refresh_columns()
    _migrate_snaptrade_holdings_sync_column()
    _migrate_snaptrade_snapshot_sync_generation()
    _migrate_snaptrade_early_broker_cohort()
    _migrate_snaptrade_tenant_identity_columns()
    _migrate_broker_account_id_columns()
    _migrate_onboarding_responses_v2()
    _migrate_user_profiles_email_prefs()
    _migrate_user_profiles_privacy_mode()
    _migrate_users_email_verified_column()
    _migrate_users_preferred_llm_model_column()
    _migrate_users_plan_columns()
    _migrate_clear_stale_paper_trial_clocks()
    _migrate_users_stripe_columns()
    _migrate_users_ai_addon_columns()
    _migrate_users_app_view_column()
    _migrate_campaign_attribution()
    _migrate_funnel_events()
    _migrate_insight_messages_table()
    _migrate_account_group_crytpo_typo()
    _migrate_uploads_tenant_id_column()
    _migrate_admin_hidden_users_invite()
    _backfill_broker_tenant_nicknames_from_snaptrade_accounts()


def _backfill_broker_tenant_nicknames_from_snaptrade_accounts():
    """One-shot idempotent backfill: copy ``display_nickname`` from
    ``snaptrade_accounts`` (legacy table, where the existing UI writes)
    over to ``broker_tenants`` (v2 table, where Daily Review and other
    pages now read from).

    Only fills NULL targets — a nickname already on broker_tenants is
    treated as the more authoritative value and never overwritten by
    this backfill. Matches the current SnapTrade account UUID, or the
    canonical ``tenant_id`` when a reconnect issued a new UUID and the
    nickname still lives on the SnapTrade row.

    Safe to call on every startup: matches existing
    ``_migrate_*`` helpers' idempotency contract. Once the
    ``update_snaptrade_account_nickname`` dual-write path has been in
    production for one full release cycle, this backfill can be
    removed.
    """
    try:
        execute(
            "UPDATE broker_tenants bt "
            "SET display_nickname = sa.display_nickname, updated_at = NOW() "
            "FROM snaptrade_accounts sa "
            "WHERE bt.broker_slug = 'snaptrade' "
            "  AND bt.user_id = sa.user_id "
            "  AND (bt.broker_uuid = sa.snaptrade_account_id "
            "       OR bt.tenant_id = sa.tenant_id) "
            "  AND bt.display_nickname IS NULL "
            "  AND sa.display_nickname IS NOT NULL "
            "  AND length(trim(sa.display_nickname)) > 0"
        )
    except Exception as exc:
        _log.warning("broker_tenants nickname backfill skipped: %s", exc)


def _migrate_admin_hidden_users_invite():
    """Keep an invite after the user turns privacy off.

    ``CREATE TABLE IF NOT EXISTS`` does not add columns to a table that
    already exists. ``active`` is the hide switch (existing rows stay
    on). ``opted_out_at`` is when the user turned it off. The row is the
    invite, so Settings can still offer Turn on.
    """
    for ddl in (
        "ALTER TABLE admin_hidden_users ADD COLUMN IF NOT EXISTS "
        "active BOOLEAN NOT NULL DEFAULT TRUE",
        "ALTER TABLE admin_hidden_users ADD COLUMN IF NOT EXISTS "
        "opted_out_at TIMESTAMPTZ",
    ):
        try:
            execute(ddl)
        except Exception as exc:
            _log.warning("admin_hidden_users invite migration skipped: %s", exc)


def _migrate_uploads_tenant_id_column():
    """Idempotent: stamp CSV/sync upload log rows with ``tenant_id``.

    Profile / Settings / Upload history used to render ``account_name``
    through a name-only nickname map. Several SnapTrade Schwab tenants
    share ``account_name = 'Schwab Account'`` with different nicknames,
    so that map drops the name and the history table prints the broker
    label. ``tenant_id`` lets ``account_label`` look up the nickname.
    """
    try:
        execute("ALTER TABLE uploads ADD COLUMN IF NOT EXISTS tenant_id TEXT")
    except Exception as exc:
        _log.warning("uploads.tenant_id migration skipped: %s", exc)


def _migrate_users_email_verified_column():
    """Idempotent: add ``email_verified_at`` to ``users`` so we can track
    which signup emails have been confirmed. NULL = unverified (legacy rows
    and brand-new signups until they click the link)."""
    try:
        execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS email_verified_at TIMESTAMPTZ")
    except Exception as exc:
        _log.warning("users.email_verified_at migration skipped: %s", exc)


def _migrate_users_preferred_llm_model_column():
    """Idempotent: add ``preferred_llm_model`` to ``users`` so each user can
    pick which AI model narrates their insights (see app/llm.py catalog).
    NULL = no explicit choice → app falls back to llm.default_model_key()."""
    try:
        execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS preferred_llm_model TEXT")
    except Exception as exc:
        _log.warning("users.preferred_llm_model migration skipped: %s", exc)


def _migrate_users_plan_columns():
    """Idempotent: reverse-trial plan state (see app/plan.py).

    - ``plan`` — 'trial' (default for new signups) | 'beta' | 'active'.
    - ``trial_started_at`` — stamped when the first real (non-paper)
      brokerage is connected, not at signup and not for Alpaca Paper or
      CSV. NULL = clock not running. A date on a trial user who has never
      had a real brokerage is cleared; a real brokerage's date is kept.
    - ``plan_updated_at`` — audit stamp for admin/Stripe plan changes.

    GRANDFATHERING: every user that exists when the ``plan`` column first
    lands is backfilled to 'beta' (never freezes). The backfill runs only on
    the run that ADDS the column — detected via information_schema before the
    ALTER — so later signups keep the 'trial' default.
    """
    try:
        had_plan_col = fetch_one(
            "SELECT 1 FROM information_schema.columns "
            "WHERE table_name = 'users' AND column_name = 'plan'"
        ) is not None
        execute(
            "ALTER TABLE users ADD COLUMN IF NOT EXISTS "
            "plan TEXT NOT NULL DEFAULT 'trial'"
        )
        execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS trial_started_at TIMESTAMPTZ")
        execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS plan_updated_at TIMESTAMPTZ")
        if not had_plan_col:
            execute("UPDATE users SET plan = 'beta', plan_updated_at = NOW()")
    except Exception as exc:
        _log.warning("users plan-columns migration skipped: %s", exc)


def _migrate_clear_stale_paper_trial_clocks():
    """Clear trial clocks for users who never connected a real brokerage.

    Idempotent. Users with a real brokerage row are not updated. See
    ``app.plan.clear_stale_trial_clocks``.
    """
    try:
        from app.plan import clear_stale_trial_clocks
        clear_stale_trial_clocks()
    except Exception as exc:
        _log.warning("stale paper trial-clock migration skipped: %s", exc)


def _migrate_users_stripe_columns():
    """Idempotent: Stripe subscription state (see app/billing.py).

    ``users.plan`` stays the single authority the rest of the app reads —
    these columns are the Stripe MIRROR that explains *why* the plan is what
    it is, and the handles needed to manage the subscription:

    - ``stripe_customer_id`` — one Customer per user, created at first
      checkout and reused forever (so a resubscribe keeps card + history).
    - ``stripe_subscription_id`` / ``subscription_status`` — Stripe's own
      status string ('active', 'past_due', 'canceled', …), stored verbatim
      for support/debugging rather than re-derived.
    - ``subscription_price_id`` — which price they're on (monthly vs annual).
    - ``subscription_current_period_end`` — when the paid period runs out;
      also the "access until" date when a cancellation is pending.
    - ``subscription_cancel_at_period_end`` — pending cancellation.
    - ``plan_before_subscription`` — the plan the user held BEFORE they
      subscribed, so cancelling a grandfathered beta user returns them to
      'beta' rather than dropping them into a lapsed trial.

    ``stripe_events`` makes webhook handling idempotent: Stripe retries
    deliveries and can send the same event twice, and every handler here
    writes plan state.
    """
    try:
        execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS stripe_customer_id TEXT")
        execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS stripe_subscription_id TEXT")
        execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS subscription_status TEXT")
        execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS subscription_price_id TEXT")
        execute(
            "ALTER TABLE users ADD COLUMN IF NOT EXISTS "
            "subscription_current_period_end TIMESTAMPTZ"
        )
        execute(
            "ALTER TABLE users ADD COLUMN IF NOT EXISTS "
            "subscription_cancel_at_period_end BOOLEAN NOT NULL DEFAULT FALSE"
        )
        execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS plan_before_subscription TEXT")
        execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS users_stripe_customer_id_idx "
            "ON users (stripe_customer_id) WHERE stripe_customer_id IS NOT NULL"
        )
        execute(
            """
            CREATE TABLE IF NOT EXISTS stripe_events (
                event_id    TEXT PRIMARY KEY,
                event_type  TEXT,
                received_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """
        )
    except Exception as exc:
        _log.warning("users Stripe-columns migration skipped: %s", exc)


def _migrate_users_ai_addon_columns():
    """Idempotent: HappyTrader AI add-on mirror (see app/billing.py).

    These columns are a Stripe MIRROR for the *second* subscription — they
    must never be confused with ``users.plan``. Pro writes stay on the
    existing stripe_* / subscription_* columns; an AI cancellation must
    not freeze the mirror, and a Pro cancellation must not clear the add-on.
    """
    try:
        execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS ai_stripe_subscription_id TEXT")
        execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS ai_subscription_status TEXT")
        execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS ai_subscription_price_id TEXT")
    except Exception as exc:
        _log.warning("users AI-addon columns migration skipped: %s", exc)


def _migrate_users_app_view_column():
    """Idempotent: Simple vs Full. Existing users stay on the full app.

    ``app_view_chosen`` is set only when the person clicks Simple or Full.
    A paper path may set Simple while that flag is false, and must not
    replace a click. ``full_view_offer`` is the one-click prompt after the
    first real brokerage; it does not change the view by itself.
    """
    try:
        execute(
            "ALTER TABLE users ADD COLUMN IF NOT EXISTS "
            "app_view TEXT NOT NULL DEFAULT 'full'"
        )
        execute(
            "ALTER TABLE users ADD COLUMN IF NOT EXISTS "
            "app_view_chosen BOOLEAN NOT NULL DEFAULT FALSE"
        )
        execute(
            "ALTER TABLE users ADD COLUMN IF NOT EXISTS "
            "full_view_offer BOOLEAN NOT NULL DEFAULT FALSE"
        )
    except Exception as exc:
        _log.warning("users app_view migration skipped: %s", exc)


def _migrate_campaign_attribution():
    """Idempotent: /start visit cookie is stamped onto the user at signup.

    campaign_events is the funnel (visit, signup click, demo click, signup).
    The user columns are the durable "where did this person come from" mark.
    user_id is intentionally not a foreign key so the funnel row survives
    an account delete.
    """
    try:
        execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS acquisition_source TEXT")
        execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS acquisition_campaign TEXT")
        execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS acquisition_content TEXT")
        execute(
            """
            CREATE TABLE IF NOT EXISTS campaign_events (
                id            BIGSERIAL PRIMARY KEY,
                created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                event         TEXT NOT NULL,
                visit_id      TEXT NOT NULL,
                user_id       INTEGER,
                utm_source    TEXT,
                utm_campaign  TEXT,
                utm_content   TEXT,
                referrer      TEXT
            )
            """
        )
        execute(
            """
            CREATE INDEX IF NOT EXISTS idx_campaign_events_created
            ON campaign_events (created_at DESC)
            """
        )
        execute(
            """
            CREATE INDEX IF NOT EXISTS idx_campaign_events_campaign
            ON campaign_events (utm_campaign, utm_content, created_at DESC)
            """
        )
        # A local table from an earlier draft used session_id and had no
        # visit_id. CREATE TABLE IF NOT EXISTS does not add columns, so
        # both names are added and the funnel reads whichever is filled.
        execute("ALTER TABLE campaign_events ADD COLUMN IF NOT EXISTS visit_id TEXT")
        execute("ALTER TABLE campaign_events ADD COLUMN IF NOT EXISTS session_id TEXT")
        execute("ALTER TABLE campaign_events ADD COLUMN IF NOT EXISTS place TEXT")
    except Exception as exc:
        _log.warning("campaign attribution migration skipped: %s", exc)


def _migrate_funnel_events():
    """Idempotent: first-party funnel plus first-touch / last-touch columns.

    funnel_events has no email, name, or IP. user_id is the internal id
    and is nullable so a landing view can be logged before signup.
    """
    try:
        for column, typedef in (
            ("acquisition_medium", "TEXT"),
            ("acquisition_term", "TEXT"),
            ("acquisition_click_id", "TEXT"),
            ("acquisition_referrer", "TEXT"),
            ("acquisition_lt_source", "TEXT"),
            ("acquisition_lt_medium", "TEXT"),
            ("acquisition_lt_campaign", "TEXT"),
            ("acquisition_lt_content", "TEXT"),
            ("acquisition_lt_term", "TEXT"),
            ("acquisition_lt_click_id", "TEXT"),
            ("acquisition_lt_referrer", "TEXT"),
            ("acquisition_captured", "BOOLEAN"),
            ("acquisition_ads_opt_out", "BOOLEAN"),
            ("acquisition_landing", "TEXT"),
            ("acquisition_variant", "TEXT"),
            ("acquisition_lt_landing", "TEXT"),
            ("acquisition_lt_variant", "TEXT"),
        ):
            execute(
                f"ALTER TABLE users ADD COLUMN IF NOT EXISTS {column} {typedef}"
            )
        execute(
            """
            CREATE TABLE IF NOT EXISTS funnel_events (
                id           BIGSERIAL PRIMARY KEY,
                created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                event        TEXT NOT NULL,
                event_id     TEXT,
                visit_id     TEXT,
                user_id      INTEGER,
                path         TEXT,
                referrer     TEXT,
                utm_source   TEXT,
                utm_medium   TEXT,
                utm_campaign TEXT,
                utm_content  TEXT,
                utm_term     TEXT,
                rdt_cid      TEXT
            )
            """
        )
        execute(
            """
            CREATE INDEX IF NOT EXISTS idx_funnel_events_created
            ON funnel_events (created_at DESC)
            """
        )
        execute(
            """
            CREATE INDEX IF NOT EXISTS idx_funnel_events_event
            ON funnel_events (event, created_at DESC)
            """
        )
        execute(
            """
            CREATE INDEX IF NOT EXISTS idx_funnel_events_utm
            ON funnel_events (utm_source, utm_campaign, created_at DESC)
            """
        )
        # Visit lookups (bot / owner rows on the same cookie) are the
        # admin-analytics filter. Without this, each visit was a
        # sequential scan of funnel_events and /admin/analytics hung.
        execute(
            """
            CREATE INDEX IF NOT EXISTS idx_funnel_events_visit
            ON funnel_events (visit_id)
            """
        )
        # Per-user timelines and the "which visits belong to this user"
        # lookup. Anonymous pre-signup rows stay on idx_funnel_events_visit.
        execute(
            """
            CREATE INDEX IF NOT EXISTS idx_funnel_events_user_created
            ON funnel_events (user_id, created_at DESC)
            """
        )
        for column, typedef in (
            ("landing", "TEXT"),
            ("variant", "TEXT"),
            ("device", "TEXT"),
            ("detail", "TEXT"),
            # NULL user_agent on older rows cannot be classified. No default
            # on client_beacon: NULL means "before the beacon existed" and
            # still counts. New inserts set FALSE until the browser checks in.
            ("user_agent", "TEXT"),
            ("is_bot", "BOOLEAN"),
            ("client_beacon", "BOOLEAN"),
        ):
            execute(
                f"ALTER TABLE funnel_events ADD COLUMN IF NOT EXISTS {column} {typedef}"
            )
        execute(
            """
            CREATE TABLE IF NOT EXISTS funnel_internal_visits (
                visit_id   TEXT PRIMARY KEY,
                reason     TEXT,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """
        )
        from app.funnel import backfill_bot_user_agents
        backfill_bot_user_agents()
    except Exception as exc:
        _log.warning("funnel events migration skipped: %s", exc)


def _migrate_account_group_crytpo_typo():
    """Rename the known 'Crytpo' group typo to 'Crypto'.

    Skips a user who already has a group named Crypto — the unique index
    is (user_id, LOWER(name)). Idempotent.
    """
    try:
        execute(
            """
            UPDATE account_groups AS g
            SET name = 'Crypto'
            WHERE LOWER(g.name) = 'crytpo'
              AND NOT EXISTS (
                  SELECT 1 FROM account_groups AS other
                  WHERE other.user_id = g.user_id
                    AND LOWER(other.name) = 'crypto'
              )
            """
        )
    except Exception as exc:
        _log.warning("account group Crytpo rename skipped: %s", exc)


def _correct_group_display_names(groups):
    """Show 'Crytpo' as 'Crypto' unless this user already has a Crypto group.

    The chip reads the stored name. Correcting it here covers Insights,
    Trader Profile, and Settings even before the startup rename runs, and
    leaves a real second group distinguishable when both names exist.
    """
    lowered = {(g.get("name") or "").strip().lower() for g in groups}
    if "crypto" in lowered:
        return list(groups)
    out = []
    for g in groups:
        name = g.get("name") or ""
        if name.strip().lower() == "crytpo":
            g = dict(g)
            g["name"] = "Crypto"
        out.append(g)
    return out


def _migrate_insight_messages_table():
    """Idempotent: persisted Ask AI thread, scoped to one user."""
    try:
        execute(
            """
            CREATE TABLE IF NOT EXISTS insight_messages (
                id         SERIAL PRIMARY KEY,
                user_id    INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
                role       TEXT NOT NULL,
                content    TEXT NOT NULL,
                model_key  TEXT,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """
        )
        execute(
            "CREATE INDEX IF NOT EXISTS insight_messages_user_id_created_at_idx "
            "ON insight_messages (user_id, created_at)"
        )
    except Exception as exc:
        _log.warning("insight_messages table migration skipped: %s", exc)


def _migrate_user_profiles_email_prefs():
    """Idempotent: add the granular email-preference columns + unsubscribe
    token to ``user_profiles`` on databases created before the email
    strategy shipped. ``CREATE TABLE IF NOT EXISTS`` does not add columns
    to a pre-existing table, so legacy rows need the explicit ALTER.

    - ``digest_email``           — weekly *summary* opt-in (existing column).
    - ``weekly_preview_email``   — weekly *preview* (look-ahead) opt-in.
    - ``product_update_email``   — product updates + re-engagement nudges.
    - ``email_unsubscribe_token``— one-click unsubscribe token (List-Unsubscribe).
    """
    for ddl in (
        "ALTER TABLE user_profiles ADD COLUMN IF NOT EXISTS "
        "weekly_preview_email BOOLEAN NOT NULL DEFAULT FALSE",
        "ALTER TABLE user_profiles ADD COLUMN IF NOT EXISTS "
        "product_update_email BOOLEAN NOT NULL DEFAULT TRUE",
        "ALTER TABLE user_profiles ADD COLUMN IF NOT EXISTS "
        "email_unsubscribe_token TEXT",
    ):
        try:
            execute(ddl)
        except Exception as exc:
            _log.warning("user_profiles email-prefs migration skipped: %s", exc)


def _migrate_user_profiles_privacy_mode():
    """Idempotent: add the column, then turn the flag off for non-admins.

    The screen mask is an admin recording tool. A stored true on any
    other user is cleared on every startup. ``is_admin`` (ADMIN_USERS,
    never ``demo``) decides who keeps the flag.
    """
    try:
        execute(
            "ALTER TABLE user_profiles ADD COLUMN IF NOT EXISTS "
            "privacy_mode BOOLEAN NOT NULL DEFAULT FALSE"
        )
    except Exception as exc:
        _log.warning("user_profiles privacy_mode migration skipped: %s", exc)
        return
    _clear_non_admin_screen_mask()


def _clear_non_admin_screen_mask():
    """Set ``privacy_mode`` false for every user who is not an admin.

    Idempotent. Admin usernames come from ``ADMIN_USERS`` via
    ``is_admin``. An empty admin list clears every stored flag.
    """
    try:
        names = []
        for raw in (os.environ.get("ADMIN_USERS", "") or "").split(","):
            name = raw.strip()
            if name and is_admin(name):
                names.append(name.lower())
        if names:
            rows = fetch_all(
                "UPDATE user_profiles AS p "
                "SET privacy_mode = FALSE, updated_at = NOW() "
                "FROM users AS u "
                "WHERE p.user_id = u.id "
                "AND p.privacy_mode IS TRUE "
                "AND lower(u.username) <> ALL(%s) "
                "RETURNING p.user_id",
                (names,),
            )
        else:
            rows = fetch_all(
                "UPDATE user_profiles "
                "SET privacy_mode = FALSE, updated_at = NOW() "
                "WHERE privacy_mode IS TRUE "
                "RETURNING user_id"
            )
        for row in rows or []:
            _forget_shell(row.get("user_id"))
    except Exception as exc:
        _log.warning("non-admin privacy_mode clear skipped: %s", exc)


def _migrate_schwab_first_sync_column():
    """Idempotent: add schwab_first_sync_completed for per-user routine vs full-history sync UX."""
    try:
        execute(
            "ALTER TABLE schwab_connections "
            "ADD COLUMN IF NOT EXISTS schwab_first_sync_completed BOOLEAN NOT NULL DEFAULT FALSE"
        )
    except Exception as e:
        _log.warning("schwab_connections migration skipped: %s", e)


def _migrate_schwab_refresh_token_invalid_at_column():
    """Idempotent: add ``refresh_token_invalid_at`` so we can flag a
    connection whose refresh token Schwab has rejected (e.g. user
    hasn't synced in >7 days, OAuth grant revoked). Templates surface
    a "Reconnect Schwab" banner whenever this is non-NULL — without
    it, a user just sees stale data with no signal that anything is
    wrong, since cron failures are invisible to the trader.
    """
    try:
        execute(
            "ALTER TABLE schwab_connections "
            "ADD COLUMN IF NOT EXISTS refresh_token_invalid_at TIMESTAMPTZ"
        )
    except Exception as e:
        _log.warning(
            "schwab_connections refresh_token_invalid_at migration skipped: %s", e,
        )


def _migrate_broker_account_id_columns():
    """Idempotent: add nullable ``broker_account_id`` FK columns to the
    connection tables. See ``docs/BROKER_ACCOUNT_ID_MIGRATION.md``.

    Nullable on purpose for Stage 0 — existing rows survive without one
    until the operator runs the backfill (Stage 1). New rows created by
    ``schwab_callback`` / ``_register_account`` (SnapTrade) /
    ``upload_csv`` populate the column from day one.
    """
    for table in ("schwab_connections", "snaptrade_accounts", "uploads"):
        try:
            execute(
                f"ALTER TABLE {table} "
                "ADD COLUMN IF NOT EXISTS broker_account_id INTEGER "
                "REFERENCES broker_accounts(id) ON DELETE SET NULL"
            )
        except Exception as exc:
            _log.warning(
                "%s.broker_account_id migration skipped: %s", table, exc,
            )


def _migrate_onboarding_responses_v2():
    """Idempotent: upgrade ``onboarding_responses`` from the v1 two-column
    shape (``primary_reason TEXT NOT NULL, other_text TEXT``) to the v2
    shape (``answers JSONB NOT NULL``). Safe to run repeatedly:

    - On a fresh DB the v2 ``CREATE TABLE`` already shipped the new
      shape; ``DROP NOT NULL`` is a no-op (the columns don't exist) and
      ``ADD COLUMN IF NOT EXISTS`` short-circuits.
    - On a dev DB that ran v1: relax the NOT NULL on ``primary_reason``
      so the new wizard form can write rows with only ``answers``
      populated, and add the ``answers`` JSONB column.

    The v1 columns are intentionally left in place — there are unlikely
    to be any prod rows under v1 (this code shipped in the same change),
    and dropping a column on a live table is a separate decision.
    """
    try:
        execute(
            "ALTER TABLE onboarding_responses "
            "ALTER COLUMN primary_reason DROP NOT NULL"
        )
    except Exception as e:
        _log.debug("onboarding_responses.primary_reason DROP NOT NULL skipped: %s", e)
    try:
        execute(
            "ALTER TABLE onboarding_responses "
            "ADD COLUMN IF NOT EXISTS answers JSONB"
        )
    except Exception as e:
        _log.warning("onboarding_responses.answers migration skipped: %s", e)


def _migrate_snaptrade_force_refresh_columns():
    """Idempotent: add columns supporting the user-initiated
    "Refresh from broker" button on /snaptrade/accounts.

    - ``brokerage_authorization_id``: SnapTrade's per-connection
      auth UUID. Cached so the refresh button doesn't spend an extra
      ``get_user_account_details`` round-trip every press. Looked up
      lazily on first refresh and stamped here for re-use.
    - ``last_force_refresh_at``: throttle anchor. ``refresh_brokerage_
      authorization`` is BILLED PER CALL by SnapTrade — without a
      throttle a misbehaving (or impatient) user could spam it and
      run up our SnapTrade bill in a few seconds.
    """
    try:
        execute(
            "ALTER TABLE snaptrade_accounts "
            "ADD COLUMN IF NOT EXISTS brokerage_authorization_id TEXT"
        )
    except Exception as e:
        _log.warning("snaptrade_accounts brokerage_authorization_id migration skipped: %s", e)
    try:
        execute(
            "ALTER TABLE snaptrade_accounts "
            "ADD COLUMN IF NOT EXISTS last_force_refresh_at TIMESTAMPTZ"
        )
    except Exception as e:
        _log.warning("snaptrade_accounts last_force_refresh_at migration skipped: %s", e)


def _migrate_snaptrade_holdings_sync_column():
    """Idempotent: add ``holdings_last_successful_sync`` — the honest
    "broker data as of" timestamp.

    Distinct from ``last_sync_at`` (= when OUR cron last read SnapTrade's
    cache): this is SnapTrade's own ``sync_status.holdings.last_successful_sync``,
    i.e. when SnapTrade last pulled fresh holdings FROM the broker. The two
    clocks diverge exactly when a connection stalls — ``last_sync_at`` keeps
    advancing (we read the cache nightly) while the underlying broker data is
    frozen (June 2026: user_id=9 Schwab frozen 7 days while every sync
    "succeeded"). We already fetch this value for the holdings-freshness
    backstop; persisting it lets the UI publish an honest freshness badge.
    """
    try:
        execute(
            "ALTER TABLE snaptrade_accounts "
            "ADD COLUMN IF NOT EXISTS holdings_last_successful_sync TIMESTAMPTZ"
        )
    except Exception as e:
        _log.warning(
            "snaptrade_accounts holdings_last_successful_sync migration skipped: %s", e,
        )


def _migrate_snaptrade_snapshot_sync_generation():
    """Idempotent optimistic-ordering token for broker snapshot writes.

    A sync reserves a generation before calling SnapTrade. Seed writers accept
    positions/balances only while that generation is still current, so a slow
    older fetch cannot replace a newer snapshot after waiting on the shared
    seed-store write lock.
    """
    try:
        execute(
            "CREATE SEQUENCE IF NOT EXISTS "
            "snaptrade_snapshot_sync_generation_seq"
        )
        execute(
            "ALTER TABLE snaptrade_accounts "
            "ADD COLUMN IF NOT EXISTS snapshot_sync_generation "
            "BIGINT NOT NULL DEFAULT 0"
        )
    except Exception as e:
        _log.warning(
            "snaptrade_accounts snapshot_sync_generation migration skipped: %s",
            e,
        )


def _migrate_snaptrade_early_broker_cohort():
    """Idempotent: first 10 users of every SnapTrade brokerage slug.

    The flag is stamped at first connect and backfilled here for people
    who connected before the offer covered their broker. Backfill only
    sets the flag true, so a grant already stored is not revoked.
    """
    try:
        execute(
            "ALTER TABLE snaptrade_accounts "
            "ADD COLUMN IF NOT EXISTS early_broker_cohort "
            "BOOLEAN NOT NULL DEFAULT FALSE"
        )
    except Exception as e:
        _log.warning("snaptrade_accounts early_broker_cohort migration skipped: %s", e)
        return
    try:
        from app.early_broker import backfill_early_broker_cohort
        n = backfill_early_broker_cohort()
        if n:
            _log.info("early_broker_cohort backfill stamped %s account row(s)", n)
    except Exception as e:
        _log.warning("early_broker_cohort backfill skipped: %s", e)


def _migrate_snaptrade_tenant_identity_columns():
    """Persist the canonical warehouse tenant across deleted/re-added connections.

    SnapTrade account UUIDs change when a connection is deleted and recreated.
    ``tenant_id`` maps the current transport account row back to the original
    warehouse partition; ``institution_account_id`` is SnapTrade's stable
    institution-provided identity when the brokerage supplies one.
    """
    for table, column in (
        ("snaptrade_accounts", "tenant_id TEXT"),
        ("snaptrade_accounts", "institution_account_id TEXT"),
        ("broker_tenants", "institution_account_id TEXT"),
    ):
        try:
            execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {column}")
        except Exception as exc:
            _log.warning("%s identity migration skipped: %s", table, exc)
    try:
        execute(
            "UPDATE snaptrade_accounts sa SET tenant_id = bt.tenant_id "
            "FROM broker_tenants bt "
            "WHERE sa.tenant_id IS NULL "
            "AND bt.user_id = sa.user_id "
            "AND bt.tenant_id = 'snaptrade:' || sa.snaptrade_account_id"
        )
        execute(
            "UPDATE broker_tenants bt SET "
            "account_mask = COALESCE(bt.account_mask, sa.account_number_masked), "
            "broker_label = COALESCE(bt.broker_label, sa.broker_slug), "
            "updated_at = NOW() "
            "FROM snaptrade_accounts sa "
            "WHERE sa.user_id = bt.user_id AND sa.tenant_id = bt.tenant_id "
            "AND (bt.account_mask IS NULL OR bt.broker_label IS NULL)"
        )
    except Exception as exc:
        _log.warning("SnapTrade tenant identity backfill skipped: %s", exc)


def _migrate_schwab_display_nickname_column():
    """
    Idempotent: add display_nickname column. This is a UI-only label that lets
    a trader distinguish multiple Schwab accounts (e.g. "Roth IRA",
    "Joint brokerage") on the front end *without* changing account_name —
    account_name is the BigQuery tenancy key and renaming it would orphan
    every existing row in the warehouse.
    """
    try:
        execute(
            "ALTER TABLE schwab_connections ADD COLUMN IF NOT EXISTS display_nickname TEXT"
        )
    except Exception as e:
        _log.warning("schwab_connections display_nickname migration skipped: %s", e)


def _migrate_community_posts_strategy_column():
    """Idempotent: add strategy tag column to community_posts so traders can tag
    posts with a strategy (Covered Call, Wheel, PMCC, etc) in addition to a symbol."""
    try:
        execute("ALTER TABLE community_posts ADD COLUMN IF NOT EXISTS strategy TEXT")
    except Exception as e:
        _log.warning("community_posts strategy migration skipped: %s", e)
    try:
        execute("ALTER TABLE community_posts ADD COLUMN IF NOT EXISTS attachment_kind TEXT")
        execute("ALTER TABLE community_posts ADD COLUMN IF NOT EXISTS attachment_json TEXT")
    except Exception as e:
        _log.warning("community_posts attachment migration skipped: %s", e)


def _migrate_users_email_column():
    """Idempotent: add users.email column on databases created before
    self-serve password recovery existed, then create the partial unique
    index on lower(email).

    Order matters: the index references the email column, so on a legacy
    DB where CREATE TABLE IF NOT EXISTS users was a no-op (table already
    existed without email) the column has to be added first. This used to
    live in init_db()'s statements list and crashed boot with
    UndefinedColumn: column "email" does not exist.
    """
    try:
        execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS email TEXT")
    except Exception as exc:
        _log.warning("users.email migration skipped: %s", exc)
        return  # no email column ⇒ no index to create

    # Email is optional for legacy rows but unique when present, so two
    # users can never share a recovery address. Index uses lower(email)
    # so 'Foo@bar.com' and 'foo@bar.com' collide on signup.
    try:
        execute(
            """CREATE UNIQUE INDEX IF NOT EXISTS uniq_users_email_lower
               ON users (lower(email)) WHERE email IS NOT NULL"""
        )
    except Exception as exc:
        _log.warning(
            "uniq_users_email_lower index not created (likely duplicate "
            "emails on legacy rows): %s. Resolve with: SELECT lower(email), "
            "count(*) FROM users WHERE email IS NOT NULL GROUP BY 1 HAVING "
            "count(*) > 1;",
            exc,
        )


def _migrate_account_name_unique_index():
    """
    Drop the legacy global-unique index on user_accounts.account_name.

    Earlier in the app's life this index enforced "one user per
    normalized account label" because ``account_name`` was the only
    BigQuery scoping key — sharing a label leaked rows across tenants.
    We've since switched to ``user_id`` as the row-level tenant key on
    every BQ read (see docs/USER_ID_TENANCY.md and the
    bigquery-tenant-isolation rule), so two users (e.g. a parent and
    a child) can legitimately share a label like "Schwab Account".
    This migration removes the global-unique index from any DB where
    it actually got installed; its absence on most prod DBs (the
    install commonly failed during open-beta because pre-existing
    duplicates blocked it) is also fine. The per-user uniqueness is
    still enforced by the table's ``(user_id, account_name)``
    primary/unique key combined with ``ON CONFLICT (user_id,
    account_name) DO NOTHING`` in ``add_account_for_user``.
    """
    try:
        execute("DROP INDEX IF EXISTS uniq_user_accounts_global_account_name")
    except Exception as exc:
        _log.warning(
            "Could not drop legacy uniq_user_accounts_global_account_name "
            "index: %s. The app no longer relies on it; you can drop it "
            "manually if it still exists.",
            exc,
        )


class User(UserMixin):
    """Simple user model backed by Postgres."""

    def __init__(self, id, username, password_hash, email=None):
        self.id = id
        self.username = username
        self.password_hash = password_hash
        self.email = email

    def check_password(self, password):
        # The public demo username cannot authenticate with a password.
        # The login route rejects it too; this covers every other check.
        if (self.username or "").lower() == "demo":
            return False
        return check_password_hash(self.password_hash, password)

    @staticmethod
    def _from_row(row):
        if not row:
            return None
        return User(
            id=row["id"],
            username=row["username"],
            password_hash=row["password_hash"],
            email=row.get("email") if isinstance(row, dict) else None,
        )

    @staticmethod
    def get_by_id(user_id):
        return User._from_row(
            fetch_one(
                "SELECT id, username, password_hash, email FROM users WHERE id = %s",
                (user_id,),
            )
        )

    @staticmethod
    def get_by_username(username):
        return User._from_row(
            fetch_one(
                "SELECT id, username, password_hash, email FROM users WHERE username = %s",
                (username,),
            )
        )

    @staticmethod
    def get_by_email(email):
        """Lookup is case-insensitive (mirrors uniq_users_email_lower).
        Returns None when no row matches; treat that as 'no account' but do
        not echo it back to the requester in /forgot-password to avoid
        leaking which addresses are signed up."""
        if not email:
            return None
        return User._from_row(
            fetch_one(
                "SELECT id, username, password_hash, email FROM users "
                "WHERE lower(email) = lower(%s) LIMIT 1",
                (email,),
            )
        )

    @staticmethod
    def create(username, password, email=None):
        password_hash = generate_password_hash(password)
        clean_email = (email or "").strip() or None
        execute(
            "INSERT INTO users (username, password_hash, email) VALUES (%s, %s, %s)",
            (username, password_hash, clean_email),
        )

    @staticmethod
    def update_password(user_id, new_password):
        execute(
            "UPDATE users SET password_hash = %s WHERE id = %s",
            (generate_password_hash(new_password), user_id),
        )

    @staticmethod
    def update_email(user_id, email):
        clean = (email or "").strip() or None
        execute("UPDATE users SET email = %s WHERE id = %s", (clean, user_id))


def delete_user(user_id):
    """Permanently delete a user and cascade-clean every related Postgres row.

    Every user-scoped table is declared with ``ON DELETE CASCADE`` on
    ``users(id)``, so a single ``DELETE FROM users`` removes
    user_profiles, user_accounts, schwab_connections, weekly_mirror_scores,
    insights, strategy_fit_insights, uploads, password_reset_tokens,
    user_review_visits, user_follows (both directions), community_posts,
    and community_published_trades in the same transaction.

    Two tables retain the row on purpose:
      * ``feedback``     — ON DELETE SET NULL so bug reports outlive the user.
      * ``pro_waitlist`` — ON DELETE SET NULL so waitlist entries survive.
      * ``login_attempts`` has no FK (keyed by ``username_lc``); rows persist
        as audit trail but become unreachable from any user lookup.

    This does NOT touch BigQuery. The warehouse marts are rebuilt from the
    raw seed tables (``ccwj-dbt.analytics_raw``, see ``app/seed_store.py``)
    on every dbt build, so a BQ ``DELETE`` against a mart would be undone
    the next build. Use ``app.upload.purge_user_id_from_seeds`` first when
    you want the warehouse cleaned alongside the Postgres delete (despite
    its legacy name, it resolves the user's canonical tenant_ids, rewrites
    the raw tables, and dispatches a rebuild).

    Returns True on success, False if the DELETE raised.
    """
    try:
        execute("DELETE FROM users WHERE id = %s", (user_id,))
        return True
    except Exception as exc:
        _log.warning("delete_user(%s) failed: %s", user_id, exc)
        return False


# ------------------------------------------------------------------
# User <-> Account association
# ------------------------------------------------------------------

def _is_ephemeral_demo_user(user_id) -> bool:
    from app.demo_guard import is_ephemeral_demo_id
    return is_ephemeral_demo_id(user_id)


def _postgres_user_id(user_id):
    """Numeric ``users.id``, or None for a demo session / non-numeric id."""
    from app.demo_guard import numeric_user_id
    return numeric_user_id(user_id)


def get_accounts_for_user(user_id):
    if _is_ephemeral_demo_user(user_id):
        from app.demo_guard import DEMO_ACCOUNT_NAME
        return [DEMO_ACCOUNT_NAME]
    rows = fetch_all(
        "SELECT account_name FROM user_accounts WHERE user_id = %s ORDER BY account_name",
        (user_id,),
    )
    return [r["account_name"] for r in rows]


def add_account_for_user(user_id, account_name):
    """Link an account label to a user.

    Idempotent for the same ``(user_id, account_name)`` via the
    table's primary/unique key on that pair. Two **different** users
    can both claim the same label (e.g. a parent and a child both
    calling their account "Schwab Account") — tenant isolation is
    enforced at the row level by ``user_id`` everywhere downstream
    (every BQ query passes through ``_account_sql_and`` and every
    DataFrame through ``_filter_df_by_accounts``). See
    ``docs/USER_ID_TENANCY.md``.
    """
    execute(
        "INSERT INTO user_accounts (user_id, account_name) VALUES (%s, %s) "
        "ON CONFLICT (user_id, account_name) DO NOTHING",
        (user_id, account_name),
    )


class AccountClaimedError(Exception):
    """Deprecated.

    Used to be raised when a label was already linked to a different
    user, back when ``account_name`` was the BigQuery tenancy key. With
    ``user_id`` as the tenant key, two users can share a label safely,
    so this is never raised anymore. The class is kept so existing
    ``except AccountClaimedError`` blocks in ``app/upload.py`` and
    ``app/schwab.py`` continue to compile; they're now harmless dead
    branches that can be removed in a follow-up cleanup.
    """

    def __init__(self, account_name: str, owner_user_id: int):
        super().__init__(
            f"Account label {account_name!r} is already linked to another user "
            f"(owner_user_id={owner_user_id})."
        )
        self.account_name = account_name
        self.owner_user_id = owner_user_id


def account_is_claimed_by_other(user_id, account_name):  # noqa: ARG001
    """Deprecated — always returns False.

    Sharing account labels across users is allowed now that ``user_id``
    is the tenant key on every BQ read. Kept as a callable so existing
    pre-flight checks in ``upload.py`` / ``schwab.py`` keep compiling
    and become no-ops.
    """
    return False


def find_cross_tenant_account_conflicts(account_names):  # noqa: ARG001
    """Deprecated — always returns an empty set.

    See ``account_is_claimed_by_other`` and ``docs/USER_ID_TENANCY.md``.
    """
    return set()


def remove_account_for_user(user_id, account_name):
    execute(
        "DELETE FROM user_accounts WHERE user_id = %s AND account_name = %s",
        (user_id, account_name),
    )


# ------------------------------------------------------------------
# Broker account tenancy
# (see docs/BROKER_ACCOUNT_ID_MIGRATION.md)
# ------------------------------------------------------------------

MANUAL_BROKER_SLUG = "manual"
DEMO_BROKER_SLUG = "demo"
SCHWAB_BROKER_SLUG = "schwab"
SNAPTRADE_BROKER_SLUG = "snaptrade"


def get_or_create_broker_account(
    user_id, broker_slug, broker_external_id, account_name,
):
    """Idempotent upsert for ``broker_accounts``. Returns the row id.

    The natural key is ``(user_id, broker_slug, broker_external_id)`` —
    a single physical broker account belonging to a single HappyTrader
    user. Two users linking the same physical Schwab account each get
    their own row (different ``user_id``) but the same
    ``broker_external_id``.

    ``account_name`` is captured on FIRST insert and refreshed on
    re-link only if the new label is non-empty AND different. We never
    let an empty label overwrite a previously-captured one (broker
    APIs occasionally ship empty nicknames mid-session).
    """
    uid = _postgres_user_id(user_id)
    if uid is None:
        raise ValueError("user_id is required")
    slug = (broker_slug or "").strip().lower()
    if not slug:
        raise ValueError("broker_slug is required")
    ext = (broker_external_id or "").strip()
    if not ext:
        raise ValueError("broker_external_id is required")
    label = (account_name or "").strip()
    if not label:
        raise ValueError("account_name is required")

    row = fetch_one(
        "SELECT id, account_name FROM broker_accounts "
        "WHERE user_id = %s AND broker_slug = %s AND broker_external_id = %s",
        (uid, slug, ext),
    )
    if row:
        if label and label != (row.get("account_name") or ""):
            execute(
                "UPDATE broker_accounts SET account_name = %s, "
                "updated_at = NOW() WHERE id = %s",
                (label, row["id"]),
            )
        return int(row["id"])

    new_row = execute_returning(
        "INSERT INTO broker_accounts "
        "(user_id, broker_slug, broker_external_id, account_name) "
        "VALUES (%s, %s, %s, %s) "
        "ON CONFLICT (user_id, broker_slug, broker_external_id) "
        "DO UPDATE SET updated_at = NOW() "
        "RETURNING id",
        (uid, slug, ext, label),
    )
    return int(new_row["id"])


def get_broker_account_by_id(broker_account_id):
    """Lookup a single broker_accounts row by primary key."""
    if broker_account_id is None:
        return None
    return fetch_one(
        "SELECT id, user_id, broker_slug, broker_external_id, account_name, "
        "created_at, updated_at FROM broker_accounts WHERE id = %s",
        (int(broker_account_id),),
    )


def get_broker_account_ids_for_user(user_id):
    """Return the list of ``broker_accounts.id`` owned by this user.

    Stage 3 read path: the Flask filter will use this to scope every
    BigQuery query to the user's broker_account_ids. Until then it's
    only used in tests / diagnostics.
    """
    uid = _postgres_user_id(user_id)
    if uid is None:
        return []
    rows = fetch_all(
        "SELECT id FROM broker_accounts WHERE user_id = %s ORDER BY id",
        (uid,),
    )
    return [int(r["id"]) for r in rows]


def get_broker_accounts_for_user(user_id):
    """Return full broker_accounts rows for this user (display use)."""
    uid = _postgres_user_id(user_id)
    if uid is None:
        return []
    return fetch_all(
        "SELECT id, user_id, broker_slug, broker_external_id, account_name, "
        "created_at, updated_at FROM broker_accounts "
        "WHERE user_id = %s ORDER BY id",
        (uid,),
    )


# ------------------------------------------------------------------
# Broker tenants (v2 tenancy — see docs/V2_TENANT_KEY_DESIGN.md)
#
# tenant_id := "<broker_slug>:<broker_uuid>"  — the warehouse join key.
# broker_uuid is the broker-stable identifier (SnapTrade UUID, etc).
# Never minted by us, never transformed in transit. The structural
# guarantee that defeats every drift / collision bug the v1
# broker_account_id SERIAL produced.
# ------------------------------------------------------------------


def build_tenant_id(broker_slug, broker_uuid):
    """Compose the warehouse tenant_id from (broker_slug, broker_uuid).

    Format spec (locked in docs/V2_TENANT_KEY_DESIGN.md):
        tenant_id := "<broker_slug>:<broker_uuid>"

    Raises ``ValueError`` for empty / invalid inputs — fail fast so
    a None broker_uuid never silently becomes ``"snaptrade:None"``.
    """
    slug = (broker_slug or "").strip().lower()
    if not slug:
        raise ValueError("broker_slug is required")
    uuid_part = (broker_uuid or "").strip()
    if not uuid_part:
        raise ValueError("broker_uuid is required")
    return f"{slug}:{uuid_part}"


def _forget_shell(user_id):
    """Drop the two-minute shell cache after a connect, sync, or profile write."""
    if user_id is None:
        return
    try:
        from app.shell_cache import invalidate
        invalidate(user_id)
    except Exception:
        return


def _shell_load(user_id, key, loader):
    from app.shell_cache import load
    return load(user_id, key, loader)


def get_or_create_broker_tenant(
    user_id,
    broker_slug,
    broker_uuid,
    account_name,
    account_mask=None,
    broker_label=None,
    institution_account_id=None,
    snaptrade_connection_id=None,
):
    """Idempotent upsert for ``broker_tenants``. Returns ``tenant_id``.

    Natural key is ``(broker_slug, broker_uuid)`` — globally unique
    across all users, all brokers, all time. The same physical broker
    account always resolves to the same tenant_id, even after a
    Postgres drop+recreate (because broker_uuid is broker-issued, not
    ours). A key already owned by another user is rejected: ownership
    can never move implicitly through an upsert. SnapTrade registrations
    issue distinct account UUIDs per HappyTrader user; manual CSV keys
    include the owner id explicitly.

    ``account_name``/``account_mask``/``broker_label`` are captured on
    first insert and refreshed only if a non-empty new value differs
    from what's already stored — broker APIs occasionally ship empty
    nicknames mid-session and we don't want them to overwrite the
    real label.
    """
    uid = _postgres_user_id(user_id)
    if uid is None:
        raise ValueError("user_id is required")
    tenant_id = build_tenant_id(broker_slug, broker_uuid)
    slug = (broker_slug or "").strip().lower()
    uuid_part = (broker_uuid or "").strip()
    label = (account_name or "").strip()
    if not label:
        raise ValueError("account_name is required")
    mask = (account_mask or "").strip() or None
    broker_lbl = (broker_label or "").strip() or None
    institution_id = (institution_account_id or "").strip() or None
    snap_conn = (snaptrade_connection_id or "").strip() or None

    row = fetch_one(
        "SELECT tenant_id, user_id, account_name, account_mask, broker_label, "
        "institution_account_id, snaptrade_connection_id "
        "FROM broker_tenants WHERE tenant_id = %s",
        (tenant_id,),
    )
    if row:
        if int(row["user_id"]) != uid:
            raise ValueError(
                "tenant_id is already owned by another user; refusing to "
                "reuse a cross-user warehouse boundary"
            )
        updates = []
        params = []
        if label and label != (row.get("account_name") or ""):
            updates.append("account_name = %s")
            params.append(label)
        if mask and mask != (row.get("account_mask") or ""):
            updates.append("account_mask = %s")
            params.append(mask)
        if broker_lbl and broker_lbl != (row.get("broker_label") or ""):
            updates.append("broker_label = %s")
            params.append(broker_lbl)
        prior_institution_id = (row.get("institution_account_id") or "").strip()
        if institution_id and prior_institution_id and institution_id != prior_institution_id:
            raise ValueError("institution_account_id conflicts with the canonical tenant")
        if institution_id and not prior_institution_id:
            updates.append("institution_account_id = %s")
            params.append(institution_id)
        if snap_conn and snap_conn != (row.get("snaptrade_connection_id") or ""):
            updates.append("snaptrade_connection_id = %s")
            params.append(snap_conn)
        if updates:
            updates.append("updated_at = NOW()")
            params.append(tenant_id)
            execute(
                "UPDATE broker_tenants SET "
                + ", ".join(updates)
                + " WHERE tenant_id = %s",
                tuple(params),
            )
        _forget_shell(uid)
        return tenant_id

    execute(
        "INSERT INTO broker_tenants "
        "(tenant_id, user_id, broker_slug, broker_uuid, account_name, "
        " account_mask, broker_label, institution_account_id, "
        " snaptrade_connection_id) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) "
        "ON CONFLICT (tenant_id) DO UPDATE SET updated_at = NOW() "
        "WHERE broker_tenants.user_id = EXCLUDED.user_id",
        (
            tenant_id, uid, slug, uuid_part, label,
            mask, broker_lbl, institution_id, snap_conn,
        ),
    )
    # Close the SELECT→INSERT race: a concurrent different user may have
    # inserted this globally-unique tenant_id after our first lookup. The
    # guarded conflict clause leaves that row untouched; verify ownership
    # before any caller stamps or writes warehouse rows with this key.
    owner = fetch_one(
        "SELECT user_id FROM broker_tenants WHERE tenant_id = %s",
        (tenant_id,),
    )
    if not owner or int(owner["user_id"]) != uid:
        raise ValueError(
            "tenant_id ownership could not be established; refusing to "
            "write user data"
        )
    _forget_shell(uid)
    return tenant_id


def update_broker_tenant_display_nickname(user_id, tenant_id, nickname):
    """Set or clear ``broker_tenants.display_nickname`` for one tenant.

    UI-only label that shadows ``account_name`` everywhere we render
    account labels to the user (Daily Review snap table, /positions,
    /position/<symbol>, /strategies, /wealth, etc). Never writes
    ``account_name`` — that stays as the warehouse tenancy display key
    and matches what the mart's ``account`` column carries.

    Bounded to ``_MAX_SNAPTRADE_NICKNAME_LEN`` to mirror the legacy
    ``snaptrade_accounts.display_nickname`` cap. Pass empty/None to
    clear; the column is nullable.

    Scoped by ``user_id`` so one tenant cannot have their nickname
    overwritten by an admin or another user calling this directly.
    """
    uid = _postgres_user_id(user_id)
    if uid is None or not tenant_id:
        return False
    label = (nickname or "").strip()
    if len(label) > _MAX_SNAPTRADE_NICKNAME_LEN:
        label = label[:_MAX_SNAPTRADE_NICKNAME_LEN]
    value = label or None
    try:
        execute(
            "UPDATE broker_tenants SET display_nickname = %s, updated_at = NOW() "
            "WHERE tenant_id = %s AND user_id = %s",
            (value, str(tenant_id), uid),
        )
        _forget_shell(uid)
        return True
    except Exception as exc:
        _log.warning("update_broker_tenant_display_nickname failed: %s", exc)
        return False


def get_broker_tenant(tenant_id):
    """Full row by tenant_id, or None."""
    if not tenant_id:
        return None
    return fetch_one(
        "SELECT tenant_id, user_id, broker_slug, broker_uuid, "
        "account_name, account_mask, broker_label, institution_account_id, "
        "snaptrade_connection_id, connection_status, "
        "connection_broken_at, first_sync_completed, display_nickname, "
        "created_at, updated_at FROM broker_tenants WHERE tenant_id = %s",
        (str(tenant_id),),
    )


def delete_broker_tenant(tenant_id):
    """Remove one ``broker_tenants`` row. Returns the deleted row, or None.

    If no other tenant for that user still uses the same ``account_name``,
    also drop the ``user_accounts`` label so the upload sidebar does not
    keep a ghost name. Shared labels (several ``Schwab Account`` tenants)
    are left in ``user_accounts``.
    """
    tid = (tenant_id or "").strip()
    if not tid:
        return None
    row = get_broker_tenant(tid)
    if not row:
        return None
    execute("DELETE FROM broker_tenants WHERE tenant_id = %s", (tid,))
    uid = row.get("user_id")
    name = (row.get("account_name") or "").strip()
    if uid is not None and name:
        sibling = fetch_one(
            "SELECT tenant_id FROM broker_tenants "
            "WHERE user_id = %s AND account_name = %s AND tenant_id <> %s "
            "LIMIT 1",
            (int(uid), name, tid),
        )
        if sibling is None:
            remove_account_for_user(int(uid), name)
    _forget_shell(uid)
    return row


def get_tenant_ids_for_user(user_id):
    """Readable tenant_ids the user owns.

    Day-60 reverse-trial cleanup marks SnapTrade tenants ``disconnected``
    but deliberately keeps their warehouse rows so the frozen mirror stays
    readable. Include those tenants in the read boundary. A ``disabled``
    connection is still excluded until the user re-authenticates.

    Returns ``[]`` for None / unknown user / no connections.

    A public demo session is not a ``users.id``. It can read only the
    shared mirror tenant.
    """
    if user_id is None:
        return []
    if _is_ephemeral_demo_user(user_id):
        from app.demo_guard import DEMO_TENANT_ID
        return [DEMO_TENANT_ID]
    uid = _postgres_user_id(user_id)
    if uid is None:
        return []

    def _load():
        rows = fetch_all(
            "SELECT tenant_id FROM broker_tenants "
            "WHERE user_id = %s "
            "AND connection_status IN ('active', 'disconnected') "
            "ORDER BY created_at",
            (uid,),
        )
        return [r["tenant_id"] for r in rows]

    return _shell_load(uid, "tenant_ids", _load)


def get_broker_tenants_for_user(user_id, include_inactive=False):
    """Full broker_tenants rows for this user (Settings → Account display).

    By default this returns readable tenants: active connections plus
    reverse-trial ``disconnected`` tenants whose warehouse mirror is kept.
    ``include_inactive=True`` also returns disabled rows so connection
    management can show "Reconnect" CTAs for them.
    """
    if user_id is None:
        return []
    if _is_ephemeral_demo_user(user_id):
        from app.demo_guard import demo_tenant_row
        return [demo_tenant_row()]
    uid = _postgres_user_id(user_id)
    if uid is None:
        return []
    sql = (
        "SELECT tenant_id, user_id, broker_slug, broker_uuid, "
        "account_name, account_mask, broker_label, institution_account_id, "
        "snaptrade_connection_id, connection_status, "
        "connection_broken_at, first_sync_completed, display_nickname, "
        "created_at, updated_at FROM broker_tenants "
        "WHERE user_id = %s"
    )
    if not include_inactive:
        sql += " AND connection_status IN ('active', 'disconnected')"
    sql += " ORDER BY created_at"
    key = "broker_tenants_all" if include_inactive else "broker_tenants"
    return _shell_load(uid, key, lambda: fetch_all(sql, (uid,)))


ACCOUNT_GROUP_NAME_MAX = 40


def _norm_account_group_name(name):
    """Trim/collapse whitespace. Raises ValueError on empty or too-long."""
    cleaned = " ".join((name or "").split())
    if not cleaned:
        raise ValueError("Give the group a name.")
    if len(cleaned) > ACCOUNT_GROUP_NAME_MAX:
        raise ValueError(
            f"Group names can be at most {ACCOUNT_GROUP_NAME_MAX} characters."
        )
    return cleaned


def list_account_groups(user_id):
    """Groups for one user, each with member ``tenant_id``s. Ordered by name."""
    if user_id is None:
        return []
    if _is_ephemeral_demo_user(user_id):
        return []
    uid = _postgres_user_id(user_id)
    if uid is None:
        return []

    def _load():
        rows = fetch_all(
            "SELECT g.id, g.name, "
            "COALESCE(ARRAY_AGG(m.tenant_id) FILTER (WHERE m.tenant_id IS NOT NULL), "
            "'{}') AS tenant_ids "
            "FROM account_groups g "
            "LEFT JOIN account_group_members m ON m.group_id = g.id "
            "WHERE g.user_id = %s "
            "GROUP BY g.id, g.name "
            "ORDER BY LOWER(g.name), g.id",
            (uid,),
        ) or []
        out = []
        for row in rows:
            tids = row.get("tenant_ids") or []
            if isinstance(tids, str):
                tids = [tids] if tids else []
            else:
                tids = [str(t) for t in list(tids) if t]
            out.append({
                "id": int(row["id"]),
                "name": row.get("name") or "",
                "tenant_ids": tids,
            })
        return _correct_group_display_names(out)

    return _shell_load(uid, "groups", _load)


def create_account_group(user_id, name):
    """Insert a group. Returns the new row. Raises ValueError on bad/dup name."""
    uid = _postgres_user_id(user_id)
    if uid is None:
        raise ValueError("user_id is required")
    cleaned = _norm_account_group_name(name)
    existing = fetch_one(
        "SELECT id FROM account_groups "
        "WHERE user_id = %s AND LOWER(name) = LOWER(%s)",
        (uid, cleaned),
    )
    if existing:
        raise ValueError("You already have a group with that name.")
    row = execute_returning(
        "INSERT INTO account_groups (user_id, name) VALUES (%s, %s) "
        "RETURNING id, name",
        (uid, cleaned),
    )
    if not row:
        raise ValueError("Could not create the group.")
    _forget_shell(uid)
    return {"id": int(row["id"]), "name": row.get("name") or cleaned, "tenant_ids": []}


def rename_account_group(user_id, group_id, name):
    """Rename a group the user owns. Raises ValueError on bad/dup name."""
    uid = _postgres_user_id(user_id)
    if uid is None:
        raise ValueError("user_id is required")
    cleaned = _norm_account_group_name(name)
    owned = fetch_one(
        "SELECT id FROM account_groups WHERE id = %s AND user_id = %s",
        (int(group_id), uid),
    )
    if not owned:
        raise ValueError("That group isn't on your account.")
    clash = fetch_one(
        "SELECT id FROM account_groups "
        "WHERE user_id = %s AND LOWER(name) = LOWER(%s) AND id <> %s",
        (uid, cleaned, int(group_id)),
    )
    if clash:
        raise ValueError("You already have a group with that name.")
    execute(
        "UPDATE account_groups SET name = %s WHERE id = %s AND user_id = %s",
        (cleaned, int(group_id), uid),
    )
    _forget_shell(uid)
    return cleaned


def delete_account_group(user_id, group_id):
    """Drop a group the user owns (members cascade). Returns True if a row died."""
    uid = _postgres_user_id(user_id)
    if uid is None:
        return False
    owned = fetch_one(
        "SELECT id FROM account_groups WHERE id = %s AND user_id = %s",
        (int(group_id), uid),
    )
    if not owned:
        return False
    execute(
        "DELETE FROM account_groups WHERE id = %s AND user_id = %s",
        (int(group_id), uid),
    )
    _forget_shell(uid)
    return True


def set_account_group_members(user_id, group_id, tenant_ids):
    """Replace membership. Unknown / unowned tenant_ids are dropped."""
    uid = _postgres_user_id(user_id)
    if uid is None:
        raise ValueError("user_id is required")
    owned = fetch_one(
        "SELECT id FROM account_groups WHERE id = %s AND user_id = %s",
        (int(group_id), uid),
    )
    if not owned:
        raise ValueError("That group isn't on your account.")
    allowed = set(get_tenant_ids_for_user(user_id) or [])
    wanted = []
    seen = set()
    for tid in tenant_ids or []:
        t = str(tid or "").strip()
        if not t or t in seen or t not in allowed:
            continue
        seen.add(t)
        wanted.append(t)
    execute(
        "DELETE FROM account_group_members WHERE group_id = %s",
        (int(group_id),),
    )
    for tid in wanted:
        execute(
            "INSERT INTO account_group_members (group_id, tenant_id) "
            "VALUES (%s, %s) "
            "ON CONFLICT DO NOTHING",
            (int(group_id), tid),
        )
    _forget_shell(uid)
    return wanted


def tenant_ids_for_groups(user_id, group_ids):
    """Union of member tenant_ids for groups this user owns.

    Returns ``(matched_group_ids, tenant_ids)``. Unknown ids are dropped
    (``matched_group_ids`` empty → caller should ignore the param). Members
    are intersected with currently-active owned tenants so a disconnected
    account never leaks into scope.
    """
    ids = []
    seen = set()
    for raw in group_ids or []:
        try:
            gid = int(raw)
        except (TypeError, ValueError):
            continue
        if gid <= 0 or gid in seen:
            continue
        seen.add(gid)
        ids.append(gid)
    if not ids or user_id is None:
        return [], []
    if _is_ephemeral_demo_user(user_id):
        return [], []
    uid = _postgres_user_id(user_id)
    if uid is None:
        return [], []
    placeholders = ",".join(["%s"] * len(ids))
    rows = fetch_all(
        f"SELECT g.id, m.tenant_id FROM account_groups g "
        f"LEFT JOIN account_group_members m ON m.group_id = g.id "
        f"WHERE g.user_id = %s AND g.id IN ({placeholders})",
        (uid, *ids),
    ) or []
    matched = []
    matched_seen = set()
    tids = []
    tid_seen = set()
    for row in rows:
        gid = int(row["id"])
        if gid not in matched_seen:
            matched_seen.add(gid)
            matched.append(gid)
        tid = (row.get("tenant_id") or "").strip()
        if tid and tid not in tid_seen:
            tid_seen.add(tid)
            tids.append(tid)
    owned = set(get_tenant_ids_for_user(user_id) or [])
    tids = [t for t in tids if t in owned]
    return matched, tids


def mark_tenant_connection_broken(tenant_id):
    """Flag a broker tenant as needing re-auth.

    Idempotent on ``connection_broken_at`` — preserves the FIRST
    detection timestamp so the banner doesn't reset every cron run.
    """
    if not tenant_id:
        return
    owner = get_broker_tenant(tenant_id)
    try:
        execute(
            "UPDATE broker_tenants SET "
            "connection_status = 'disabled', "
            "connection_broken_at = COALESCE(connection_broken_at, NOW()), "
            "updated_at = NOW() "
            "WHERE tenant_id = %s",
            (str(tenant_id),),
        )
        if owner:
            _forget_shell(owner.get("user_id"))
    except Exception as exc:
        _log.warning("mark_tenant_connection_broken failed: %s", exc)


def clear_tenant_connection_broken(tenant_id):
    """Clear the broken-connection flag after successful re-auth."""
    if not tenant_id:
        return
    owner = get_broker_tenant(tenant_id)
    execute(
        "UPDATE broker_tenants SET "
        "connection_status = 'active', "
        "connection_broken_at = NULL, "
        "updated_at = NOW() "
        "WHERE tenant_id = %s",
        (str(tenant_id),),
    )
    if owner:
        _forget_shell(owner.get("user_id"))


def reactivate_snaptrade_tenant(
    user_id,
    tenant_id,
    *,
    account_name,
    account_mask=None,
    broker_label=None,
    institution_account_id=None,
    snaptrade_connection_id=None,
):
    """Attach a recreated SnapTrade connection to an existing tenant.

    Ownership is checked in the UPDATE predicate and again through RETURNING.
    The tenant key itself never changes, preserving warehouse and account-group
    continuity while transport account/authorization UUIDs rotate.
    """
    uid = _postgres_user_id(user_id)
    if uid is None:
        raise ValueError("SnapTrade tenant ownership could not be established")
    row = execute_returning(
        "UPDATE broker_tenants SET "
        "account_mask = COALESCE(account_mask, NULLIF(%s, '')), "
        "broker_label = COALESCE(broker_label, NULLIF(%s, '')), "
        "institution_account_id = COALESCE(institution_account_id, NULLIF(%s, '')), "
        "snaptrade_connection_id = COALESCE(NULLIF(%s, ''), snaptrade_connection_id), "
        "connection_status = 'active', connection_broken_at = NULL, "
        "updated_at = NOW() "
        "WHERE tenant_id = %s AND user_id = %s AND broker_slug = 'snaptrade' "
        "AND (NULLIF(%s, '') IS NULL OR institution_account_id IS NULL "
        "OR institution_account_id = NULLIF(%s, '')) "
        "RETURNING tenant_id",
        (
            (account_mask or "").strip(),
            (broker_label or "").strip(),
            (institution_account_id or "").strip(),
            (snaptrade_connection_id or "").strip(),
            str(tenant_id),
            uid,
            (institution_account_id or "").strip(),
            (institution_account_id or "").strip(),
        ),
    )
    if not row:
        raise ValueError("SnapTrade tenant ownership could not be established")
    _forget_shell(uid)
    return row["tenant_id"]


def mark_tenant_first_sync_completed(tenant_id):
    """Set ``first_sync_completed = TRUE`` after the initial pull."""
    if not tenant_id:
        return
    execute(
        "UPDATE broker_tenants SET first_sync_completed = TRUE, "
        "updated_at = NOW() WHERE tenant_id = %s AND first_sync_completed = FALSE",
        (str(tenant_id),),
    )


def get_broken_broker_tenants(user_id):
    """Return tenant rows needing re-auth (for the in-app banner).

    Mirrors ``get_expired_schwab_connections`` shape so the v1 banner
    template can render the same ``display_nickname or account_name``
    label.
    """
    uid = _postgres_user_id(user_id)
    if uid is None:
        return []
    try:
        return fetch_all(
            "SELECT tenant_id, account_name, display_nickname, broker_label, "
            "connection_broken_at FROM broker_tenants "
            "WHERE user_id = %s AND connection_status != 'active' "
            "ORDER BY created_at",
            (uid,),
        )
    except Exception as exc:
        _log.warning("get_broken_broker_tenants failed: %s", exc)
        return []


# ------------------------------------------------------------------
# Uploads
# ------------------------------------------------------------------

def record_upload(user_id, account_name, history_rows, current_rows, tenant_id=None):
    execute(
        "INSERT INTO uploads (user_id, account_name, history_rows, current_rows, tenant_id) "
        "VALUES (%s, %s, %s, %s, %s)",
        (user_id, account_name, history_rows, current_rows, tenant_id),
    )


def get_uploads_for_user(user_id, limit=10):
    return fetch_all(
        "SELECT account_name, history_rows, current_rows, uploaded_at, tenant_id "
        "FROM uploads WHERE user_id = %s ORDER BY uploaded_at DESC LIMIT %s",
        (user_id, limit),
    )


def count_uploads_for_user(user_id):
    """Total number of CSV uploads recorded for this user."""
    row = fetch_one(
        "SELECT COUNT(*) AS n FROM uploads WHERE user_id = %s",
        (user_id,),
    )
    return int(row["n"]) if row else 0


# ------------------------------------------------------------------
# Pro tier waitlist
# ------------------------------------------------------------------

def add_pro_waitlist_entry(user_id=None, email=None):
    """Add a logged-in user (or anonymous email) to the Pro waitlist.

    Idempotent: if the same user_id or email already exists, no-op.
    """
    if user_id is not None:
        existing = fetch_one(
            "SELECT id FROM pro_waitlist WHERE user_id = %s LIMIT 1",
            (user_id,),
        )
        if existing:
            return
        execute(
            "INSERT INTO pro_waitlist (user_id, email) VALUES (%s, %s)",
            (user_id, email),
        )
        return

    if email:
        existing = fetch_one(
            "SELECT id FROM pro_waitlist WHERE email = %s LIMIT 1",
            (email,),
        )
        if existing:
            return
        execute(
            "INSERT INTO pro_waitlist (user_id, email) VALUES (NULL, %s)",
            (email,),
        )


def is_user_on_pro_waitlist(user_id):
    if user_id is None:
        return False
    row = fetch_one(
        "SELECT 1 FROM pro_waitlist WHERE user_id = %s LIMIT 1",
        (user_id,),
    )
    return bool(row)


# ------------------------------------------------------------------
# Insights (AI analysis cache)
# ------------------------------------------------------------------

def get_user_llm_model(user_id):
    """Return the user's chosen LLM catalog key, or None if unset.

    The value is validated against the live allowlist at use-time by
    app.llm.resolve_model_key, so a stale/disabled key here degrades to the
    default model rather than erroring."""
    try:
        row = fetch_one("SELECT preferred_llm_model FROM users WHERE id = %s", (user_id,))
    except Exception:
        return None
    if not row:
        return None
    return row.get("preferred_llm_model")


def set_user_llm_model(user_id, model_key):
    """Persist the user's chosen LLM catalog key (or NULL to clear)."""
    execute(
        "UPDATE users SET preferred_llm_model = %s WHERE id = %s",
        (model_key or None, user_id),
    )


def save_insight(user_id, summary, full_analysis):
    """Save (or replace) the cached AI insight for a user."""
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM insights WHERE user_id = %s", (user_id,))
            cur.execute(
                "INSERT INTO insights (user_id, summary, full_analysis) "
                "VALUES (%s, %s, %s)",
                (user_id, summary, full_analysis),
            )


def get_insight_for_user(user_id):
    return fetch_one(
        "SELECT summary, full_analysis, generated_at FROM insights "
        "WHERE user_id = %s ORDER BY generated_at DESC LIMIT 1",
        (user_id,),
    )


def get_insight_messages(user_id, limit=12):
    """Oldest-first slice of the user's Ask AI thread (last ``limit`` turns)."""
    if user_id is None:
        return []
    try:
        rows = fetch_all(
            "SELECT role, content, model_key, created_at FROM ("
            "  SELECT id, role, content, model_key, created_at "
            "  FROM insight_messages WHERE user_id = %s "
            "  ORDER BY created_at DESC, id DESC LIMIT %s"
            ") recent ORDER BY created_at ASC, id ASC",
            (user_id, int(limit)),
        )
        return rows or []
    except Exception as exc:
        _log.warning("get_insight_messages(%s) failed: %s", user_id, exc)
        return []


def append_insight_message(user_id, role, content, model_key=None):
    """Append one turn. ``role`` is ``user`` or ``assistant``."""
    if user_id is None or role not in ("user", "assistant"):
        return False
    text = (content or "").strip()
    if not text:
        return False
    try:
        execute(
            "INSERT INTO insight_messages (user_id, role, content, model_key) "
            "VALUES (%s, %s, %s, %s)",
            (user_id, role, text, model_key or None),
        )
        return True
    except Exception as exc:
        _log.warning("append_insight_message(%s) failed: %s", user_id, exc)
        return False


def clear_insight_messages(user_id):
    """Wipe the Ask AI thread for this user. Never touches other users."""
    if user_id is None:
        return False
    try:
        execute("DELETE FROM insight_messages WHERE user_id = %s", (user_id,))
        return True
    except Exception as exc:
        _log.warning("clear_insight_messages(%s) failed: %s", user_id, exc)
        return False


def save_strategy_fit_insight(user_id, account_filter, summary, full_analysis, brief_text):
    """Save (or replace) a cached strategy-fit insight for (user, account scope).

    `account_filter` lets us cache different views separately (e.g. "All" vs
    a specific account) so toggling the account dropdown doesn't show stale
    narration."""
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM strategy_fit_insights "
                "WHERE user_id = %s AND account_filter = %s",
                (user_id, account_filter or ""),
            )
            cur.execute(
                "INSERT INTO strategy_fit_insights "
                "(user_id, account_filter, summary, full_analysis, brief_text) "
                "VALUES (%s, %s, %s, %s, %s)",
                (user_id, account_filter or "", summary, full_analysis, brief_text),
            )


def get_strategy_fit_insight_for_user(user_id, account_filter=""):
    return fetch_one(
        "SELECT summary, full_analysis, brief_text, generated_at "
        "FROM strategy_fit_insights "
        "WHERE user_id = %s AND account_filter = %s "
        "ORDER BY generated_at DESC LIMIT 1",
        (user_id, account_filter or ""),
    )


# ------------------------------------------------------------------
# Mirror Score (behavioral diagnostic)
# ------------------------------------------------------------------

def save_mirror_score(
    user_id, week_start_date,
    discipline_score, intent_score, risk_alignment_score, consistency_score,
    mirror_score, confidence_level, diagnostic_sentence=None,
):
    """Save or replace weekly mirror score for a user."""
    execute(
        """INSERT INTO weekly_mirror_scores
           (user_id, week_start_date, discipline_score, intent_score, risk_alignment_score,
            consistency_score, mirror_score, confidence_level, diagnostic_sentence)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
           ON CONFLICT (user_id, week_start_date) DO UPDATE SET
               discipline_score     = EXCLUDED.discipline_score,
               intent_score         = EXCLUDED.intent_score,
               risk_alignment_score = EXCLUDED.risk_alignment_score,
               consistency_score    = EXCLUDED.consistency_score,
               mirror_score         = EXCLUDED.mirror_score,
               confidence_level     = EXCLUDED.confidence_level,
               diagnostic_sentence  = EXCLUDED.diagnostic_sentence,
               generated_at         = NOW()""",
        (
            user_id, week_start_date,
            discipline_score, intent_score, risk_alignment_score, consistency_score,
            mirror_score, confidence_level, diagnostic_sentence,
        ),
    )


def get_mirror_score_for_user(user_id, week_start_date=None):
    """Return mirror score for user. If week_start_date is None, return latest."""
    if week_start_date:
        return fetch_one(
            """SELECT week_start_date, discipline_score, intent_score, risk_alignment_score,
                      consistency_score, mirror_score, confidence_level, diagnostic_sentence,
                      generated_at
               FROM weekly_mirror_scores
               WHERE user_id = %s AND week_start_date = %s""",
            (user_id, week_start_date),
        )
    return fetch_one(
        """SELECT week_start_date, discipline_score, intent_score, risk_alignment_score,
                  consistency_score, mirror_score, confidence_level, diagnostic_sentence,
                  generated_at
           FROM weekly_mirror_scores
           WHERE user_id = %s
           ORDER BY week_start_date DESC LIMIT 1""",
        (user_id,),
    )


def get_mirror_score_history(user_id, limit=8):
    """Return the most recent N mirror scores for trend display (oldest -> newest)."""
    rows = fetch_all(
        """SELECT week_start_date, mirror_score, discipline_score, intent_score,
                  risk_alignment_score, consistency_score, confidence_level
           FROM weekly_mirror_scores
           WHERE user_id = %s
           ORDER BY week_start_date DESC LIMIT %s""",
        (user_id, limit),
    )
    return list(reversed(rows))


# ------------------------------------------------------------------
# SnapTrade aggregator connections
# ------------------------------------------------------------------
#
# Direct Schwab (`schwab_connections` + app/schwab.py) was removed in v2.
# The legacy table DDL remains in init_db for existing deployments until
# Phase 6 cutover drops it — see scripts/admin/v2_cutover_reset.py.
#
# SnapTrade is an OAuth-style brokerage aggregator that gives us a single
# integration covering ~20 brokers (Schwab, Fidelity, Vanguard, Robinhood,
# IBKR, Tradier, ...). Per HappyTrader user we store ONE
# ``snaptrade_connections`` row (the SnapTrade userId/userSecret pair) and
# MANY ``snaptrade_accounts`` rows (one per linked brokerage account, same
# grain as ``schwab_connections``).
#
# Tenancy: ``account_name`` is the warehouse-facing label that flows into
# ``seed.Account``. NEVER rename it after first sync — that detaches every
# committed seed row from the user. ``display_nickname`` is UI-only and
# safe to change.

_MAX_SNAPTRADE_NICKNAME_LEN = 80


def save_snaptrade_user(user_id, snaptrade_user_id, snaptrade_secret):
    """
    Store (or refresh) the SnapTrade user credentials for a HappyTrader
    user. Idempotent: re-running with new credentials updates the row.

    Mirrors ``save_schwab_connection``'s "always upsert" semantic so the
    SnapTrade /connect route can blindly call this on every flow.
    """
    execute(
        """INSERT INTO snaptrade_connections
           (user_id, snaptrade_user_id, snaptrade_secret, updated_at)
           VALUES (%s, %s, %s, NOW())
           ON CONFLICT (user_id) DO UPDATE SET
               snaptrade_user_id = EXCLUDED.snaptrade_user_id,
               snaptrade_secret  = EXCLUDED.snaptrade_secret,
               updated_at        = NOW()""",
        (user_id, snaptrade_user_id, snaptrade_secret),
    )


def get_snaptrade_user(user_id):
    """Return the SnapTrade userId/userSecret row, or None."""
    if user_id is None:
        return None
    return fetch_one(
        "SELECT snaptrade_user_id, snaptrade_secret, created_at, updated_at "
        "FROM snaptrade_connections WHERE user_id = %s",
        (user_id,),
    )


def get_user_id_by_snaptrade_user_id(snaptrade_user_id):
    """Reverse lookup: SnapTrade's ``userId`` → our HappyTrader ``user_id``.

    Used by the SnapTrade webhook handler — webhook payloads carry SnapTrade's
    own userId, and we store that verbatim (namespaced when dev/staging share a
    clientId) in ``snaptrade_connections.snaptrade_user_id``. Returns the int
    user_id or None.
    """
    if not snaptrade_user_id:
        return None
    row = fetch_one(
        "SELECT user_id FROM snaptrade_connections WHERE snaptrade_user_id = %s",
        (snaptrade_user_id,),
    )
    return row["user_id"] if row else None


def remove_snaptrade_user(user_id):
    """Drop the SnapTrade user record. ON DELETE CASCADE removes account rows."""
    execute(
        "DELETE FROM snaptrade_connections WHERE user_id = %s",
        (user_id,),
    )


def mark_broker_tenants_disconnected(user_id):
    """Flag every SnapTrade tenant for a user as disconnected (reverse-trial
    day-60 disconnect). The broker_tenants rows are KEPT on purpose — they are
    the tenancy boundary for the user's warehouse data, which is never purged;
    a returning subscriber reconnects and their history is still there."""
    try:
        execute(
            "UPDATE broker_tenants SET connection_status = 'disconnected', "
            "connection_broken_at = COALESCE(connection_broken_at, NOW()), "
            "updated_at = NOW() "
            "WHERE user_id = %s AND broker_slug = 'snaptrade'",
            (user_id,),
        )
        _forget_shell(user_id)
        return True
    except Exception as exc:
        _log.warning("mark_broker_tenants_disconnected(%s) failed: %s", user_id, exc)
        return False


def upsert_snaptrade_account(
    user_id,
    snaptrade_account_id,
    *,
    tenant_id,
    institution_account_id=None,
    display_nickname=None,
    broker_slug,
    account_number_masked,
    account_name,
):
    """Insert or update a SnapTrade-managed broker account.

    ``account_name`` is the warehouse tenancy label and is overwritten on
    every upsert — SnapTrade can change the label between runs (e.g. user
    renames an account at the broker), but renaming after first sync
    orphans seed rows. Callers (the /snaptrade/callback handler) are
    expected to pass a stable label derived from broker + masked number.

    ``display_nickname`` is the user-set label. A non-blank value already
    stored on the row always wins. A blank incoming value does not clear
    it; clearing is ``update_snaptrade_account_nickname`` only.
    """
    execute(
        """INSERT INTO snaptrade_accounts
           (user_id, snaptrade_account_id, tenant_id, institution_account_id,
            display_nickname, broker_slug, account_number_masked, account_name,
            updated_at)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, NOW())
           ON CONFLICT (user_id, snaptrade_account_id) DO UPDATE SET
               tenant_id             = EXCLUDED.tenant_id,
               institution_account_id = COALESCE(
                   snaptrade_accounts.institution_account_id,
                   EXCLUDED.institution_account_id
               ),
               display_nickname       = COALESCE(
                   NULLIF(btrim(snaptrade_accounts.display_nickname), ''),
                   NULLIF(btrim(EXCLUDED.display_nickname), '')
               ),
               broker_slug           = EXCLUDED.broker_slug,
               account_number_masked = EXCLUDED.account_number_masked,
               account_name          = EXCLUDED.account_name,
               connection_broken_at  = NULL,
               last_sync_error       = CASE
                   WHEN snaptrade_accounts.last_sync_error LIKE 'connection_broken%%'
                   THEN NULL
                   ELSE snaptrade_accounts.last_sync_error
               END,
               updated_at            = NOW()""",
        (
            user_id,
            snaptrade_account_id,
            tenant_id,
            (institution_account_id or "").strip() or None,
            (display_nickname or "").strip() or None,
            broker_slug,
            account_number_masked,
            account_name,
        ),
    )
    _forget_shell(user_id)


def get_snaptrade_accounts(user_id):
    """Lightweight metadata for every SnapTrade account the user owns.

    Mirrors ``get_schwab_connections`` shape — every column the multi-
    account UI and bulk sync loop need is SELECTed here, including
    ``first_sync_completed`` (drives full-history-vs-routine lookback
    on the first sync per row, same pattern as Schwab).
    """
    if user_id is None:
        return []
    if _is_ephemeral_demo_user(user_id):
        from app.demo_guard import demo_snaptrade_account_row
        return [demo_snaptrade_account_row()]

    def _load():
        return fetch_all(
            "SELECT id, snaptrade_account_id, tenant_id, institution_account_id, "
            "broker_slug, account_number_masked, "
            "account_name, display_nickname, first_sync_completed, last_sync_at, "
            "holdings_last_successful_sync, "
            "last_sync_error, connection_broken_at, brokerage_authorization_id, "
            "last_force_refresh_at, early_broker_cohort, created_at "
            "FROM snaptrade_accounts WHERE user_id = %s "
            "ORDER BY created_at",
            (user_id,),
        )

    return _shell_load(user_id, "snap_accounts", _load)


def get_snaptrade_account(user_id, snaptrade_account_id):
    """Return one SnapTrade account row, or None."""
    if _is_ephemeral_demo_user(user_id):
        from app.demo_guard import demo_snaptrade_account_row
        row = demo_snaptrade_account_row()
        if str(snaptrade_account_id or "") == str(row["snaptrade_account_id"]):
            return row
        return None
    return fetch_one(
        "SELECT id, snaptrade_account_id, tenant_id, institution_account_id, "
        "broker_slug, account_number_masked, "
        "account_name, display_nickname, first_sync_completed, last_sync_at, "
        "holdings_last_successful_sync, "
        "last_sync_error, connection_broken_at, brokerage_authorization_id, "
        "last_force_refresh_at, early_broker_cohort, created_at "
        "FROM snaptrade_accounts WHERE user_id = %s AND snaptrade_account_id = %s",
        (user_id, snaptrade_account_id),
    )


def set_snaptrade_brokerage_authorization_id(user_id, snaptrade_account_id, authorization_id):
    """Cache SnapTrade's per-connection auth UUID on the account row.

    Looked up via ``account_information.get_user_account_details`` on the
    first force-refresh and re-used on every subsequent press so the
    button doesn't burn an extra API call to re-discover it. Idempotent
    (UPDATE is a no-op when the value matches).
    """
    auth_id = (authorization_id or "").strip() or None
    if not auth_id:
        return False
    try:
        execute(
            "UPDATE snaptrade_accounts "
            "SET brokerage_authorization_id = %s, updated_at = NOW() "
            "WHERE user_id = %s AND snaptrade_account_id = %s",
            (auth_id, user_id, snaptrade_account_id),
        )
        _forget_shell(user_id)
        return True
    except Exception as exc:
        _log.warning("set_snaptrade_brokerage_authorization_id failed: %s", exc)
        return False


def record_snaptrade_account_identity(
    user_id,
    snaptrade_account_id,
    *,
    tenant_id,
    institution_account_id=None,
):
    """Backfill stable identity from account-detail responses during sync."""
    institution_id = (institution_account_id or "").strip() or None
    if institution_id:
        tenant_row = execute_returning(
            "UPDATE broker_tenants SET "
            "institution_account_id = COALESCE(institution_account_id, %s), "
            "updated_at = NOW() WHERE tenant_id = %s AND user_id = %s "
            "AND (institution_account_id IS NULL OR institution_account_id = %s) "
            "RETURNING tenant_id",
            (institution_id, tenant_id, user_id, institution_id),
        )
        if not tenant_row:
            raise ValueError("institution account identity conflicts with tenant")
    account_row = execute_returning(
        "UPDATE snaptrade_accounts SET tenant_id = %s, "
        "institution_account_id = COALESCE(institution_account_id, %s), "
        "updated_at = NOW() "
        "WHERE user_id = %s AND snaptrade_account_id = %s "
        "AND (%s::text IS NULL OR institution_account_id IS NULL "
        "OR institution_account_id = %s::text) RETURNING id",
        (
            tenant_id, institution_id, user_id, snaptrade_account_id,
            institution_id, institution_id,
        ),
    )
    if not account_row:
        raise ValueError("SnapTrade account identity could not be persisted")


def stamp_snaptrade_force_refresh_attempt(user_id, snaptrade_account_id):
    """Stamp ``last_force_refresh_at = NOW()`` for throttle accounting.

    Called AFTER a successful ``refresh_brokerage_authorization`` SDK
    call so the next press is rate-limited. Stamping on attempt-success
    (not on attempt-start) means a 5xx from SnapTrade doesn't burn the
    user's throttle window.
    """
    try:
        execute(
            "UPDATE snaptrade_accounts "
            "SET last_force_refresh_at = NOW(), updated_at = NOW() "
            "WHERE user_id = %s AND snaptrade_account_id = %s",
            (user_id, snaptrade_account_id),
        )
        return True
    except Exception as exc:
        _log.warning("stamp_snaptrade_force_refresh_attempt failed: %s", exc)
        return False


def mark_snaptrade_first_sync_completed(
    user_id, snaptrade_account_id, *, snapshot_generation=None,
):
    """Flip the per-row first-sync flag after a successful pull. Same
    semantic as ``mark_schwab_first_sync_completed`` — newly added
    accounts default to full-history on their first sync; subsequent
    syncs use the routine lookback window."""
    where_generation = ""
    params = [user_id, snaptrade_account_id]
    if snapshot_generation is not None:
        where_generation = " AND snapshot_sync_generation = %s"
        params.append(snapshot_generation)
    execute(
        "UPDATE snaptrade_accounts SET first_sync_completed = TRUE, updated_at = NOW() "
        f"WHERE user_id = %s AND snaptrade_account_id = %s{where_generation}",
        tuple(params),
    )


def update_snaptrade_account_nickname(user_id, snaptrade_account_id, nickname):
    """UI-only label, never writes to ``account_name`` (tenancy key).

    Dual-writes to ``broker_tenants.display_nickname`` for the matching
    tenant_id so v2 read paths (``_account_label_map``,
    ``_tenant_display_label``) pick up the user-chosen label
    immediately. ``snaptrade_accounts`` is the legacy table; once it's
    fully retired the dual write can collapse to broker_tenants only.
    """
    label = (nickname or "").strip()
    if len(label) > _MAX_SNAPTRADE_NICKNAME_LEN:
        label = label[:_MAX_SNAPTRADE_NICKNAME_LEN]
    value = label or None
    try:
        execute(
            "UPDATE snaptrade_accounts SET display_nickname = %s, updated_at = NOW() "
            "WHERE user_id = %s AND snaptrade_account_id = %s",
            (value, user_id, snaptrade_account_id),
        )
    except Exception as exc:
        _log.warning("update_snaptrade_account_nickname failed: %s", exc)
        return False
    # Dual write to broker_tenants — v2 read paths use this column.
    try:
        row = get_snaptrade_account(user_id, snaptrade_account_id)
        tenant_id = (
            (row.get("tenant_id") or "").strip() if row else ""
        ) or build_tenant_id(SNAPTRADE_BROKER_SLUG, snaptrade_account_id)
        update_broker_tenant_display_nickname(user_id, tenant_id, label)
    except Exception as exc:
        _log.warning(
            "update_snaptrade_account_nickname dual-write to broker_tenants failed: %s",
            exc,
        )
    return True


def record_snaptrade_sync_attempt(
    user_id, snaptrade_account_id, *, error=None, snapshot_generation=None,
):
    """Stamp ``last_sync_at`` and (optionally) ``last_sync_error`` for the
    given account. Pass ``error=None`` on success to clear any prior
    error message; pass a string to record a failure for the UI."""
    where_generation = ""
    params = [error, user_id, snaptrade_account_id]
    if snapshot_generation is not None:
        where_generation = " AND snapshot_sync_generation = %s"
        params.append(snapshot_generation)
    execute(
        "UPDATE snaptrade_accounts "
        "SET last_sync_at = NOW(), last_sync_error = %s, updated_at = NOW() "
        f"WHERE user_id = %s AND snaptrade_account_id = %s{where_generation}",
        tuple(params),
    )


def begin_snaptrade_snapshot_sync(user_id, snaptrade_account_id):
    """Reserve and return the ordering generation for one snapshot fetch."""
    row = execute_returning(
        "UPDATE snaptrade_accounts "
        "SET snapshot_sync_generation = nextval("
        "        'snaptrade_snapshot_sync_generation_seq'"
        "    ), "
        "    updated_at = NOW() "
        "WHERE user_id = %s AND snaptrade_account_id = %s "
        "RETURNING snapshot_sync_generation",
        (user_id, snaptrade_account_id),
    )
    if not row:
        return None
    return int(row["snapshot_sync_generation"])


def snaptrade_snapshot_generation_is_current(
    user_id, snaptrade_account_id, generation,
):
    """Whether no newer snapshot fetch has started for this account."""
    if generation is None:
        return True
    row = fetch_one(
        "SELECT snapshot_sync_generation FROM snaptrade_accounts "
        "WHERE user_id = %s AND snaptrade_account_id = %s",
        (user_id, snaptrade_account_id),
    )
    return bool(
        row
        and int(row["snapshot_sync_generation"]) == int(generation)
    )


def record_snaptrade_holdings_sync(
    user_id, snaptrade_account_id, when, *, snapshot_generation=None,
):
    """Persist SnapTrade's own ``holdings.last_successful_sync`` — the
    honest "broker data as of" timestamp surfaced in the UI.

    ``when`` is a ``datetime``/``date`` (or None). None is a no-op so a
    missing/unparseable signal never clobbers a previously-good value (mirrors
    the None-is-safe philosophy of the freshness backstop). Best-effort: a
    failure here must never break an otherwise-successful sync."""
    if when is None:
        return False
    try:
        where_generation = ""
        params = [when, when, user_id, snaptrade_account_id]
        if snapshot_generation is not None:
            where_generation = " AND snapshot_sync_generation = %s"
            params.append(snapshot_generation)
        execute(
            "UPDATE snaptrade_accounts "
            "SET holdings_last_successful_sync = GREATEST("
            "        COALESCE(holdings_last_successful_sync, %s), %s"
            "    ), "
            "    updated_at = NOW() "
            f"WHERE user_id = %s AND snaptrade_account_id = %s"
            f"{where_generation}",
            tuple(params),
        )
        _forget_shell(user_id)
        return True
    except Exception as exc:
        _log.warning("record_snaptrade_holdings_sync failed: %s", exc)
        return False


def record_snaptrade_sync_observation(
    user_id,
    snaptrade_account_id,
    *,
    broker_slug=None,
    holdings_last_successful_sync=None,
    last_sync_at=None,
    ok=True,
):
    """Append ONE row to the append-only ``snaptrade_sync_observations`` log
    per sync run (see CLOSE-BASED REPORTING plan, Phase 3).

    Unlike ``record_snaptrade_holdings_sync`` (which keeps only the latest
    value on ``snaptrade_accounts``), this preserves the FULL history so we
    can measure how late after the 4pm ET close SnapTrade's
    ``holdings_last_successful_sync`` actually advances for each broker, and
    retime the cron precisely. Best-effort: a failure here must never break
    an otherwise-successful sync."""
    try:
        execute(
            "INSERT INTO snaptrade_sync_observations "
            "(user_id, snaptrade_account_id, broker_slug, cron_run_at, "
            " holdings_last_successful_sync, last_sync_at, ok) "
            "VALUES (%s, %s, %s, NOW(), %s, %s, %s)",
            (
                user_id,
                snaptrade_account_id,
                broker_slug,
                holdings_last_successful_sync,
                last_sync_at,
                bool(ok),
            ),
        )
        return True
    except Exception as exc:
        _log.warning("record_snaptrade_sync_observation failed: %s", exc)
        return False


def mark_snaptrade_connection_broken(
    user_id, snaptrade_account_id, *, snapshot_generation=None,
):
    """Flag a SnapTrade account as needing reconnection (broker grant
    revoked, broker side error, etc). Idempotent on the timestamp so
    the banner does not reset on every cron run.

    Returns ``True`` when this call is the NULL -> set *transition* (the
    connection was previously healthy and just broke) so callers can fire
    a one-time "reconnect" email; ``False`` when it was already flagged or
    on error. The email_sends log is the durable "send once" guard; this
    boolean is a cheap early-out for the common already-broken case.
    """
    try:
        where_generation = ""
        params = [user_id, snaptrade_account_id]
        if snapshot_generation is not None:
            where_generation = " AND snapshot_sync_generation = %s"
            params.append(snapshot_generation)
        transitioned = execute_returning(
            "UPDATE snaptrade_accounts "
            "SET connection_broken_at = NOW(), "
            "    updated_at = NOW() "
            "WHERE user_id = %s AND snaptrade_account_id = %s "
            "  AND connection_broken_at IS NULL"
            f"{where_generation} "
            "RETURNING id",
            tuple(params),
        )
        if transitioned:
            try:
                from app.ops_notify import notify_event
                notify_event(
                    "broken",
                    user_id=user_id,
                    account_id=snaptrade_account_id,
                )
            except Exception:
                pass
        _forget_shell(user_id)
        return bool(transitioned)
    except Exception as exc:
        _log.warning("mark_snaptrade_connection_broken failed: %s", exc)
        return False


def clear_snaptrade_connection_broken(
    user_id, snaptrade_account_id, *, snapshot_generation=None,
):
    """Clear connection-break state after reconnect, fix webhook, or sync."""
    try:
        where_generation = ""
        params = [user_id, snaptrade_account_id]
        if snapshot_generation is not None:
            where_generation = " AND snapshot_sync_generation = %s"
            params.append(snapshot_generation)
        execute(
            "UPDATE snaptrade_accounts "
            "SET connection_broken_at = NULL, "
            "    last_sync_error = CASE "
            "        WHEN last_sync_error LIKE 'connection_broken%%' THEN NULL "
            "        ELSE last_sync_error "
            "    END, "
            "    updated_at = NOW() "
            f"WHERE user_id = %s AND snaptrade_account_id = %s"
            f"{where_generation}",
            tuple(params),
        )
        _forget_shell(user_id)
    except Exception as exc:
        _log.warning("clear_snaptrade_connection_broken failed: %s", exc)


def get_expired_snaptrade_accounts(user_id):
    """Rows with ``connection_broken_at`` set — drives the SnapTrade
    "Reconnect" banner. Shape mirrors ``get_expired_schwab_connections``
    so banner code can render both lists with the same template.
    """
    if user_id is None:
        return []
    try:
        return fetch_all(
            "SELECT snaptrade_account_id, broker_slug, account_name, display_nickname, "
            "connection_broken_at "
            "FROM snaptrade_accounts "
            "WHERE user_id = %s AND connection_broken_at IS NOT NULL "
            "ORDER BY created_at",
            (user_id,),
        )
    except Exception as exc:
        _log.warning("get_expired_snaptrade_accounts failed: %s", exc)
        return []


def remove_snaptrade_account(user_id, snaptrade_account_id):
    """Disconnect one SnapTrade-managed account. The Postgres user's
    SnapTrade userId/userSecret in ``snaptrade_connections`` is
    preserved so they can re-add accounts without re-registering."""
    execute(
        "DELETE FROM snaptrade_accounts WHERE user_id = %s AND snaptrade_account_id = %s",
        (user_id, snaptrade_account_id),
    )
    _forget_shell(user_id)


def list_all_snaptrade_accounts():
    """Iterate every (user_id, snaptrade_account_id) pair across all
    users. Used by the cron CLI (``app.snaptrade_sync_cli``) — same
    pattern as ``get_all_schwab_connections`` for the Schwab cron.
    Returns the same column set as ``get_snaptrade_accounts`` plus
    ``user_id`` so the CLI knows whose secret to fetch."""
    return fetch_all(
        "SELECT user_id, id, snaptrade_account_id, tenant_id, "
        "institution_account_id, broker_slug, "
        "account_number_masked, account_name, display_nickname, "
        "first_sync_completed, last_sync_error, connection_broken_at, created_at "
        "FROM snaptrade_accounts ORDER BY user_id, created_at",
    )


def list_broken_snaptrade_connections():
    """Every SnapTrade account whose ``connection_broken_at`` is set, joined
    to its owner's email/username/unsubscribe token. Drives the recurring
    "still disconnected" reminder cron (``connection_reminder`` in
    ``app/email_digests_cli.py``). Postgres-only — no BigQuery needed.

    Excludes the demo user and rows with no deliverable email. Transactional
    (account-health), so NOT gated by a lifecycle opt-out column."""
    try:
        return fetch_all(
            "SELECT u.id AS user_id, u.username, u.email, "
            "p.email_unsubscribe_token, "
            "a.snaptrade_account_id, a.broker_slug, a.account_name, "
            "a.display_nickname, a.connection_broken_at "
            "FROM snaptrade_accounts a "
            "JOIN users u ON u.id = a.user_id "
            "LEFT JOIN user_profiles p ON p.user_id = u.id "
            "WHERE a.connection_broken_at IS NOT NULL "
            "AND u.email IS NOT NULL AND length(trim(u.email)) > 0 "
            "AND lower(u.username) <> 'demo' "
            "ORDER BY u.id, a.created_at",
        )
    except Exception as exc:
        _log.warning("list_broken_snaptrade_connections failed: %s", exc)
        return []


def get_snaptrade_account_nicknames(user_id):
    """``{account_name: display_label}`` for SnapTrade accounts. Mirrors
    ``get_account_nicknames`` (Schwab) so the request-scoped label
    filter can union the two."""
    if user_id is None:
        return {}
    try:
        rows = fetch_all(
            "SELECT account_name, display_nickname "
            "FROM snaptrade_accounts WHERE user_id = %s",
            (user_id,),
        )
    except Exception as exc:
        _log.warning("get_snaptrade_account_nicknames failed: %s", exc)
        return {}
    # COLLISION GUARD: account_name is NOT unique — SnapTrade returns the
    # generic "{Broker} Account" for several physical accounts (one user had
    # 5 "Schwab Account" rows with 5 different nicknames). A plain
    # {name: nick} dict would keep an arbitrary winner and every surface
    # rendering the raw warehouse label would show the WRONG nickname for
    # 4 of the 5 accounts. When a name maps to more than one distinct
    # nickname, the mapping is ambiguous — drop it and let the raw label
    # pass through. Tenant-addressed surfaces use _tenant_label_map_for_user
    # (keyed by tenant_id) and are unaffected.
    out = {}
    ambiguous = set()
    for r in rows:
        name = (r.get("account_name") or "").strip()
        if not name:
            continue
        nick = (r.get("display_nickname") or "").strip() or name
        if name in out and out[name] != nick:
            ambiguous.add(name)
        else:
            out[name] = nick
    for name in ambiguous:
        out.pop(name, None)
    return out


# ------------------------------------------------------------------
# Profiles (Postgres app tables)
# ------------------------------------------------------------------

_PROFILE_COLUMNS = (
    "user_id, display_name, headline, bio, accent, timezone, week_starts_monday, "
    "default_route, digest_email, weekly_preview_email, product_update_email, "
    "email_unsubscribe_token, compact_tables, privacy_mode, show_account_names_on_published, "
    "profile_visibility, created_at, updated_at"
)


def _default_profile_row(user_id):
    """Safe defaults when user_profiles is missing or unreadable (e.g. prod before migration)."""
    return {
        "user_id": user_id,
        "display_name": None,
        "headline": None,
        "bio": None,
        "accent": "violet",
        "timezone": "America/New_York",
        "week_starts_monday": True,
        "default_route": "weekly_review",
        "digest_email": False,
        "weekly_preview_email": False,
        "product_update_email": True,
        "email_unsubscribe_token": None,
        "compact_tables": False,
        "privacy_mode": False,
        "show_account_names_on_published": False,
        "profile_visibility": "private",
        "created_at": None,
        "updated_at": None,
    }


def ensure_user_profile(user_id):
    """Create a default profile row if missing."""
    try:
        execute(
            """INSERT INTO user_profiles (user_id) VALUES (%s)
               ON CONFLICT (user_id) DO NOTHING""",
            (user_id,),
        )
    except Exception as exc:
        _log.warning(
            "ensure_user_profile failed (table missing or permissions? deploy init_db / migrations): %s",
            exc,
        )


def get_user_profile(user_id):
    """
    Return profile row dict. Never raises: if user_profiles is missing on a
    stale database, returns defaults so login and Weekly Review still work.
    """
    if _is_ephemeral_demo_user(user_id):
        return _default_profile_row(user_id)

    def _load():
        try:
            ensure_user_profile(user_id)
            row = fetch_one(
                f"SELECT {_PROFILE_COLUMNS} FROM user_profiles WHERE user_id = %s",
                (user_id,),
            )
            if row:
                return row
        except Exception as exc:
            _log.warning("get_user_profile failed (using defaults): %s", exc)
        return _default_profile_row(user_id)

    return _shell_load(user_id, "profile", _load)


def _screen_mask_write_allowed(user_id) -> bool:
    """The signed-in admin may set their own ``privacy_mode`` only."""
    try:
        from flask import has_request_context
        from flask_login import current_user

        if not has_request_context():
            return False
        if not getattr(current_user, "is_authenticated", False):
            return False
        if not is_admin(getattr(current_user, "username", None)):
            return False
        return int(current_user.id) == int(user_id)
    except Exception:
        return False


def update_user_profile(user_id, **fields):
    """
    Whitelisted profile updates. Unknown keys are ignored.
    profile_visibility: private | followers | public
    Returns True if a write ran, False if nothing to do or DB error.
    """
    allowed = {
        "display_name",
        "headline",
        "bio",
        "accent",
        "timezone",
        "week_starts_monday",
        "default_route",
        "digest_email",
        "weekly_preview_email",
        "product_update_email",
        "compact_tables",
        "privacy_mode",
        "show_account_names_on_published",
        "profile_visibility",
    }
    # Screen-mask writes are admin-only. A profile save, or any other
    # caller, cannot set the column unless the signed-in admin is
    # updating their own row. Private-from-admins is a different table.
    if "privacy_mode" in fields and not _screen_mask_write_allowed(user_id):
        fields.pop("privacy_mode", None)
    sets = []
    values = []
    for key, val in fields.items():
        if key not in allowed:
            continue
        sets.append(f"{key} = %s")
        values.append(val)
    if not sets:
        return True
    sets.append("updated_at = NOW()")
    values.append(user_id)
    try:
        ensure_user_profile(user_id)
        execute(f"UPDATE user_profiles SET {', '.join(sets)} WHERE user_id = %s", tuple(values))
        _forget_shell(user_id)
        return True
    except Exception as exc:
        _log.warning("update_user_profile failed: %s", exc)
        return False


# ------------------------------------------------------------------
# Email: idempotency log, opt-in recipients, unsubscribe tokens
#
# Email kinds (the ``kind`` column on email_sends and the opt-in column
# that gates each lifecycle send):
#   connection_dropped  → transactional (no opt-out)
#   weekly_summary      → user_profiles.digest_email
#   weekly_preview      → user_profiles.weekly_preview_email
#   reengagement        → user_profiles.product_update_email
# ------------------------------------------------------------------

# Maps a lifecycle email kind to the user_profiles boolean that gates it.
_EMAIL_OPT_IN_COLUMN = {
    "weekly_summary": "digest_email",
    "weekly_preview": "weekly_preview_email",
    "reengagement": "product_update_email",
}


def record_email_send(kind, dedupe_key, *, user_id=None, to_email=None):
    """Append-once log row. Returns ``True`` if THIS call inserted the row
    (caller should send the email) and ``False`` if a row for
    ``(kind, dedupe_key)`` already existed (skip — already sent) or on a
    DB error (skip — never risk spamming on a broken log).

    The dedupe_key should encode whatever makes the send unique: e.g.
    ``"<snaptrade_account_id>:<broken_at_iso>"`` for a reconnect notice or
    ``"<account>:<week_start>"`` for a weekly digest.
    """
    try:
        row = execute_returning(
            "INSERT INTO email_sends (user_id, kind, dedupe_key, to_email) "
            "VALUES (%s, %s, %s, %s) "
            "ON CONFLICT (kind, dedupe_key) DO NOTHING "
            "RETURNING id",
            (user_id, kind, dedupe_key, to_email),
        )
        return row is not None
    except Exception as exc:
        _log.warning("record_email_send(%s) failed: %s", kind, exc)
        return False


# Higher number = stronger block. A later weaker event must not downgrade a
# stronger one (a complaint after a hard bounce keeps the hard bounce).
_SUPPRESSION_SEVERITY = {"complaint": 1, "manual": 2, "invalid": 3, "hard_bounce": 3}


def _normalize_email(email):
    return (email or "").strip().lower()


def add_email_suppression(email, reason, *, detail=None):
    """Add/refresh a suppression row. ``reason`` is one of complaint,
    manual, invalid, hard_bounce. Never downgrades a stronger existing
    block. Returns True on success."""
    em = _normalize_email(email)
    if not em:
        return False
    reason = (reason or "manual").strip().lower()
    try:
        existing = fetch_one("SELECT reason FROM email_suppressions WHERE email = %s", (em,))
        if existing:
            old = (existing.get("reason") or "").lower()
            if _SUPPRESSION_SEVERITY.get(reason, 0) < _SUPPRESSION_SEVERITY.get(old, 0):
                execute("UPDATE email_suppressions SET updated_at = NOW() WHERE email = %s", (em,))
                return True
        execute(
            "INSERT INTO email_suppressions (email, reason, detail) VALUES (%s, %s, %s) "
            "ON CONFLICT (email) DO UPDATE SET reason = EXCLUDED.reason, "
            "detail = EXCLUDED.detail, updated_at = NOW()",
            (em, reason, detail),
        )
        return True
    except Exception as exc:
        _log.warning("add_email_suppression failed: %s", exc)
        return False


def get_email_suppression(email):
    """Return the suppression reason for an address, or None if not
    suppressed. Cheap enough to call before every send."""
    em = _normalize_email(email)
    if not em:
        return None
    try:
        row = fetch_one("SELECT reason FROM email_suppressions WHERE email = %s", (em,))
        return (row or {}).get("reason")
    except Exception as exc:
        _log.warning("get_email_suppression failed: %s", exc)
        return None


def remove_email_suppression(email):
    """Remove a suppression (e.g. operator re-enabling a fixed address)."""
    em = _normalize_email(email)
    if not em:
        return False
    try:
        execute("DELETE FROM email_suppressions WHERE email = %s", (em,))
        return True
    except Exception as exc:
        _log.warning("remove_email_suppression failed: %s", exc)
        return False


def get_or_create_email_unsubscribe_token(user_id):
    """Return the user's stable one-click unsubscribe token, minting one
    on first use. Used to build the List-Unsubscribe link for lifecycle
    email. Returns None on error (caller can still send without a footer
    link, but should prefer to skip)."""
    if user_id is None:
        return None
    try:
        ensure_user_profile(user_id)
        row = fetch_one(
            "SELECT email_unsubscribe_token FROM user_profiles WHERE user_id = %s",
            (user_id,),
        )
        existing = (row or {}).get("email_unsubscribe_token")
        if existing:
            return existing
        token = secrets.token_urlsafe(32)
        execute(
            "UPDATE user_profiles SET email_unsubscribe_token = %s, updated_at = NOW() "
            "WHERE user_id = %s AND email_unsubscribe_token IS NULL",
            (token, user_id),
        )
        # Re-read in case a concurrent request won the race.
        row = fetch_one(
            "SELECT email_unsubscribe_token FROM user_profiles WHERE user_id = %s",
            (user_id,),
        )
        return (row or {}).get("email_unsubscribe_token") or token
    except Exception as exc:
        _log.warning("get_or_create_email_unsubscribe_token failed: %s", exc)
        return None


def unsubscribe_user_by_token(token):
    """One-click unsubscribe from ALL lifecycle email. Idempotent. Returns
    the username on success (for a friendly confirmation page) or None if
    the token doesn't match anyone."""
    if not token:
        return None
    try:
        row = execute_returning(
            "UPDATE user_profiles SET digest_email = FALSE, "
            "weekly_preview_email = FALSE, product_update_email = FALSE, "
            "updated_at = NOW() WHERE email_unsubscribe_token = %s "
            "RETURNING user_id",
            (token,),
        )
        if not row:
            return None
        uid = row.get("user_id")
        urow = fetch_one("SELECT username FROM users WHERE id = %s", (uid,))
        return (urow or {}).get("username") or "your account"
    except Exception as exc:
        _log.warning("unsubscribe_user_by_token failed: %s", exc)
        return None


def list_email_recipients_for_kind(kind):
    """Users opted into a lifecycle email ``kind`` who have a deliverable
    address. Returns dicts with: user_id, username, email,
    email_unsubscribe_token, timezone.

    Excludes the shared demo account. Raises on an unknown kind so a typo
    in a cron never silently blasts everyone.
    """
    col = _EMAIL_OPT_IN_COLUMN.get(kind)
    if col is None:
        raise ValueError(f"Unknown lifecycle email kind: {kind!r}")
    rows = fetch_all(
        f"SELECT u.id AS user_id, u.username, u.email, "
        f"p.email_unsubscribe_token, p.timezone "
        f"FROM users u JOIN user_profiles p ON p.user_id = u.id "
        f"WHERE p.{col} = TRUE "
        f"AND u.email IS NOT NULL AND length(trim(u.email)) > 0 "
        f"AND lower(u.username) <> 'demo' "
        f"ORDER BY u.id",
    )
    return rows or []


def list_dormant_email_recipients(min_days_away, max_days_away):
    """Users who last opened the app between ``min_days_away`` and
    ``max_days_away`` days ago (a window, so a daily cron doesn't re-nudge
    the same person every day) and are opted into product-update email.

    Uses the later of ``usage_events`` (any authenticated page) and
    ``user_review_visits.last_visit_at`` (Today catch-up stamp) as the
    activity signal. Returns the same shape as
    ``list_email_recipients_for_kind`` plus ``days_away``.
    """
    rows = fetch_all(
        "SELECT u.id AS user_id, u.username, u.email, "
        "p.email_unsubscribe_token, p.timezone, "
        "COALESCE(e.last_event_at, v.last_visit_at) AS last_visit_at, "
        "EXTRACT(DAY FROM (NOW() - COALESCE(e.last_event_at, v.last_visit_at)))::int AS days_away "
        "FROM users u "
        "JOIN user_profiles p ON p.user_id = u.id "
        "LEFT JOIN user_review_visits v ON v.user_id = u.id "
        "LEFT JOIN ("
        "  SELECT user_id, MAX(created_at) AS last_event_at "
        "  FROM usage_events GROUP BY user_id"
        ") e ON e.user_id = u.id "
        "WHERE p.product_update_email = TRUE "
        "AND u.email IS NOT NULL AND length(trim(u.email)) > 0 "
        "AND lower(u.username) <> 'demo' "
        "AND COALESCE(e.last_event_at, v.last_visit_at) IS NOT NULL "
        "AND COALESCE(e.last_event_at, v.last_visit_at) <= NOW() - (%s || ' days')::interval "
        "AND COALESCE(e.last_event_at, v.last_visit_at) >  NOW() - (%s || ' days')::interval "
        "ORDER BY u.id",
        (int(min_days_away), int(max_days_away)),
    )
    return rows or []


# ------------------------------------------------------------------
# Review visit anchors  ("Since you last looked" on /today)
#
# We track two timestamps per user:
#   prev_visit_at  → the visit BEFORE the current one (the one we diff against)
#   last_visit_at  → the most recent Today visit (becomes prev on the next
#                    "real" visit)
#
# A "real" visit is one separated from last_visit_at by at least
# REVIEW_VISIT_PROMOTE_GAP — otherwise rapid reloads would clobber the prev
# anchor and make the diff strip useless. Overview does not stamp this
# table: home redirects there, and bumping on Overview would zero the
# gap before Today loads.
# ------------------------------------------------------------------
from datetime import timedelta as _timedelta

REVIEW_VISIT_PROMOTE_GAP = _timedelta(minutes=30)


def get_review_visit(user_id):
    """Return {'last_visit_at': dt, 'prev_visit_at': dt} or None if never visited."""
    if _is_ephemeral_demo_user(user_id):
        return None
    try:
        row = fetch_one(
            "SELECT last_visit_at, prev_visit_at FROM user_review_visits WHERE user_id = %s",
            (user_id,),
        )
        return row
    except Exception as exc:
        _log.warning("get_review_visit failed: %s", exc)
        return None


def bump_review_visit(user_id, now):
    """
    Record a Today-page visit. Debounced: if the prior last_visit_at is
    within REVIEW_VISIT_PROMOTE_GAP, last_visit_at is NOT moved — that way a
    burst of reloads doesn't reset the "since you last looked" anchor and
    flatten the diff to nothing.

    On a non-debounced visit, prior last_visit_at is rotated to prev_visit_at.

    Returns the row state BEFORE the bump, so the route can use
    prior['last_visit_at'] as the anchor to diff against.
    """
    if _is_ephemeral_demo_user(user_id):
        return None
    prior = get_review_visit(user_id)
    try:
        if prior is None:
            execute(
                "INSERT INTO user_review_visits (user_id, last_visit_at, prev_visit_at) "
                "VALUES (%s, %s, NULL) "
                "ON CONFLICT (user_id) DO UPDATE SET last_visit_at = EXCLUDED.last_visit_at",
                (user_id, now),
            )
        else:
            last = prior.get("last_visit_at")
            if last is None or (now - last) >= REVIEW_VISIT_PROMOTE_GAP:
                execute(
                    "UPDATE user_review_visits "
                    "SET prev_visit_at = last_visit_at, last_visit_at = %s "
                    "WHERE user_id = %s",
                    (now, user_id),
                )
            # else: debounced reload, leave last_visit_at alone
    except Exception as exc:
        _log.warning("bump_review_visit failed: %s", exc)
    return prior


# ──────────────────────────────────────────────────────────────────────────
# Position leg tags — user-defined labels on a position leg (chapter of
# trading activity). Freeform, reusable, multiple per leg. Isolation is
# ALWAYS on user_id; the leg is anchored on (tenant_id, symbol, leg_open_date)
# and matched back to a current leg by date-containment downstream. See the
# CREATE TABLE comment in init_db().
# ──────────────────────────────────────────────────────────────────────────

# Cap tag length so a runaway paste can't bloat the row / UI.
_MAX_LEG_TAG_LEN = 40


def _normalize_leg_tag(tag):
    """Trim, collapse internal whitespace, lowercase, and length-cap a tag so
    "EF" / "ef" / " ef " dedupe to one label. Returns "" for empty input."""
    if tag is None:
        return ""
    cleaned = " ".join(str(tag).split()).lower()
    return cleaned[:_MAX_LEG_TAG_LEN]


def add_position_leg_tag(user_id, tenant_id, symbol, leg_open_date, tag):
    """Attach a tag to a leg. Idempotent (ON CONFLICT DO NOTHING). Returns the
    normalized tag on success, or None if the input was empty/invalid."""
    norm = _normalize_leg_tag(tag)
    uid = _postgres_user_id(user_id)
    if uid is None or not tenant_id or not symbol or not leg_open_date or not norm:
        return None
    try:
        execute(
            """INSERT INTO position_leg_tags
               (user_id, tenant_id, symbol, leg_open_date, tag)
               VALUES (%s, %s, %s, %s, %s)
               ON CONFLICT (user_id, tenant_id, symbol, leg_open_date, tag)
               DO NOTHING""",
            (uid, str(tenant_id), str(symbol).strip().upper(),
             str(leg_open_date)[:10], norm),
        )
        return norm
    except Exception as exc:
        _log.warning("add_position_leg_tag failed: %s", exc)
        return None


def remove_position_leg_tag(user_id, tenant_id, symbol, leg_open_date, tag):
    """Remove one tag from one leg. Scoped by user_id so a user can only touch
    their own tags."""
    norm = _normalize_leg_tag(tag)
    uid = _postgres_user_id(user_id)
    if uid is None or not norm:
        return False
    try:
        execute(
            """DELETE FROM position_leg_tags
               WHERE user_id = %s AND tenant_id = %s AND symbol = %s
                 AND leg_open_date = %s AND tag = %s""",
            (uid, str(tenant_id), str(symbol).strip().upper(),
             str(leg_open_date)[:10], norm),
        )
        return True
    except Exception as exc:
        _log.warning("remove_position_leg_tag failed: %s", exc)
        return False


def get_leg_tags_for_symbol(user_id, symbol, tenant_ids=None):
    """Tag rows for one symbol (Position Detail page). Optionally restrict to a
    set of tenant_ids (the in-scope accounts). Returns list of dict rows with
    tenant_id, leg_open_date, tag."""
    uid = _postgres_user_id(user_id)
    if uid is None or not symbol:
        return []
    params = [uid, str(symbol).strip().upper()]
    sql = (
        "SELECT tenant_id, leg_open_date, tag "
        "FROM position_leg_tags WHERE user_id = %s AND symbol = %s"
    )
    if tenant_ids is not None:
        ids = [str(t) for t in tenant_ids if t]
        if not ids:
            return []
        sql += " AND tenant_id = ANY(%s)"
        params.append(ids)
    sql += " ORDER BY leg_open_date, tag"
    try:
        return fetch_all(sql, tuple(params))
    except Exception as exc:
        _log.warning("get_leg_tags_for_symbol failed: %s", exc)
        return []


def get_all_leg_tags_for_user(user_id, tenant_ids=None):
    """All of a user's leg tag rows (for reporting joins). Optionally restrict
    to a set of tenant_ids."""
    uid = _postgres_user_id(user_id)
    if uid is None:
        return []
    params = [uid]
    sql = (
        "SELECT tenant_id, symbol, leg_open_date, tag "
        "FROM position_leg_tags WHERE user_id = %s"
    )
    if tenant_ids is not None:
        ids = [str(t) for t in tenant_ids if t]
        if not ids:
            return []
        sql += " AND tenant_id = ANY(%s)"
        params.append(ids)
    sql += " ORDER BY symbol, leg_open_date, tag"
    try:
        return fetch_all(sql, tuple(params))
    except Exception as exc:
        _log.warning("get_all_leg_tags_for_user failed: %s", exc)
        return []


def get_distinct_tags_for_user(user_id):
    """Sorted distinct tag labels for a user (autocomplete + filter dropdown)."""
    uid = _postgres_user_id(user_id)
    if uid is None:
        return []
    try:
        rows = fetch_all(
            "SELECT DISTINCT tag FROM position_leg_tags WHERE user_id = %s "
            "ORDER BY tag",
            (uid,),
        )
        return [r["tag"] for r in rows]
    except Exception as exc:
        _log.warning("get_distinct_tags_for_user failed: %s", exc)
        return []


# ------------------------------------------------------------------
# Admin / bootstrap helpers
# ------------------------------------------------------------------

def is_admin(username):
    """Check if a username is in the ADMIN_USERS environment variable.

    ``demo`` is never an admin. The public demo used to sign every visitor
    in as that username, and admin is decided by username alone — listing
    ``demo`` in ``ADMIN_USERS`` would have made those sessions operators.
    """
    if not username or username.lower() == "demo":
        return False
    admin_env = os.environ.get("ADMIN_USERS", "")
    if not admin_env:
        return False
    admins = {u.strip().lower() for u in admin_env.split(",") if u.strip()}
    return username.lower() in admins


def seed_users_from_env():
    """
    Auto-create users from the HAPPYTRADER_USERS environment variable.

    Format:  username:password,username2:password2

    Existing users are skipped (not overwritten). Intended only for bootstrap;
    once you have real persistence, prefer the ``flask create-user`` CLI and
    remove HAPPYTRADER_USERS so plaintext passwords don't sit in env vars.
    """
    users_env = os.environ.get("HAPPYTRADER_USERS", "")
    if not users_env:
        return

    for entry in users_env.split(","):
        entry = entry.strip()
        if ":" not in entry:
            continue
        username, password = entry.split(":", 1)
        username = username.strip()
        password = password.strip()
        if not username or not password:
            continue
        if User.get_by_username(username) is None:
            User.create(username, password)


DEMO_ACCOUNT = "Demo Account"


def _unusable_demo_password() -> str:
    """A secret that is hashed and then discarded. Nobody can type it."""
    return secrets.token_urlsafe(48)


def _is_dedicated_demo_row(user) -> bool:
    """The public demo account, not a person who registered as ``demo``.

    Dedicated when the username is ``demo`` and the row has no email
    (this function creates it that way; signup always stores one), or
    when this user owns tenant ``demo:demo-account``.
    """
    if user is None or (getattr(user, "username", "") or "").lower() != "demo":
        return False
    if not (getattr(user, "email", None) or "").strip():
        return True
    tenant = get_broker_tenant(build_tenant_id(DEMO_BROKER_SLUG, "demo-account"))
    if not tenant or tenant.get("user_id") is None:
        return False
    try:
        return int(tenant["user_id"]) == int(user.id)
    except (TypeError, ValueError):
        return False


def ensure_demo_user():
    """
    Create the demo user and link to the Demo Account if not already set up.

    There is no demo password. On create, and on every startup when the
    existing row is the dedicated demo account, the stored hash is a
    fresh random secret that is never shown. Password login for this
    username is refused in the login route either way.
    """
    demo = User.get_by_username("demo")
    if demo is None:
        User.create("demo", _unusable_demo_password())
        demo = User.get_by_username("demo")
    elif _is_dedicated_demo_row(demo):
        User.update_password(demo.id, _unusable_demo_password())
        demo = User.get_by_username("demo")
    if demo:
        remove_account_for_user(demo.id, "Testing Account")  # migrate from old demo setup
        # Sharing labels across users is allowed (see
        # docs/USER_ID_TENANCY.md), so this just upserts.
        add_account_for_user(demo.id, DEMO_ACCOUNT)
        # v2 tenancy: every warehouse read is scoped by broker_tenants
        # tenant_ids (_tenants_for_scope), and tenant-less users bounce to
        # /get-started. The legacy user_accounts row above satisfies
        # neither, so without this tenant the public demo renders an
        # EMPTY product (the worst possible landing-page CTA). The demo's
        # warehouse rows are stamped tenant_id='demo:demo-account' in the
        # raw seed tables to match (one-time backfill, Aug 2026).
        get_or_create_broker_tenant(demo.id, "demo", "demo-account", DEMO_ACCOUNT)
        ensure_user_profile(demo.id)
        _ensure_demo_insight(demo.id)
        _seed_demo_mirror_scores(demo.id)


def _ensure_demo_insight(demo_user_id):
    """Do not seed a static AI write-up.

    The public demo used to insert one essay on first boot and then refuse
    to replace it (``get_insight_for_user`` short-circuit + demo writes
    blocked). That row described a different book and stayed dated the day
    it was inserted. ``/insights`` now composes the analysis from the demo
    account's current positions on each view (``app.demo_analysis``).
    """
    return None


def _seed_demo_mirror_scores(demo_user_id):
    """Seed demo user with many weeks of Mirror Score history (improving trend)."""
    if get_mirror_score_history(demo_user_id, limit=1):
        return  # already has scores
    from datetime import datetime, timedelta
    start = datetime(2024, 6, 3).date()
    weeks = []
    for i in range(24):
        week_start = start + timedelta(weeks=i)
        weeks.append(week_start.strftime("%Y-%m-%d"))
    # Scores improve over time: 62 -> 88
    for i, ws in enumerate(weeks):
        t = i / max(len(weeks) - 1, 1)
        mirror = round(62 + 26 * t + (i % 3) * 0.5, 1)
        discipline = round(60 + 25 * t, 1)
        intent_ = round(65 + 20 * t, 1)
        risk_ = round(64 + 22 * t, 1)
        consistency_ = round(58 + 28 * t, 1)
        level = "High" if mirror >= 80 else "Medium" if mirror >= 70 else "Building"
        sentence = (
            "Strong alignment with plan; sizing and execution consistent."
            if mirror >= 78 else
            "Good week; keep tracking and sizing positions."
        )
        save_mirror_score(
            demo_user_id, ws,
            discipline, intent_, risk_, consistency_, mirror,
            level, sentence,
        )


# ------------------------------------------------------------------
# Password reset tokens (self-serve recovery)
# ------------------------------------------------------------------
#
# Flow:
# 1. /forgot-password POST → mint a token (raw 32-byte URL-safe string).
#    Email it as ?token=<raw>; persist only sha256(raw). A DB leak does
#    not let an attacker forge reset URLs.
# 2. User clicks /reset-password/<raw> → look up by sha256(raw); validate
#    not used and not expired (1-hour default).
# 3. POST sets the new password and marks token used. Token is
#    single-use; revisiting the same link returns "expired".
#
# Rate limits live on the routes (auth.py).

import hashlib as _hashlib
import secrets as _secrets
from datetime import datetime as _dt, timedelta as _td, timezone as _tz


PASSWORD_RESET_TOKEN_TTL = _td(hours=1)


def _hash_reset_token(raw_token: str) -> str:
    """sha256 hex of the URL-safe raw token. Stored in DB."""
    return _hashlib.sha256(raw_token.encode("utf-8")).hexdigest()


def mint_password_reset_token(user_id: int, requester_ip: str | None = None) -> str:
    """Create a single-use reset token and return the raw value to email
    to the user. Existing unused tokens for the same user are invalidated
    so an old email link can't override the most recent request.

    The shared ``demo`` account cannot request a reset. Callers should
    catch this and show the same response they show for an unknown email.
    """
    owner = fetch_one(
        "SELECT username FROM users WHERE id = %s",
        (user_id,),
    )
    if owner and (owner.get("username") or "").lower() == "demo":
        raise ValueError("password reset is not available for the demo account")
    raw = _secrets.token_urlsafe(32)
    token_hash = _hash_reset_token(raw)
    expires_at = _dt.now(_tz.utc) + PASSWORD_RESET_TOKEN_TTL
    with get_conn() as conn:
        with conn.cursor() as cur:
            # Revoke any older live tokens for this user. The path uses
            # the partial index idx_password_reset_user_active.
            cur.execute(
                "UPDATE password_reset_tokens SET used_at = NOW() "
                "WHERE user_id = %s AND used_at IS NULL",
                (user_id,),
            )
            cur.execute(
                """INSERT INTO password_reset_tokens
                   (user_id, token_hash, expires_at, requester_ip)
                   VALUES (%s, %s, %s, %s)""",
                (user_id, token_hash, expires_at, requester_ip),
            )
    return raw


def consume_password_reset_token(raw_token: str) -> int | None:
    """Validate and atomically consume a token. Returns the owning
    user_id on success, or None if the token is unknown, expired, or
    already used. Single transaction so two clients with the same link
    can't both succeed."""
    if not raw_token:
        return None
    token_hash = _hash_reset_token(raw_token)
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """SELECT id, user_id, expires_at, used_at
                   FROM password_reset_tokens
                   WHERE token_hash = %s
                   FOR UPDATE""",
                (token_hash,),
            )
            row = cur.fetchone()
            if not row:
                return None
            if row["used_at"] is not None:
                return None
            expires_at = row["expires_at"]
            now = _dt.now(_tz.utc)
            # psycopg may give a naive or aware datetime; compare as aware.
            if expires_at.tzinfo is None:
                expires_at = expires_at.replace(tzinfo=_tz.utc)
            if now > expires_at:
                return None
            cur.execute(
                "UPDATE password_reset_tokens SET used_at = NOW() WHERE id = %s",
                (row["id"],),
            )
            return int(row["user_id"])


# ------------------------------------------------------------------
# Email verification (single-use token; mirrors password reset)
# ------------------------------------------------------------------

EMAIL_VERIFICATION_TOKEN_TTL = _td(days=7)


def mint_email_verification_token(user_id: int) -> str:
    """Create a single-use email-verification token, returning the raw
    value to email. Invalidates older unused tokens for the user."""
    raw = _secrets.token_urlsafe(32)
    token_hash = _hash_reset_token(raw)
    expires_at = _dt.now(_tz.utc) + EMAIL_VERIFICATION_TOKEN_TTL
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE email_verification_tokens SET used_at = NOW() "
                "WHERE user_id = %s AND used_at IS NULL",
                (user_id,),
            )
            cur.execute(
                """INSERT INTO email_verification_tokens
                   (user_id, token_hash, expires_at)
                   VALUES (%s, %s, %s)""",
                (user_id, token_hash, expires_at),
            )
    return raw


def consume_email_verification_token(raw_token: str) -> int | None:
    """Validate + consume a verification token and stamp the user's
    ``email_verified_at``. Returns the user_id on success, else None.
    Single transaction so concurrent clicks can't double-process."""
    if not raw_token:
        return None
    token_hash = _hash_reset_token(raw_token)
    verified_id = None
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """SELECT id, user_id, expires_at, used_at
                   FROM email_verification_tokens
                   WHERE token_hash = %s
                   FOR UPDATE""",
                (token_hash,),
            )
            row = cur.fetchone()
            if not row or row["used_at"] is not None:
                return None
            expires_at = row["expires_at"]
            now = _dt.now(_tz.utc)
            if expires_at.tzinfo is None:
                expires_at = expires_at.replace(tzinfo=_tz.utc)
            if now > expires_at:
                return None
            cur.execute(
                "UPDATE email_verification_tokens SET used_at = NOW() WHERE id = %s",
                (row["id"],),
            )
            cur.execute(
                "UPDATE users SET email_verified_at = COALESCE(email_verified_at, NOW()) "
                "WHERE id = %s",
                (row["user_id"],),
            )
            verified_id = int(row["user_id"])
    if verified_id is not None:
        _forget_shell(verified_id)
    return verified_id


def mark_email_verified(user_id: int) -> None:
    """Force-mark a user's email verified (admin / CLI use)."""
    try:
        execute(
            "UPDATE users SET email_verified_at = COALESCE(email_verified_at, NOW()) "
            "WHERE id = %s",
            (user_id,),
        )
        _forget_shell(user_id)
    except Exception as exc:
        _log.warning("mark_email_verified failed: %s", exc)


def email_needs_verification(user_id: int) -> bool:
    """True when the user has an email on file that hasn't been confirmed.
    Drives the 'please verify your email' banner + the resend route. Never
    raises (returns False) so a stale DB can't break page render."""
    if user_id is None:
        return False

    def _load():
        try:
            row = fetch_one(
                "SELECT email, email_verified_at FROM users WHERE id = %s",
                (user_id,),
            )
        except Exception as exc:
            _log.warning("email_needs_verification failed: %s", exc)
            return False
        if not row:
            return False
        has_email = bool((row.get("email") or "").strip())
        return has_email and row.get("email_verified_at") is None

    return _shell_load(user_id, "email_unverified", _load)


# ------------------------------------------------------------------
# Feedback inbox (footer Send-Feedback button)
# ------------------------------------------------------------------


_MAX_FEEDBACK_LEN = 4000


def save_feedback(
    *,
    user_id: int | None,
    username: str | None,
    body: str,
    page_path: str | None,
    user_agent: str | None,
    ip_address: str | None,
) -> int | None:
    """Persist a feedback message. Returns the new row id, or None on
    failure (DB unavailable, body empty, etc.). The body is truncated to
    4 KB so a runaway form post can't blow up the table."""
    clean_body = (body or "").strip()
    if not clean_body:
        return None
    if len(clean_body) > _MAX_FEEDBACK_LEN:
        clean_body = clean_body[:_MAX_FEEDBACK_LEN]
    try:
        row = execute_returning(
            """INSERT INTO feedback
               (user_id, username, body, page_path, user_agent, ip_address)
               VALUES (%s, %s, %s, %s, %s, %s)
               RETURNING id""",
            (
                user_id,
                (username or None),
                clean_body,
                (page_path or None),
                (user_agent or None),
                (ip_address or None),
            ),
        )
        return int(row["id"]) if row else None
    except Exception as exc:
        _log.warning("save_feedback failed: %s", exc)
        return None


def list_feedback(*, only_unresolved: bool = False, limit: int = 100) -> list[dict]:
    """Newest-first list for /admin/feedback."""
    where = "WHERE resolved_at IS NULL " if only_unresolved else ""
    try:
        return fetch_all(
            f"""SELECT id, user_id, username, body, page_path, user_agent,
                       ip_address, created_at, resolved_at
                FROM feedback
                {where}
                ORDER BY created_at DESC
                LIMIT %s""",
            (limit,),
        )
    except Exception as exc:
        _log.warning("list_feedback failed: %s", exc)
        return []


def mark_feedback_resolved(feedback_id: int, resolved: bool = True) -> bool:
    """Toggle resolved_at on a single row. Returns True on success."""
    try:
        if resolved:
            execute(
                "UPDATE feedback SET resolved_at = NOW() WHERE id = %s",
                (feedback_id,),
            )
        else:
            execute(
                "UPDATE feedback SET resolved_at = NULL WHERE id = %s",
                (feedback_id,),
            )
        return True
    except Exception as exc:
        _log.warning("mark_feedback_resolved failed: %s", exc)
        return False


# ------------------------------------------------------------------
# Onboarding survey (multi-section wizard during first sync wait)
# ------------------------------------------------------------------
#
# Captured during the first SnapTrade sync on /sync/processing as a
# multi-section wizard (~10 questions, a few minutes — matches the
# dbt build window). Storage is a single JSONB blob per user so the form
# can grow / shrink / rename questions without a schema migration. The
# only contract is "user_id → JSON object". Every question is optional;
# the route saves whatever was answered, including an empty object.
#
# Stored only for now; not yet used to personalize copy. Long-term these
# answers anchor the mirror back at the trader's stated goal — see
# AGENTS.md "Daily Review" / Mirror Score notes.

# Defense-in-depth size cap on the serialized blob. The route layer
# already truncates individual free-text fields; this is the backstop
# against a malicious client that bypasses field-level limits.
_MAX_ONBOARDING_BLOB_BYTES = 16384  # 16 KB


def save_onboarding_response(*, user_id: int, answers: dict) -> bool:
    """Upsert one onboarding response per user.

    ``answers`` is the full per-user blob (dict). An empty dict is a
    finished survey with every question skipped. Caller (route layer)
    trims free-text inputs. Returns True on success.
    """
    if not user_id or not isinstance(answers, dict):
        return False
    try:
        blob = json.dumps(answers, ensure_ascii=False, separators=(",", ":"))
    except (TypeError, ValueError) as exc:
        _log.warning("save_onboarding_response: non-serializable answers: %s", exc)
        return False
    if len(blob.encode("utf-8")) > _MAX_ONBOARDING_BLOB_BYTES:
        _log.warning("save_onboarding_response: blob exceeds %s bytes", _MAX_ONBOARDING_BLOB_BYTES)
        return False
    try:
        execute(
            """INSERT INTO onboarding_responses (user_id, answers, submitted_at)
               VALUES (%s, %s::jsonb, NOW())
               ON CONFLICT (user_id) DO UPDATE SET
                   answers      = EXCLUDED.answers,
                   submitted_at = NOW()""",
            (user_id, blob),
        )
        return True
    except Exception as exc:
        _log.warning("save_onboarding_response failed: %s", exc)
        return False


def get_onboarding_response(user_id: int) -> dict | None:
    """Return the saved onboarding row for ``user_id`` or None.

    The returned dict has keys: ``user_id``, ``answers`` (already
    decoded by psycopg's JSONB adapter), ``submitted_at``.
    """
    if not user_id:
        return None
    try:
        return fetch_one(
            """SELECT user_id, answers, submitted_at
                 FROM onboarding_responses
                WHERE user_id = %s""",
            (user_id,),
        )
    except Exception as exc:
        _log.warning("get_onboarding_response failed: %s", exc)
        return None


# ------------------------------------------------------------------
# Login lockout
# ------------------------------------------------------------------
#
# Why per-username, not per-IP?
#   The /login endpoint already has an IP-keyed flask-limiter cap. That
#   stops a script from hammering a single host. It does NOT stop an
#   attacker who cycles IPs (proxy network, residential VPN) from
#   guessing one user's password forever. Per-username gives the right
#   defense: 5 wrong tries → 15 min cooldown for that name regardless
#   of where the requests come from.
#
# Why a row-per-attempt instead of a counter?
#   - The lockout window slides naturally: we just count failures in
#     the last N minutes; old rows are ignored, no cron needed.
#   - On successful login we delete the username's failure rows, so
#     legitimate users with a typo never accumulate a hole.
#   - The audit table doubles as evidence during incident review and
#     can feed the admin Feedback view later.

LOGIN_FAILURE_LIMIT = 5
LOGIN_LOCKOUT_MINUTES = 15


def _login_username_key(username: str) -> str:
    return (username or "").strip().lower()


def record_login_attempt(
    username: str,
    success: bool,
    *,
    ip_address: str | None = None,
    user_agent: str | None = None,
) -> None:
    """Persist one login attempt. On success, also prune that username's
    prior failure rows so the next typo doesn't trigger lockout."""
    key = _login_username_key(username)
    if not key:
        return
    try:
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """INSERT INTO login_attempts
                       (username_lc, success, ip_address, user_agent)
                       VALUES (%s, %s, %s, %s)""",
                    (key, success, ip_address, (user_agent or "")[:512] or None),
                )
                if success:
                    cur.execute(
                        "DELETE FROM login_attempts "
                        "WHERE username_lc = %s AND success = FALSE",
                        (key,),
                    )
    except Exception as exc:
        _log.warning("record_login_attempt failed: %s", exc)


def login_lockout_remaining_seconds(username: str) -> int:
    """Return cooldown seconds left for *username*, or 0 if not locked.

    A username is locked when it has at least LOGIN_FAILURE_LIMIT failed
    attempts within the most recent LOGIN_LOCKOUT_MINUTES window. The
    'remaining' value is the time until the OLDEST failure inside that
    window slides out, which is when the count drops back below the
    limit. We return 0 (no lock) for unknown DB errors so a transient
    Postgres hiccup never permanently locks anyone out.
    """
    key = _login_username_key(username)
    if not key:
        return 0
    try:
        rows = fetch_all(
            """SELECT created_at FROM login_attempts
               WHERE username_lc = %s
                 AND success = FALSE
                 AND created_at > NOW() - (%s || ' minutes')::interval
               ORDER BY created_at DESC
               LIMIT %s""",
            (key, str(LOGIN_LOCKOUT_MINUTES), LOGIN_FAILURE_LIMIT),
        )
    except Exception as exc:
        _log.warning("login_lockout_remaining_seconds failed: %s", exc)
        return 0
    if len(rows) < LOGIN_FAILURE_LIMIT:
        return 0
    oldest = rows[-1]["created_at"]
    if oldest is None:
        return 0
    if oldest.tzinfo is None:
        from datetime import timezone as _tz_local
        oldest = oldest.replace(tzinfo=_tz_local.utc)
    from datetime import datetime as _dt_local, timezone as _tz_local2
    deadline = oldest + _td(minutes=LOGIN_LOCKOUT_MINUTES)
    delta = (deadline - _dt_local.now(_tz_local2.utc)).total_seconds()
    return max(0, int(delta))


def peek_password_reset_token(raw_token: str) -> int | None:
    """Read-only check used by the GET form: is the token still valid?
    Does NOT consume the token; the consume happens on POST."""
    if not raw_token:
        return None
    token_hash = _hash_reset_token(raw_token)
    row = fetch_one(
        """SELECT user_id, expires_at, used_at
           FROM password_reset_tokens
           WHERE token_hash = %s LIMIT 1""",
        (token_hash,),
    )
    if not row or row["used_at"] is not None:
        return None
    expires_at = row["expires_at"]
    now = _dt.now(_tz.utc)
    if expires_at.tzinfo is None:
        expires_at = expires_at.replace(tzinfo=_tz.utc)
    if now > expires_at:
        return None
    return int(row["user_id"])
