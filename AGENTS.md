## Agents

This document describes how AI agents are used in this repository and how to work with them effectively.

- **Purpose**: Capture conventions, expectations, and tips for using Cursor (and other AI agents) on this project.
- **Audience**: Anyone editing code here, including future you.

---

## Project Context

- **Repo**: HappyTrader / `ccwj`
- **Primary stack**:
  - Python (Flask app) — routes, templates, auth
  - dbt for analytics / transformations (BigQuery)
  - GitHub Actions for scheduled builds (`bigquery_update.yml`)
  - `refresh.sh` for local dev builds (targeted `--select` vs full CI build)
  - `current_position_stock_price.py` fetches daily prices (including SPY/QQQ benchmarks)

**BigQuery is multi-tenant in practice:** a shared dataset can contain many `account` labels. Unscoped symbol-only (or unfiltered) queries have leaked other users’ rows to a signed-in user before. **Every BQ read for user-facing pages must be scoped in SQL and/or with `_filter_df_by_accounts` on every DataFrame before merge or render.** See `.cursor/rules/bigquery-tenant-isolation.mdc` (always on for agents) — follow it for every change under `app/` that touches queries.

**Tenant key is v2 `tenant_id` (`snaptrade:<broker_uuid>`)** — see `docs/V2_TENANT_KEY_DESIGN.md`. All broker connectivity is **SnapTrade-only** (including Schwab); direct native OAuth was removed in Phase 7. Policy: `.cursor/rules/snaptrade-only-broker-integrations.mdc`. Postgres holds `broker_tenants` (one row per physical account); warehouse seeds and marts join on `tenant_id` only. `account` and `user_id` columns in seeds are display/metadata — never the isolation boundary. Legacy docs `docs/archive/BROKER_ACCOUNT_ID_MIGRATION.md` and `docs/archive/USER_ID_TENANCY_EXPLAINER.md` are superseded.

**`tenant_id` is also the analytics GRAIN, not just the security scope (June 2026 re-grain).** The `account` display label is NOT unique — SnapTrade routinely returns a generic `"{Broker} Account"` for multiple physical accounts (one user had 5 Schwab accounts all labeled "Schwab Account", `user_id 9`). Every per-position / per-account `GROUP BY`, `PARTITION BY`, pandas dedup key, AND the `snapshot_account_balances_daily` snapshot `unique_key` keys on `coalesce(tenant_id, account)` so distinct accounts don't fuse (which silently corrupts cost basis / sessions / realized P&L with no failing test unless a uniqueness invariant trips). The old `left join dim_broker_tenants on (account_name, user_id)` passthroughs were dropped (they fan out N× under colliding labels) — `tenant_id` is carried natively from staging. The Flask UI disambiguates colliding labels via `_disambiguated_tenant_labels` (`Schwab Account (••<uuid tail>)`) and is tenant-addressable via `?tenant=<tenant_id>`. Templates pass `tenant_id` into `account_label` so colliding warehouse `Schwab Account` labels still render as the profile nickname. Regression: `dbt/tests/position_legs_tenant_split.sql`. When adding any new per-account mart/CTE or changing a snapshot `unique_key`, key on `tenant_id`; genuinely user-spanning CTEs (`shares_held_anywhere`/`shares_held_elsewhere`) stay user-grained on purpose.

**The SAME brokerage account legitimately belongs to MULTIPLE users — this is an intended product feature, NOT a duplication/orphan bug. Never "dedupe", "merge", or "reconcile" an account across different `user_id`s, and never purge one user's tenant because another user holds "the same" account.** The product is built for shared visibility: e.g. a parent links their own accounts **and** their daughter's and sees them all in one view, while the daughter is a separate user who links (or is granted) only her own account and sees just that. Two users, one underlying brokerage account — by design. Mechanically each user connects through their **own** SnapTrade registration, so the same physical account surfaces under a **distinct `tenant_id` per user** (different SnapTrade UUIDs), synced independently. The two copies' balances can legitimately **drift** (different sync timestamps / one connection healthy, the other disabled) — that is expected, not corruption. Isolation and view-scoping are always `user → the set of tenant_ids that user owns` (Postgres `broker_tenants`); the warehouse may hold many users' tenants for the same broker account. **Contrast with the orphan/stale-uid tenancy BUG** (`.cursor/rules/position-detail-orphan-tenancy-reconciliation.mdc`): that is the SAME user's single position split across `user_id = NULL` / stale-uid / canonical-uid partitions and must be backfilled. Cross-**USER** sharing of an account is intentional; same-**USER** split across uid partitions is the bug. The two are not the same thing — do not "fix" the former.

**Seed data lives in BigQuery, not git (Aug 2026 seed-store migration).** Tenant trade data (trade history / current positions / account balances) is stored in the raw dataset **`ccwj-dbt.analytics_raw`** (dbt source `raw_broker`), written directly by the app via **`app/seed_store.py`** — atomic per-table `WRITE_TRUNCATE` loads under the existing cluster-wide seed advisory lock, all-STRING columns plus a hidden `_row_seq` INT64 that preserves write order. The old flow (seed CSVs committed to GitHub, push-triggered CI rebuild) is retired; git history of `dbt/seeds/*.csv` is the archive. The battle-tested pandas merge/dedup layer in `app/upload.py` (`_merge_seed_with_existing`, `_dedup_history_rows`) is UNCHANGED — only the storage I/O under it moved (the read/write seam is still `_get_file_content` / `_commit_git_paths`, names kept for the 50+ merge tests). Reads FAIL CLOSED (`SeedStoreError` → abort sync; only a genuinely missing table reads as empty), and the byte-exact no-op skip still prevents pointless rebuilds. After a CHANGED write the app POSTs a `workflow_dispatch` for `bigquery_update.yml` (`_dispatch_warehouse_rebuild`; log-don't-crash — a scheduled nightly run backstops missed dispatches); the post-sync processing UI polls a `dispatch:<unix_ts>` build marker instead of a commit SHA. Recovery: BigQuery time travel (`FOR SYSTEM_TIME AS OF`) gives 7-day point-in-time restore on every raw table.

**Order execution timestamps** live in the raw table `order_executions` (`analytics_raw` in production, `analytics_raw_dev` when `BQ_RAW_DATASET` is set). `trade_history.Date` stays `MM/DD/YYYY`. The side table keeps one row per executed order leg, with full UTC `time_executed`, and upserts on `(tenant_id, brokerage_order_id)` from the orders read inside `_run_sync` (`app/order_executions.py`), which covers the intraday poll and the nightly sync. A failed side-table write is logged and the seed sync continues. dbt leaves the table alone. Backfill: `python scripts/backfill_order_executions.py --dry-run --env dev`.

`WRITE_TRUNCATE` is atomic per table, not across a multi-table seed write. `_commit_git_paths` captures and restores every touched raw table's pre-attempt image if a later table load fails, before any caller retries. A failed rollback is a shared-store failure: abort the cron and do not dispatch a warehouse rebuild over mixed-generation raw tables.

**Never set a table expiration in the `analytics` dataset (Aug 2026 incident).** The dataset carried a 60-day default table expiration from its creation. Rebuilt-every-run tables never notice (CREATE OR REPLACE resets the clock), but the SCD2 **snapshot tables are the only long-lived tables** — `snapshot_account_balances_daily` hit day 60 on 2026-08-07 and BigQuery silently deleted it (`InternalTableExpired` in the audit log; NOT a dbt or app bug). The next `dbt build` found no table and recreated it with only that day's rows, so every "vs yesterday / 1w / 1m" delta and the Daily Account Δ calendar rendered "—" while dbt/pytest stayed green. History was restored from the dev mirror (`analytics_dev`), which happened to hold a copy taken 15 minutes before expiry — **time travel could NOT recover it because a recreated table with the same name ends undelete for the prior generation.** Defenses now in place: the dataset default expiration is removed and every table's `expires` cleared; `scripts/snapshot_guard.py` copies both snapshot tables to `analytics_backups` (14-day self-expiring) before every warehouse build and **fails the build** if pre-today snapshot history ever shrinks. If that guard trips: restore from the newest `analytics_backups.snapshot_*_<yyyymmdd>` copy BEFORE the next build merges bad state forward. Snapshots are accumulated observations — they cannot be rebuilt from source.

**Local dev and production are environment-separated (June 2026; re-keyed Aug 2026).** Local dev reads/writes its own warehouse and raw dataset so dev-environment writes never mix with production (numeric user ids collide across the two Postgres databases; an admin purge by `user_id=10` once deleted the other environment's rows). The knobs: `.env` sets `BQ_DATASET=analytics_dev` (every app query's hardcoded `ccwj-dbt.analytics.` ref is rewritten at the `get_bigquery_client()` chokepoint — `_apply_dataset_override` in `app/bigquery_client.py`) and `BQ_RAW_DATASET=analytics_raw_dev` (the app's seed writers target the dev raw dataset; non-prod raw datasets never dispatch a CI rebuild). Production leaves both env vars unset. Operator loop: `docs/LOCAL_DEV.md` / `./scripts/dev.sh`.

The dev dataset is a **full mirror for testing**, kept fresh two ways. (1) **App/UI work — clone:** `scripts/dev_clone_prod.py` (`./scripts/dev.sh --sync`) COPYs prod `analytics` → `analytics_dev` (read-only on prod; refuses to write `analytics` / `analytics_raw` / `analytics_backups`). CI runs this after every `bigquery_update.yml` / `prices_refresh.yml` job (`.github/workflows/dev_mirror.yml`), so local Flask sees the same marts customers see without a laptop `dbt build`. (2) **dbt model work — rebuild:** `scripts/dev-refresh.sh` rebuilds `analytics_raw_dev` from prod `analytics_raw` MERGED with the local environment's own syncs (merge logic in `scripts/dev_refresh_raw.py`, local tenants from the local `broker_tenants` win), then dbt-builds `analytics_dev` from it — using the **working tree's dbt code** with `DBT_RAW_DATASET=analytics_raw_dev` pointing the `raw_broker` source at the dev copy and `dbt/profiles.dev.yml` (temp `--profiles-dir`; dataset `analytics_dev`) so a missing `~/.dbt` cannot silently hit prod. `refresh.sh` / plain `dbt build` from `dbt/` still target prod `analytics` (the repo's `dbt/profiles.yml` takes precedence). dbt snapshots use `target_schema=target.schema` (never hardcode `'analytics'`, or dev builds MERGE into the prod snapshot tables). Raw market-data sources (`sources.yml` `external`, prices/splits/earnings) intentionally stay shared on `analytics` — they're not tenant data and the loaders only run once. Never purge shared-warehouse rows by numeric `user_id` — only by `tenant_id`. Tenant linking without a prod DB password: `scripts/dev-link-prod-tenants.py --from-warehouse --prod-user-id <n>` (or `./scripts/dev.sh --link` with `DEV_PROD_USER_ID`).

**Per-broker staging layer (June 2026).** The three base staging models (`stg_history`, `stg_current`, `stg_account_balances`) no longer read the seeds directly — each is now a UNION of thin per-broker adapter models in `dbt/models/staging/brokers/` (`stg_broker_{schwab,alpaca,fidelity,interactive,vanguard,empower}_*`, plus an `stg_broker_other_*` catch-all) followed by the unchanged heavy parse. (`interactive` = IBKR; slug is the lowercased first token of the account label "Interactive Brokers …".) Each broker has its own model so broker-specific quirks (date formats, sign conventions, duplicate-fill patterns) stay isolated and independently queryable/testable instead of being special-cased in the shared parse. Broker identity is DISPLAY-derived (not a tenancy boundary): `tenant_id` is the literal `snaptrade:<uuid>` for EVERY broker, so the only broker signal in the warehouse is the account-label prefix — `dbt/macros/broker_slug_from_account.sql` maps it to a slug (`"Schwab Account"`→`schwab`, `"Alpaca Paper Account"`→`alpaca`). Tenant isolation stays on `tenant_id`; never scope a user-facing read by `broker_slug`. The catch-all is mutually-exclusive+exhaustive with the named brokers so no row is ever dropped; the `dbt/tests/broker_split_preserves_all_rows.sql` test enforces union-count parity. **To add a brokerage:** (1) add its slug to `known_brokers()`, (2) add `stg_broker_<slug>_{history,current,balances}` (one-line `broker_*_rows('<slug>')` calls), (3) add those three models to the UNION in the matching base staging model, (4) add them to the per-surface unions in `dbt/tests/broker_split_preserves_all_rows.sql`. `dim_broker_tenants.broker_slug` now shows the real brokerage (was the always-`snaptrade` aggregator slug, kept as `aggregator_slug`). Fidelity core sweeps whose SnapTrade position has `cash_equivalent` true, and an unflagged money-market fund whose dollars are already inside the broker cash balance, are not equity lots (`docs/FIDELITY_SNAPTRADE_ONBOARDING.md`). Empower is a named partition the same way (`stg_broker_empower_*`): passthrough of the seed. A generic option Buy or Sell uses the same close-only map as Vanguard in `stg_history`: it becomes a close only when that contract already has exactly one explicit open direction. A bare first verb is not promoted to an open, so a pre-window short is not given an invented cost basis.

**TEMPORARY demo book (Oct 2026).** While `demo_temp_seed_on()` is true, Demo Account is the bot mirror **plus** the made-up book in `dbt/seeds/demo_temp_history.csv` and `dbt/seeds/demo_temp_current.csv` (covered calls, a wheel, and spreads, including summer DIA/IWM/GLD credit spreads so the combined cumulative P&L stays above the 2026-08-07 close), stamped only onto `demo:demo-account`. The seed's cash and account value are added on top of the mirror curve by `int_demo_temp_equity_daily`. The switch is the GitHub Actions variable `DEMO_TEMP_SEED` (warehouse job env, not Render): `false` then the next `bigquery_update.yml` run leaves zero seed rows and zero seed equity. Steps: `dbt/seeds/DEMO_TEMP_SEED.md`.

**The public demo mirror (the path when `demo_temp_seed` is false).** The demo user (username `demo`, no usable password, tenant `demo:demo-account`, label `Demo Account`) used to be fed by hand-written CSV seeds plus a synthetic account-value curve (`int_demo_equity_daily`). Both are **deleted**. The demo is now a relabeled copy of the EarningsFollower trading bot's Alpaca paper account, set by `var('demo_source_tenant_id')` in `dbt/dbt_project.yml`, built by `dbt/models/staging/demo/stg_demo_{history,current,balances}` and unioned into the three base staging models exactly where the seeds used to be. **Two invariants to preserve:** (1) the mirror reads the **per-broker adapters** (`stg_broker_alpaca_*`), NEVER `source('raw_broker', …)` — the adapter drops Alpaca's duplicate partial fills and repairs the missing 100x option multiplier, so mirroring raw would reproduce a phantom ~-$67k unrealized loss and ~+$14.7k cash break in the demo; (2) the mirror stamps `tenant_id='demo:demo-account'` itself, keeping the demo a genuinely separate tenant that renders through the **same tenant scoping as any real user** — do NOT "simplify" this by pointing the demo user at the bot's tenant, which is impossible anyway (`broker_tenants.tenant_id` is a PRIMARY KEY, one tenant = one user). History/marks are mirrored at three layers: staging (above), the balance snapshot (`bal_versions` in `mart_account_equity_daily`), and option marks (`versions` in `int_option_marks_daily`). The `where account != 'Demo Account'` filter in `mart_account_equity_daily.bal_versions` is **load-bearing** — the SCD2 snapshot still holds legacy fabricated demo versions that would otherwise collide with the mirror at the same `tenant_grain`. EarningsFollower deep-links back in at `/earningsfollower/<symbol>`. Public `/demo/start` does not log visitors into the Postgres `demo` row; each visitor gets a `demo-session:` identity that can read only `demo:demo-account` and cannot write.

**Reverse trial is the billing model (Aug 2026).** Every new
signup is `users.plan='trial'`: full product, no card. Learning and Alpaca
Paper are free and never start the clock. The 30-day clock starts only when
the first real (non-paper) brokerage account connects (`start_trial_clock`
stamps only when `trial_started_at IS NULL` and a real brokerage is already
connected). A trial date stored before that — Alpaca Paper or no brokerage
at all — is cleared (`clear_stale_trial_clocks` on startup, and
`clear_stale_trial_clock` on the next paper sync) so the full 30 days start
at the first real connection. A user who already has a real brokerage keeps
their date, including a disconnected row. Beta and active clocks are not
cleared. A paper-only or account-less user is not frozen and is not
disconnected by the lifecycle cron.
Day 30 the mirror FREEZES — every page stays readable, but syncs
and uploads stop; day 60 the daily `happytrader-plan-lifecycle` cron
(`app/plan_lifecycle_cli.py`, also sends the day-23/30/53 lifecycle
emails, dedupe per trial episode via `email_sends`) removes the SnapTrade
authorizations and deletes the SnapTrade user so aggregator per-account
billing stops. `broker_tenants` rows are marked `disconnected` but KEPT —
**warehouse data is never purged**; a returning subscriber reconnects and
history is intact. Everything except `plan` + `trial_started_at` is
DERIVED (`app/plan.py`: `derive_plan_state`, day 30/60 boundaries) — no
cron flips states, and derivation FAILS OPEN to exempt on DB errors.
Gating: the MANDATORY chokepoint is `user_sync_allowed` at the top of
`_sync_one_connection` (returns `error='plan_frozen'` WITHOUT recording a
sync attempt — a frozen skip must never look like a broken connection);
webhook + nightly CLI have efficiency skips; manual routes
(connect/sync/refresh/upload) use `plan_block_writes` (the
`demo_block_writes` twin, redirects to /pricing) and `email_block_writes`
(unverified email cannot open SnapTrade connections or dispatch warehouse
rebuilds; admins exempt, fails open). Existing users were
grandfathered to `plan='beta'` (never freezes) by the one-shot backfill in
`_migrate_users_plan_columns`; admins + demo are always exempt. Banners
live in base.html via `plan_status` (context processor in
`app/__init__.py`). Pinned by `tests/test_plan_lifecycle.py`.

**Stripe is the payment layer; `plan='active'` is the whole seam
(Aug 2026).** Pro is **$19.99/mo or $199.99/yr** via Stripe-hosted Checkout
+ Billing Portal — no card data touches this app. Everything lives in
**`app/billing.py`** (`/billing/checkout`, `/billing/success`,
`/billing/portal`, `/webhooks/stripe`); setup runbook in
`docs/STRIPE_SETUP.md`. `users.plan` stays the ONLY column the product
reads — the new `users.stripe_*` / `subscription_*` columns
(`_migrate_users_stripe_columns`) are a MIRROR of Stripe for support and UI,
never a second source of gating truth. Status mapping: `active`/`trialing`
→ `plan='active'`; **`past_due`/`incomplete` also stay active** (Stripe is
still retrying — yanking the mirror mid-dunning then restoring it is worse
than a few days of risk); terminal statuses revert to
`plan_before_subscription` or `trial`. Four rules that are load-bearing:
(1) **`app.db.execute` coerces params to a tuple, so every plan write uses
POSITIONAL `%s`** — a dict of named params raises "N placeholders but M
parameters" and a paying customer silently never activates (pinned by
`test_plan_writes_use_positional_params`); (2) **cancellation backdates
`trial_started_at` to the freeze boundary** so churn lands in `frozen`
(readable, broker connected through the 30-day grace, instant win-back), not
in a fresh trial and not straight to disconnected — a grandfathered beta
user returns to `beta` via `plan_before_subscription`; (3) **webhook
signature verification is mandatory and deliveries are idempotent** via the
`stripe_events` table, a handler failure returns 500 WITHOUT recording so
Stripe retries. A guarded activation that updates zero rows is also a failure,
not success: otherwise a second paid subscription is acknowledged while the
old subscription id remains mirrored. An event whose customer can't be
matched to a user is acked but logged at ERROR (an unlinked subscription needs
a human); (4) **the
live Stripe account is SHARED with sibling products (EarningsFollower, Job
Glow) and Stripe gives every endpoint the ACCOUNT's whole event stream**, so
every plan write is gated on `subscription_is_ours(sub)` — a price-id match
against `STRIPE_PRICE_MONTHLY` / `STRIPE_PRICE_ANNUAL`. All three apps stamp
`client_reference_id` / `metadata.user_id` with THEIR OWN numeric user ids, so
an ungated event resolves to the same-numbered HappyTrader user: a stranger's
purchase grants free Pro and a stranger's cancellation freezes a paying
customer. Price is the only discriminator that can't collide and that works
retroactively on subscriptions predating the check (a metadata marker does
not). There is NO per-product webhook filter to configure in Stripe — this
MUST stay in code, on the webhook AND on `/billing/success` (whose session id
arrives in a URL). Pinned by the sibling-product tests in
`tests/test_billing.py`.
Subscribing also queues an immediate catch-up sync through the webhook's
existing debounce queue (`queue_resume_sync` → `_queue_snaptrade_sync`) so
"Resume my mirror" means now — called only AFTER the plan flips, since
`user_sync_allowed` would refuse otherwise. `stripe_enabled()` is
all-or-nothing (secret key + BOTH price IDs) so an unconfigured deploy
refuses checkout instead of charging; the Pro card still shows signup.
Admin `/admin/users` keeps the
manual set-plan / +30d levers for comps. Pinned by `tests/test_billing.py`.

**HappyTrader AI is a second Stripe subscription** (`STRIPE_PRICE_AI_MONTHLY`,
suggested $9.99/mo) that unlocks paid-tier models on `/insights` (Gemini Pro,
Sonnet, Opus — add more by appending a `tier="paid"` row to `MODEL_CATALOG`
in `app/llm.py`). It writes only `users.ai_*` columns — never `users.plan`.
A Pro cancellation must not clear the add-on; an AI cancellation must not
freeze the mirror. Same shared-account rule: `ai_subscription_is_ours`
matches the AI price id. Checkout is `/billing/checkout-ai`; Ask AI persists
turns in `insight_messages` and sends the last 12 to the model. Haiku/Flash
stay available without the add-on. **Admin and grandfathered `beta` are
not exceptions** — `user_can_use_paid_llm` reads only
`users.ai_subscription_status`. Pinned by the AI-addon tests in
`tests/test_billing.py` and catalog tests in `tests/test_llm.py`.

**Brokerage sync is the most failure-prone surface in the product** — SnapTrade aggregator (Schwab, Fidelity, Vanguard, Robinhood, IBKR, etc.). Before editing `app/snaptrade.py`, `app/snaptrade_normalize.py`, `app/upload.py` (especially `merge_and_push_seeds` / `_merge_seed_with_existing`), `app/seed_store.py`, `app/snaptrade_sync_cli.py`, the raw seed table shape (`analytics_raw`, source `raw_broker`), `.github/workflows/bigquery_update.yml`, the multi-account Sync flows on `/profile?tab=account` / `/snaptrade/accounts`, or any column on `broker_tenants` / `snaptrade_users` (`connection_broken_at`, `first_sync_completed`), **load the `broker-sync-safety` agent skill** (`~/.cursor/skills/broker-sync-safety/SKILL.md`) and walk its pre-flight checklist. The skill is an append-only register of bugs already shipped, the invariants that must hold, and the recovery runbook. **When you ship a sync fix, append a new "Bugs we've shipped" entry to that skill before closing the PR** — the structured format (symptom / root cause + file:line / fix commit / regression test / lesson) is documented at the bottom of SKILL.md.

---

## Product Identity

This product is not a trading dashboard. It is a **Trading Mirror**.

Its purpose is to help active options traders:
- Understand how they trade
- Identify recurring loss patterns
- Improve execution consistency
- Separate market conditions from personal behavior

It is **process-first, not P/L-first**.

The product does not try to:
- Predict markets
- Optimize trades
- Provide trade ideas
- Compete with broker dashboards

It reflects behavior back to the trader.

---

## Core Philosophy

- Outcome is context. Process is the signal.
- The market is the weather, not the judge.
- We compare traders to themselves, not to others.
- We surface patterns, not opinions.
- We avoid psychological labeling.
- We do not accuse. We present evidence.

---

## Page-by-Page Status

### Overview (`/overview` — endpoint still named `weekly_review` for url_for() compat) — PRIMARY EXPERIENCE
**Status: Close-based recap. Nav dropdown with Today. The hero labels the last completed session's move "Today"; the number is still that close, not the live session.**

Canonical URL is `/overview` (`/daily-review` and `/weekly-review` are aliases).
This is the page a paying customer opens for the **last completed session**. It should answer:
> "What happened at the last close (including what I traded that session), what should I watch, and how is every position / strategy / sector doing in total?"

Live / in-session last-trade numbers live on **Today** (`/today`, endpoint `today_view`).
Overview movers, trades, and snapshots all cap at `_snapshot_as_of_date`, which
**never publishes calendar-today** — a same-evening warehouse row can mix a
yfinance close with an incomplete broker sync (or a spine copy-forward) and
look like a finished recap. During Friday's open *and* after the bell that is
Thursday; Saturday morning is when Friday lands. Copy always names the session
date. A stale warehouse close must not rewind Overview back to Thursday once
Saturday has started. While a live session is being withheld, the strip under
the nav says so in language that matches pre-market vs the open vs after the bell.

The endpoint name is still `weekly_review` so the 30+ `url_for('weekly_review', ...)`
callers don't break.

Alpaca Paper accounts stay out of the real total, allocation, and
account count. A mixed book drops them; a paper-only `?tenants=` scope
keeps them. An explicit paper selection, including a mixed `?tenants=`
that names the paper account, keeps paper on that page. Position chips,
the "traded in N accounts" count, and the symbol strip follow the same
rule and default to the real account when a symbol exists in both.
Positions, Strategies, Sectors, and Overview/Today movers use that scope.
Labels say Paper on the chip, the account picker, and position legs. Hide account names on screen (`user_profiles.privacy_mode`) is an admin recording control in the Admin menu; a paper chip then reads `Account N · Paper`. End users have no toggle, a non-admin POST is rejected, and a stored true flag does not mask their pages. The flag is cleared for non-admins at startup. Practice (`/practice`) still shows
the paper book. An unscoped admin read (`tenant_ids` None) also drops known
paper tenants from real totals; a lookup miss leaves that read unscoped.
Overview shows that paper value beside the real total,
labeled Paper, with a link that opens just the paper book.
A filled paper order that is not in the positions frame yet shows the
same syncing sentence Positions uses, and that read starts the on-demand
account sync. A successful paper sync bumps that user's Overview
query-cache epoch so the next load misses the previous entry. The fill
itself still waits for the next settled close.

The page reads in one order: the headline (session date, account value, the
close labeled Today, this week), then **Performance by account** (full view,
open by default, directly under the hero; a stored collapse in
`localStorage` key `ht-ov-performance` = `0` is the only remembered closed
state), then one **What happened** section (that
session's fills and the notable moves), then the account breakdown, then
**Daily change** as an open section (the heatmap, still loaded with the
lazy `/overview/below` fragment and placed in `#ht-overview-daily`), then
secondary items collapsed in disclosures — building your history, the radar,
execution review, and trades this week.
Simple view keeps Daily change open under Accounts, hides Performance by
account, and tucks the rest under Show more. `#ht-overview-below` is not a
card; an empty or failed load removes that slot. Daily change stays, with a
refresh line when the fragment never arrives. The same lazy response moves
`#ov-performance` into `#ht-overview-performance` under the hero.

What's working:
- Session hero: brand and the Group filter sit in the dark
 bar (same bar on Today, Positions, Accounts, Strategies, Sectors,
 Trader Profile, Position Detail, Earnings, and Insights; the global
 nav stays until that header replaces it). The Account control is a
 compact filter in that page header (Overview, Today, Positions,
 Accounts, Strategies, Sectors, Trader Profile, Position Detail,
 Earnings, Insights, and the day review) when the user has two or more
 accounts. It is not in the top nav. It shows nicknames only, stays
 hidden for a single account, writes `?tenants=`, and a cookie restores
 that shareable URL on the next visit. Groups stay beside it on the
 same toolbar. Date of the close, then total value, the last close's move
 labeled Today (percent, then dollars, with the S&amp;P 500 under it),
 This week, and percent invested. The one-line takeaway calls these
 **account-value changes** and lists one-week benchmark figures without
 saying ahead/behind: snapshot deltas include deposits and withdrawals,
 so they are not investment returns. Pills name the
 session (pre-market / open / after hours), that session's fill count,
 the trailing-week SPY/QQQ line, and a link to the live page. Account
 table adds share-of-book and leads each move with the percent.
- Session trades: every fill dated the **review session** from `stg_history`
 (`DAY_TRADES_QUERY`, shared with the time-machine day page), plus option
 expiry / assignment / exercise from `int_option_contracts` on
 `realized_close_date` (Friday OTM is known Friday; the Monday T+1
 `option_expired` broker line is dropped). The dollar
 column is **realized G/L** (equity: `int_closed_equity_legs.realized_pnl`
 = sale vs average cost; option: `int_option_contracts.realized_pnl` on
 `realized_close_date`), not fill cash/proceeds. Opens and closes that
 have not yet matched a warehouse realized row render as an em dash.
 The session realized total renders only when every close has matched;
 a known subtotal must not be presented as the full realized result.
 The session is always a settled ET weekday (`_snapshot_as_of_date`) —
 never calendar-today, even after the bell. Same-evening warehouse rows
 can mix a yfinance close with a partial broker sync; live numbers stay
 on Today until the next morning. Positions, watch list, and scorecards
 on this page are current — not frozen at that close. While a live
 session is withheld, the strip under the nav says so in language that
 matches the session: pre-market names last close and the 9:30 ET open;
 the regular session says today is live and Overview still shows last
 close; after the bell, today's close lands tomorrow. Adds and
 trims on a long-held position show here even though **Trades this week**
 only lists groups that opened or closed this ISO week. Same-day close +
 open of the same option type and size (same symbol + tenant, different
 strike/expiry) is grouped as one **Rolled** row (`_group_day_rolls`) only
 when the close/open match is one-to-one. Two same-type closes plus two
 opens are ambiguous without order ids and stay as fills rather than
 inventing which strike rolled where. Pairing keys on `tenant_id`.
 Mismatched quantities also stay separate until partial-roll allocation is
 modeled. Same-day open + expiry/assignment/exercise of the **same**
 contract and size is one row (`_group_day_open_and_settle`) — a Friday
 0DTE is not
 Sold-to-open plus Expired. Estimated expiry (`option_settled_est`) pairs
 the same way. A same-day short and long of the same call or put, same
 expiry and size, different strikes, is one spread (`_group_day_spreads`);
 a 20-lot does not pair with a 10-lot, and an iron condor stays two spreads.
 Session fills (and Trades this week) can be tagged inline —
 same `+ tag` control as Position Detail, keyed on the matching chapter
 `open_date` from `int_position_legs`. If this ISO week has no open/close
 groups yet, Overview keeps last week's table so Monday tagging does not
 vanish. Lives in `build_daily_review_batch` as `today_trades` (same
 `trades_as_of` as `moves_as_of`) so the cache warmer replays it.
- Account snapshot row: close / vs prior session (dated, e.g. vs Thu 27) / vs 1w / vs 1m (per-account and total). On a phone this stays a table — Account (share of book under the name), Value, Today, 1 week, 1 month — and only the table scrolls, with Account sticky. The unfinished session is named in the nav strip, not as a blank extra column.
- Session movers: $ price-impact on currently-held shares for that close
  (`TODAY_MOVES_QUERY` / options / dividends capped at `@as_of` = snapshot cutoff).
  Option rows read `int_option_contract_daily_pnl` (the same realize-on-close
  plus expiry estimate as the position chart), not a zero mark's opening
  credit. A same-day structure is split with the position-page lot grouping
  (`split_option_lots` / `group_vertical_spreads` on that session's fills),
  so two SPXW trades at the same strikes are two lines (20× closed, 10×
  expired) and the dollar is the fill cash after broker fees. A gross
  order amount is netted once, the same way `stg_history` does; a statement
  amount that is already net is not charged again. The open mark is kept
  beside those tiles only when the lot cash matches the closed component
  of the day move; when the lots already equal the full day total, that
  mark is already inside them. A later-expiry option opened that session
  is not labeled Expired — same-day expiry with no close still is.
  Multi-day mark changes
  stay on the mart day-delta. The line under the symbol is the contracts
  (`10× 7650/7655C spread`, `20× 7730/7735C spread`, `2× MU 120C`). The
  other line is `+$X open`, `−$Y closed`, `+$Z expired` (or assigned
  / exercised), or both dollars when the day mixed a mark change and a close.
  `?debug=lots` on `/weekly-review` and `/today` prints one line under
  each option tile for the signed-in account owner: reason, lot sum,
  gap, fee budget, fill count, fill dates, OCC roots, and account
  labels. It is that owner's own book.
  Clicking a mover opens the same right-side position drawer as Today.
- Watch list: a 15-day radar (earnings with company name, expiries, pending verdicts, ex-divs with share count and last amount) starting on the current New York market date. It must not start on the older settled close: doing so shortens the forward window every weekend / pre-market and hides day-14 events whenever any earlier chip makes the radar replace the legacy list. The lists behind it are still upcoming earnings (≤14d), expiring options (≤14d, **not already expired**), ex-divs (≤30d, radar shows the next 14). Overview drops past-expiry option rows (and mart-Closed contracts still lingering in the broker snapshot) before the positions strip / watch list aggregate — Schwab's snapshot lags expiry 1-2 days and a missing `trade_symbol` join used to keep those contracts on the page. Ex-div dates prefer `stg_ex_div_calendar` (yfinance `Ticker.calendar`, persisted by `scripts/refresh_earnings_calendar.py`); the last+median cadence heuristic is the fallback and is labeled "projected" in UI. Option expiry comparisons use the New York market date, not the viewer's profile date, so users east of the U.S. do not lose Friday contracts while Friday's session is still open.
- Daily account Δ heatmap (rolling 12 weeks, 4 visible by default)
- Current positions strip (open-position cards with live prices)
- Position / strategy / sector / subsector scorecards (performance by account). The account scorecard is **lifetime P&amp;L for currently-open positions plus anything closed since the Monday of the close on screen** (Friday's session → that Friday's Monday, not calendar-today's ISO Monday, which is still ahead of the close on Monday morning). Dividends on those rows are lifetime too — not a week-to-date clock. Copy names that Monday, not "this week's result". Ex-div share counts are every share held in the current scope; Today's "No short call open" list is uncovered covered-call lots only.
- Trader Profile teaser under the strip: unique currently-held symbols (same grain as the strip), not "open positions".
- Execution Review: every early close whose expiry has passed (what you closed at, what it was worth at expiry, and whether that saved or cost money, with a total). Dates include the year when they are not the current year. Spread legs are one verdict. Closes still waiting on expiry are a secondary list that names each contract and its expiry. The card is hidden when nothing is graded and nothing is pending. The weekly email still sends only verdicts that matured in the last 7 days.

### Today (`/today`, endpoint `today_view`) — LIVE SESSION
**Status: In-session last-trade / last-sync page with an always-on delay disclaimer. Same dark hero bar as Overview.**

This is the only surface allowed to say "today" as the live session. The hero
line says the numbers can lag the broker and are not the official close
(that's Overview). Nav sits in the same Overview dropdown. Weekend and
pre-market are **not** a live session:
do not replay Friday's close (or 24/7 crypto bars) as "today" — Overview
already has the last completed session. `/today` then shows an empty
"no live session" state.

Order matches Overview: the headline, then one **What happened** section
(fills, movers, and after-hours drift), then **Since you last looked** and
open contracts as disclosures.

- Calendar-today fills (`DAY_TRADES_QUERY` with `@day` = user today). Same-day
  trades often land after the next sync (activities are T+1). Friday-expiry
  `option_expired` / assigned / exercised lines that the broker posts Monday
  are ignored here and attributed to Friday's session instead. Fills can be
  tagged inline (same control as Overview session trades / Trades this week).
- Movers (only while `_session_is_live`: open or after-hours) use the two
  newest `stg_daily_prices` rows with `date <=` calendar today — includes
  in-session last-trade bars. Header is holdings price impact, not full
  account value. Option rows are the same lot split as Overview: one line
  per same-day vertical, and the dollar includes broker fees. An open of
  a same-day expiry posted the next calendar day still counts on that
  expiry (there is no close to cap it). A blank fees column on a gross
  premium is netted at the implied per-contract rate when the gap is
  within $1.50 a contract; a settlement width stays on the mart tile.
  `?debug=lots` shows the same lot-split line as Overview.
  Clicking a mover (or an open-contract row) opens the
  right-side position drawer (same motion as Strategy Fit's cell panel)
  with lifetime P&amp;L, open lots, and a link to the full position page;
  cmd/ctrl-click still goes straight there. Covered Call names that
  currently hold ≥100 shares with no open short call are listed under
  Trades Today as a numbered inventory (symbol + share count) — observational,
  not a prompt to write.
- After-hours movers: broker mark vs official close (moved here from Overview).
  Only rendered once `_us_market_session()` is `after_hours` AND the broker mark
  is post-close (`post_close_broker_tenant_ids` in `app/snaptrade.py`). Gate is
  STRICT. Query anchors close on `CURRENT_DATE('America/New_York')`. Dev mirror
  has NULL sync timestamps so the section stays hidden locally — expected.
- Open-contract live marks (`OPEN_OPTION_RECORD_QUERY`).
- Since you last looked: stock moves / newly ITM / newly near expiry /
  opens & closes vs the previous Today visit (`bump_review_visit` stamps
  here, not Overview — home redirects to Overview and would zero the
  gap). Still shown on pre-market / weekend Today. 24h / calendar-day
  gate; `?from_sync=1` / `?from_upload=1` force-shows.

Batch: `build_today_batch`. Cache warmer replays it with calendar today.

What was removed in the rebuild:
- Friday / Monday / Mid-week mode pill toggle
- Mon-Fri "diary" timeline (kept as a helper for tests; not rendered)
- Behavioral baseline cards (volume / win-rate / pnl vs 8-week average)
- "Numbers" disclosure with weekly best/worst trades
- "What we noticed" / Patterns / Coach's Take cards
- Watch Next Week (Friday-only) section

Implementation notes:
- The new POSITION_ATTRIBUTION_QUERY joins `int_strategy_classification` (for equity vs
  option P&L split) + `int_dividends` (for div income) + `stg_history` (for buy-cash
  capital) + `int_enriched_current` (for current-leg snapshot). Tenancy-scoped at the
  SQL level via {account_filter} on every CTE, and the resulting DataFrame is filtered
  via `_filter_df_by_accounts` defensively (both layers, per the bigquery-tenant-isolation
  rule).
- Annualized return uses (net / capital) × (365 / max(days_held, 30)) with a $200
  capital floor so dust-lot dividends don't extrapolate to four-digit %.
- Strategy / sector / subsector breakdowns are pure pandas groupby on the per-symbol
  rows — totals reconcile by construction.
- Ex-dividend dates: canonical source is `stg_ex_div_calendar` (yfinance
  `Ticker.calendar` Ex-Dividend Date, written by
  `scripts/refresh_earnings_calendar.py` into `earnings_calendar` on the
  warehouse rebuild — ETFs like JEPI often have an ex-div and no
  earnings, so the loader persists a row even when Earnings Date is
  missing). Daily Review (`EX_DIV_CALENDAR_QUERY` +
  `_build_upcoming_dividends`) and the weekly preview email
  (`_EX_DIVS_SQL`) prefer a calendar date that is still on/after today.
  Fallback is the last+median cadence heuristic on
  `stg_daily_prices.dividend` (median spacing of last 6 events),
  rolled forward with `CEIL(days_since / spacing)` when last + one
  spacing is already in the past. Heuristic rows are labeled
  "projected" in UI / `~` in the email; calendar rows are not. The
  calendar query is a separate batch key so a missing view cannot
  blank the heuristic. Symbol-grain public market data — do NOT run
  the calendar frame through `_filter_df_by_tenant_ids`.

What could be better:
- ~~"Today's $ impact" only covers equity price-moves~~ — closed Aug 2026: the movers
 card now folds in per-symbol option P&L day-moves (`TODAY_OPTIONS_MOVES_QUERY`,
 the day change from `int_option_contract_daily_pnl`: open-mark change, plus
 realized on the close date including an expiry estimate) and dividends paid
 today (`TODAY_DIVIDENDS_QUERY` on `int_dividend_events`, anchored to the equity
 movers' as-of date). Header shows combined "Today's $ impact" with a
 stocks/options/dividends split. Both queries live inside `build_daily_review_batch`
 so the cache warmer replays them automatically.
- Position attribution capital is a proxy (sum of buy-cash). Doesn't account for cash
  released by closures or for variance margin on shorts.
- No "what I expected vs what happened" framing — could use a 1-line summary that
  surfaces above the snapshot table.

### Position Detail (`/position/<symbol>`) — DEEP DIVE PAGE
**Status: Functional with recent fixes. Complex page with the most logic.**

What's working:
- Position Legs with sequential numbering (Leg 1, Leg 2, etc.) — **canonical
  definition lives in `int_position_legs` mart**, not in Python anymore.
  Legs include open option contracts so the pill status agrees with the
  banner (was a long-standing bug — the legs section used to read only
  CLOSED contracts and showed "all closed" pills next to an Open banner).
  ```dbt/models/intermediate/int_position_legs.sql```
- Leg filtering — click a leg pill to scope the entire page (URL ?leg=<n>)
- **Breakdown by Type** card (Equity / Options / Dividends rows) sits
  above Strategy Breakdown. Source: `closed_equity_df` + `closed_legs_df`
  + `current_df` + `int_dividend_events`, all leg-aware. Equity row
  collapses multiple closure events for one session into "1 session" so
  partially-sold positions don't read as multiple chapters.
- **Fee drag caption (Sep 2026).** A small muted line under the table
  ("This included $X.XX in broker-reported fees ... already reflected
  in Realized above") sums `trades_df["fees"]` (real per-fill broker fee,
  already leg- + tenant-filtered by the point it's read) for the
  position's scope. Deliberately a CAPTION, not a row in the table:
  broker fees are already netted into each fill's cash flow, so they're
  already inside Realized — adding a Fees row to `breakdown_rows` would
  double-subtract and trip the Hero/Breakdown/chart-terminal
  reconciliation invariant this page is audited against. Hidden when $0.
  Strategies' drill-in (`?strategy=`) mirrors this exactly
  (`focus_breakdown_fees`, summed from `int_strategy_classification
  .total_fees` — sourced from `int_option_contracts.total_fees` for
  options and the new `int_equity_sessions.total_fees` for equity, both
  informational-only for the same double-subtract reason).
- **If held to expiration (Sep 2026).** On each gradeable early close
  (the same `int_option_exit_quality` rows as the hindsight notes), a
  chart from open to expiration. Open and close are fill prices. The
  dashed segment after the close is intrinsic value from
  `stg_daily_prices` (an estimate). Daily option marks
  (`int_option_marks_daily`) fill the held segment when they exist.
  P&L if held is `realized_pnl − early_close_vs_expiry_delta` — the
  same dollar as the hindsight note. Open contracts are omitted. The
  charts stay in a right-side panel (a full-screen sheet on phones).
  Just above the Position Legs table, a collapsed "If held to expiration"
  block is the headline: the total and a count ("Closing early cost you
  $X across N trades vs holding to expiration", or "saved you" when the
  early exits came out ahead). Expanding it lists each early close
  (contract, contracts, closed date, actual P&L, if-held P&L, difference
  pill). Contract expirations and the Closed column always include the
  short year (`Aug 30 '24`), the same dense form as Position Legs
  Opened/Closed. A Total row sums contracts, Actual, and If held; its
  difference pill and the headline are one net (If held minus Actual),
  so they cannot disagree. The total does not open a chart. Below 576px
  each exit is a stacked card instead of that table, and the total is a
  card too, so the difference stays on screen. The fold clips overflow so opening
  it cannot widen the page. Each row opens that contract's chart. On a
  phone the chart is a full-viewport bottom sheet. The difference uses
  the same words on the card and in the panel ("$X more if held" /
  "$X less if held"). The Position Legs cell shows that if-held P&L
  in dollars, or an em dash when the expiry counterfactual does not
  apply; the same sentence is the cell's tooltip. The panel steps between charts,
  largest first. The peek
  drawer still links to that panel (`#if-held`) and masks the account
  name when an admin has Hide account names on screen on (`user_profiles.privacy_mode`, Admin menu only). Math lives in `app/held_chart.py`; no
  new market-data vendor. The two price queries (`stg_daily_prices`,
  `int_option_marks_daily`) are fetched outside the shared position
  batch (`fetch_held_series`) and fail to empty frames, so a
  marks-table miss cannot blank the page or the peek drawer.
- **Covered call runs (Sep 2026).** A share lot and the calls written
  against it are one run, from the buy (or a put assignment, for a
  wheel) through the sale or assignment, or through today if the shares
  are still held. The card under the position review keeps the run
  header, then a collapsed calls-net row (outcome groups inside it,
  each group collapsed to its badge, count, and net, sorted by that
  net). Opening a group lists that outcome's calls (strike, expiry,
  net — expired / closed / assigned / rolled / open) in date order.
  The share result and one whole-run net stay on the card. The whole-run
  net includes broker fees; each call's amount is the premium. Multiple runs, partial sales, and partial coverage stay
  on the same lot until the shares are flat. Built in
  `app/covered_call_runs.py` from the fills and inferred opening balances
  the page already loaded (tenant-scoped, before the leg filter so one leg
  click does not split the cycle). Opening quantities are converted from
  today's units back to their opening-date units before split events are
  replayed, so pre-history holdings do not disappear or double-split.
  The share sentence shows split-adjusted counts and prices (a pre-split
  buy and a post-split sale stay in the same units) and says so when a
  split moved them. P&amp;L is unchanged.
  Pinned by `tests/test_covered_call_runs.py`.
- **All-in cost per share.** For shares still held, the hero shows
  Cost/share (equity cost basis ÷ shares) and, when option premium
  changed it, All-in. All-in is that equity basis minus net option
  premium on the same symbol during the current holding cycle
  (credits minus debits, after fees). The cycle includes the
  cash-secured puts that were assigned into the shares, rolls of
  those puts (same contract count only; a 2-lot buyback beside a 1-lot
  sale stays out of the assigned put), and calls written while the
  shares are held. It resets
  when the share count goes to zero. A still-open option that was
  sold while no shares were held counts at the premium collected so
  far, even when that sale is dated before the share purchase, and
  is marked not final. An option opened during a cycle that later
  went to zero stays out. An open contract that is only on the
  broker snapshot (its sale predates the fill tape, or the tape's
  copy is already closed) counts at that snapshot premium, and the
  closed tape copy is not added again. Dividends are not in the
  figure. With no shares and exactly one open cash-secured put chain,
  Cost stays blank and All-in is **If assigned**
  (strike minus net premium on that put, per share the assignment
  would deliver). Several independent open puts leave that single
  price blank. That is not a held cost. Calls and put spreads are
  separate breakdown lines; a put-spread debit in the current cycle
  raises All-in and is named Put spreads only when the short and long
  are the same size. A spread that closed before
  the shares were bought does not. The contract symbol, not a
  conflicting Call/Put column, decides the bucket.   When the broker
  cost basis is missing, share cost is the average cost of the shares
  still held: in-cycle buys, the assigned put's strike when the share
  delivery has no price and exactly one short put matches, and the
  opening-balance estimate only while that pre-history lot is still
  the current episode. A partial sale reduces the estimate in
  proportion. After the shares go flat, a new buy does not keep the
  old estimate. The Positions list uses `int_opening_balances.opening_qty`
  for that pre-history count. The breakdown says so when the estimate
  is used. Avg P&amp;L on Positions and the strategy rows is the average
  result of closed trades; a spread counts as one, and open trades
  are not in the average. The positions table headers
  are Cost and All-in, each with that definition on the header. On a
  phone the same figures sit under the symbol.
  Pinned by `tests/test_all_in_cost.py`.
- Position Detail reads as one story: the hero (total return, then a
  compact row of realized, unrealized, dividends, win rate, and average
  days — those three dollars are the headline), then the mirror, then
  the Cumulative P&amp;L chart, then the Win/Loss matrix (open, DTE versus
  strike distance), then Position Legs. On a phone the matrix stays a
  column table and scrolls sideways. The note under the
  chart fills in within about 10 seconds; if that read is unavailable
  the note is removed instead of staying on "Reading this chart…".
  What worked follows.
  Premium collected stays on the review card. Groups and Account are
  small chips under the symbol in that hero (one row on a phone). Total
  return stays on the right. A one-line history hint appears only when
  the account was connected after the first fill, and dismissing it
  sticks (`ht-pd-window-hint-dismissed`). The shared history banner
  stays on the other all-time pages.
  Breakdown by Type and the raw log sit behind one Details toggle.
  Gain and loss on this
  page use one green and one red (`--pd-gain` / `--pd-loss`). The strategy
  column that is premium received is labeled Collected.
- Strategy Breakdown re-aggregates per leg under a leg filter. The leg
  path rebuilds rows from `int_strategy_classification` filtered by
  `open_date in_leg_range` instead of using `positions_summary` (which
  is full-symbol and was making the table look frozen on filter).
- `closed_equity_df` leg-filter uses `open_date` overlap, NOT
  `int_equity_sessions.session_id` — under the merged-interval mart the
  pill `leg_id` is sequential per merged chapter and may not equal the
  equity session_id. Old session_id-based filter spilled equity into
  the wrong leg's tables.
- Cumulative P&L chart with equity, options, dividends, total lines + stock price overlay
- Win/Loss Matrix (DTE vs Strike Distance) per strategy. Index
  underlyings use tighter moneyness bins. Equities always use the
  wider bins, including one 0DTE trade, so a stock page does not mix
  two header sets. The 0DTE DTE row stays. The matrix starts
  closed. The headline win rate is the Positions list count from
  `positions_summary`: a vertical is one result when each short pairs
  with a mutually nearest long, and an uneven or ambiguous day is one
  result. On a same-day expiry, distance then the credit wing
  (long above a short call, below a short put) picks the match. A short
  that has any same-day long of that type stays a spread; only surplus
  longs stay Long Call or Long Put. The If-held table shows that pair
  as one row.
  Same-day 0DTE call buys and put buys stay Long Call and Long Put,
  including on Overview and the weekly email. A same-day close still
  shows an If-held dollar (the fill versus the settlement close) when
  the price path is a single day. A same-day close is graded for If-held
  only when that price row is the final close
  (`close_is_final`), which the loader sets for prior dates and for
  today only after 4:15pm ET. Each same-day round trip is graded on
  its own quantity. Expirations are not trades. Credit-spread "% kept"
  uses the net credit.
- Expandable raw trades per leg (click arrow to see underlying transactions)
- KPIs recalculated per-leg when filtered
- Strategy breakdown table filtered by leg
- Orphan options grouped into non-overlapping "options only" legs (mart owns
  the gap-id assignment; old Python had ordering edge cases that produced
  duplicate negative session_ids in rare cases)
- Short position handling in equity P&L (call assignments selling more shares than held)
- Snapshot market value nulled out when leg-filtering (prevents cross-leg inflation)
- Cumulative columns re-zeroed per-leg so chart starts at 0
- Covered Call classification requires >= 100 shares (`int_strategy_classification`)
- `_date_to_leg` prioritizes equity sessions over orphan sessions

**Orphan tenancy + reconciliation (critical):** If Schwab synced **before** the user linked `user_id`, history can sit under **`user_id = NULL`** and later fills under **the same masked `account` + real `user_id`**. Marts partition `(account, user_id)` → buys and sells **split**, producing **\$0 dividends / \$0 KPIs while the chart is non‑zero** and tripping the **admin reconciliation invariant** (Strategy breakdown vs breakdown-by-type vs chart terminal). Fix is staging backfill in `stg_history` / `stg_current` / `stg_account_balances`; regression test **`dbt/tests/no_orphan_user_id_per_account.sql`**. Details: `.cursor/rules/position-detail-orphan-tenancy-reconciliation.mdc`.

**Opening balances + classification accuracy (Aug 2026 audit):** SnapTrade/Schwab
only backfill a limited transaction window, so a long-tenured trader's positions
routinely start MID-POSITION (buys predate the window) — 92 positions across 4
users at audit time. **`int_opening_balances`** infers the missing opening
share count per (tenant, account, user, symbol) with provable arithmetic
(`greatest(current − net_history, −min_running, 0)`, all today-unit
split-adjusted; symbols with `equity_sell_short` fills or no history rows are
skipped) and prices it on a confidence ladder: broker cost basis when the
position is still held (exact, keeps the open-session realized formula
consistent) → market close at the window start → first-fill price.
**`int_opening_cash`** is the account-grain sibling: day-1
`account_value` is the missing deposit (wealth exclude-transfers), not a
synthetic `stg_history` fill. **`int_equity_fills`**
is the canonical equity fill stream — real fills UNION synthetic openings with
split adjustment applied CENTRALLY (today's share-units) — and every
running-quantity consumer reads it: `int_equity_sessions`,
`int_closed_equity_legs`, `int_dividend_events`, `mart_daily_pnl` (via its
`opening_daily` UNION), `mart_benchmark`, and the coverage CTEs in
`int_strategy_classification`. The quantity is provable; only the COST is an
estimate — Position Detail renders a "history starts mid-position" disclosure
banner (`opening_balances` context, `POSITION_OPENING_BALANCES_QUERY`) naming
the pricing method and linking the CSV-upload path to replace estimates with
real fills. Strategy classification judges coverage **as of the write date**
(`coverage_at_write`: split-aware contracts × 100 vs shares held at open + 3-day
buy-write lookahead). Current holdings do not flip the label. Synthetic
opening-balance fills count at write even when dated after it (they are
pre-window shares, dated "day before first fill" as a sort key). An equity
session is labeled `Covered Call` only when at least one overlapping sold call
was write-date covered (plus the ≥30% covered-days test) — otherwise a later
stock lot + a naked short call splits into Covered Call (equity) AND Naked Call
(the contract). Labels partial coverage (`Partially Covered Call`),
detects diagonals (`Diagonal Call/Put Spread` — live longer-dated long cover
outside PMCC windows), straddles/strangles, pairs verticals by lifetime overlap
(not just ±7d legging), and folds <25-share tracker lots (was ≤1) into the
dominant option strategy. Regression tests:
`dbt/tests/no_unexplained_negative_running_equity_qty.sql`,
`dbt/tests/covered_call_has_coverage_at_write.sql`,
`dbt/tests/tracker_lot_folds_into_option_strategy.sql`. When adding a new
strategy label: update the FIVE template color maps (`position_detail.html`,
`positions.html` ×2, `accounts.html` ×2) and check the dividend-rank CASEs
(macro + `DATE_FILTERED_QUERY`) if the label should ever receive dividends.

**Stock splits (critical):** Schwab ships `stg_history.quantity` in the **share-units that existed at the fill time** — pre-split for old buys, post-split for new sells. The broker snapshot (`stg_current`) is always in **today's** share-units. Without explicit split-adjustment, FIFO cost basis on a buy → split → sell mismatches units and produces **massive phantom realized losses** (XLU May 2026: $-65,925 phantom on a position whose real realized was +$1,822.50). Splits land in `daily_split_events` (loader: `current_position_stock_price.py`) → `stg_split_events` → `int_split_factors`, then JOINed and applied to quantity in `int_equity_sessions`, `int_closed_equity_legs`, `int_dividend_events`, and `mart_daily_pnl`. Cash flow is split-invariant. Regression: `dbt/tests/equity_running_qty_matches_snapshot_after_splits.sql` + `tests/test_stock_splits.py`. Details: `.cursor/rules/stock-splits-share-unit.mdc`.

**Verification:** Never ship Position Detail / `mart_daily_pnl` / `_build_chart_from_daily_pnl` changes validated on **one symbol only**. Always check at least **one dividend ETF** (JEPI‑class), a **mixed equity+option** position, **multiple tenants/accounts**, and — if the change touches running share counts — at least **one symbol with a known split during the user's window** (XLU is the canonical regression case).

Known issues:
- Heavy Python computation: `_build_chart_from_daily_pnl` iterates every row to compute
  running average-cost equity P&L. This is stateful and hard to move to dbt, but is a
  performance concern for positions with years of daily data.
- `_build_option_matrices` uses nested loops over DTE/strike buckets in Flask.
- Pre-snapshot option P&L shows only cash flows (no mark-to-market). This means a dip
  when a LEAP is purchased that recovers once snapshots begin. Acceptable tradeoff.
- Position detail now lives in its own module `app/position_detail.py`
  (~2,600 lines incl. the tag routes) with the chart machinery in
  `app/pnl_charts.py` — see "Code Organization" below for the Aug 2026
  routes.py split.

### Home (`/`, `/index`)
**Status: Working. Public landing page; logged-in users redirect to Overview.**

Logged-out `/` is a banded marketing page (`app/templates/landing.html`,
catalog in `app/marketing_videos.py`). The hero reuses the `/go/real-pnl`
layout (class `ht-home` plus `ht-real-pnl`): copy on the left, the
covered-call Lottie (`marketing/covered-call-scroll.json`) on the right,
with the same blue wash, rounded clip, navy backing, and soft right and
bottom fade. The H1 stays "Watch the trading mirror" in plain white.
The lead is "Connect a brokerage and open these same pages on your own
history." CTAs sit side by side: "Start your 30-day free trial" and
"Explore live demo". One small-print line under them: "No credit card.
New to options? Start learning free". The nav already has Sign in, so
the hero does not. How it works sits directly under the hero on the
`.ht-band-how` gradient: the 2:30 walkthrough (`NpU79Lwkdn4`; poster is
`app/static/marketing/walkthrough_poster.webp` at 1920 and 1280 via
srcset, not the YouTube still, which shows account-wide totals;
the youtube-nocookie iframe is created only on click; nothing autoplays
on load) is large on the left, and the three steps are on the right.
The sync, privacy, and share-card paragraph is small print at the bottom
of that section. The old four-item proof band is gone. The live demo is
the outlined card on navy, button "Explore live demo". Positions is a
large chart on the left (eyebrow "Positions"), copy on the right, and
the if-held table full width. "Here's what you'd catch" keeps all five
tabs and has no trial button of its own. The blue trial strip sits
directly under it ("30 days free, no credit card" and "Create free
account"). Then, with a 72px navy break between content sections: two
closed trades (wider, on the gradient), covered-call income (visual on
the right, still `catch/rklb.webp`, still opens the Covered-call runs
Short, eyebrow "Covered calls"), which strategies (visual on the left),
the fit matrix (large on the right, eyebrow "Strategies"), and Learn
options (same phone frame, on the gradient). Product stills stay wide
on a phone; Learn options keeps its phone frame. The final band is flat
`#5b8cff` with "Start your 30-day free trial, no credit card" and
"Explore live demo". The public footer says "Explore live demo".
Clicking a still opens that Short in a lightbox, at least 360px wide
on a desktop and the full width of a phone. Options 101 uses the same
lightbox; its poster is the Short, at least 360px wide on desktop and full
width on a phone. Catch stills (ONON, RKLB, the BE buyback, the BE swing, win
rate versus return) come from `CATCH_STORIES` in `app/marketing_videos.py`.
Each still's YouTube id lives in `CATCH_STORY_VIDEOS`. "Watch the story" renders only when `CATCH_STORY_VIDEOS_LIVE=1`; unset hides the links and leaves the band complete. A Real
trades band plays the ONON and RKLB stories wide.
The short-section posters are those stills: the
cumulative P&amp;L on BE trades (`app/static/marketing/pnl_real.webp`,
caption "Founder's account · BE"), the if-held summary, and the fit matrix
(`app/static/marketing/`). The catalog still lists the masked win-rate
still for the covered-call step; the home section renders the RKLB catch
still instead. Strategy cards stay their own
band. The day-by-day chart is that still of BE trades from April to
September 2026, with trade-day markers, not the demo AMD crop. Those crops do not show
ORCL, CFLT, or the Earnings or Admin tabs. Options 101 and the full-width
trial close stay. The Options 101 step links to `/learn` only when that
exact route exists. On `/go/real-pnl`, the page padding that clears the
feedback button applies only from 992px up, so a phone does not keep a
dark strip on the right.

There is no separate dashboard page — Overview is the authenticated home.

### Learn (`/learn`, `/learn/<slug>`)
**Status: Working. Public Options 101 series. No login.**

Logged-out nav and footer link here. Logged-in users can open the same pages.
The signup card at the bottom is for logged-out visitors. The button is
**Create a free account** (`data-ht-cta="create-account"`). The note is
“Learning and paper trading are free. Your 30-day trial starts when you
connect a real brokerage.” A signed-in page replaces it with Practice, then names Positions and
Connect a brokerage. The 30-day trial starts when a real brokerage
connects. Practice dates include the year when that date is not the
current year. The covered-call replay total adds only the lines that
belong in it (the option result, and the rise above the strike, are
shown and are not added again). The replay page loads Chart.js; the
other Learn pages do not.
Copy and video ids live in `app/learn_episodes.json` (loaded by
`app/learn_catalog.py`). All 10 episodes are published with public YouTube
ids, in series order (the wheel is episode 7, spreads 8, options risk 9).
Each episode shows its length. The Shorts row on `/learn` fades and has
arrows when more cards sit off to the side.
The series page links the playlist
`https://www.youtube.com/playlist?list=PLcVwygMVS3Ig`. Each episode page
is a click-to-play nocookie embed (no iframe until click), with that
lesson’s four Shorts. An episode with no `youtube_id` would still render
as Coming soon: no embed, and the series grid would not link that card.
A published id turns on the Watch link, the nocookie lite embed, chapter
seek, and VideoObject JSON-LD. `published: false` stays out of the
sitemap and is `noindex`. The series page remembers the last episode in this browser
(`ht-learn-progress` in localStorage) and says Continue plus “N of M
watched” once a lesson is done. A lesson is done when the video reaches
90%, when both checkpoint questions are answered, or when Mark as done
is clicked. Finished cards show a check, not only the word Watched.
Signing in from `/learn` returns there (`next=`). Each lesson ends with
a Try it link into `/practice` with the radios already set (a calls
lesson opens a SPY call). The first two lessons use the nearest
expiration and beginner labels. The strike lesson stays on beginner
labels and uses a weekly expiration. From buying and selling on, the
ticket stays at least a week out and uses the intermediate labels. The
wheel and options-risk lessons use a multi-week expiration. It still
buys one option; a lesson about selling says so. The calls-and-puts
checkpoint names both replays. Nothing is placed until
the learner confirms. A logged-out visit to `/practice` explains paper
money and links to sign in (`next=/practice`, and the lesson query stays
on that link) and create a free account; placing an order stays behind
login. That lesson query is kept through the paper-account sign-in and
the onboarding quiz. A paper fill's "See" link opens that paper tenant.
Someone who already has a real brokerage is not told the trial starts
when they connect one. Practice dates include the weekday (`Expires: Fri Oct 2`). On
Positions, a paper buy names the strike and the premium paid. A paper
vertical is one sentence covering both legs, and a
partial fill says Partially filled even after the close.
The beginner ticket says "strike", not "bought at" the strike. A lesson
link stays until `/practice/broker` confirms the paper account, then the
next Practice visit is a fresh ticket. Change it keeps that symbol, side,
expiration, and strike distance. If the lesson's symbol has no price,
the page says so and does not say the ticket was filled in. While the
account check is still running, the page does not say there are no open
orders. A failed check says to refresh and does not offer paper sign-in.
Signed-in accounts other than the shared demo user also keep that blob
in `learn_progress` so it follows them after signup (`/learn/progress`,
GET and POST are limited separately so a save is not crowded out by
the page load). Opening a lesson waits for that saved blob before it
stamps a resume point, and a 0:00 open does not erase a saved spot on
the same episode. The resume line seeks the player; the embed `start`
parameter alone does not.

Replays (`/learn/replay/<slug>`, loader `app/learn_replay.py`, YAML in
`app/learn_replays/`) walk one path day by day and pause on a decision.
The starter set is a long call, a long put, and a covered call, linked
from `/learn` and from the matching episode. After a replay, Next is the
other replay of that lesson, or the next episode. The link redirects, so
a long-option replay does not print the next lesson's slug. The covered-call chart
says the solid line is the option only; the total also includes the
shares. Prices are labeled
illustrative: `stg_daily_prices` holds public closes, but option marks
are tenant-scoped and are not copied onto this public page. "Premium"
is only the money a short option collected. Yes on the checkpoint stores
the slug in `learn_progress.replays` (and localStorage) and paints a
check on `/learn`. No points.

### Campaign landing (`/start`, endpoint `campaign_start`)
**Status: Working. Ad destination. Logged-in visitors redirect to Overview.**

Separate from the homepage so a Reddit test can be measured on its own.
Copy is the mirror (broker number vs the trade sequence), 30 days, no card.
The page walks the product in order: the trades behind one number, one
symbol marked every day (equity and options, both with realized gains),
that position written out trade by trade, the trader profile, and the
strategy-fit matrix.
History is whatever the broker still has (often a year or two) plus an
optional CSV — the page does not promise five years. Visits, signup clicks,
demo clicks, and signups land in `campaign_events` (`app/campaign.py`); each
click also stores which button (`place`: hero, trades, chart, story, profile,
fit, close). The cookie is stamped onto `users.acquisition_*` at signup.
Admin overview shows the funnel, including who actually connected a broker
or uploaded a CSV, and which button was clicked.
`REDDIT_PIXEL_ID` adds PageVisit on `/start` and SignUp after signup.
`REDDIT_CAPI_TOKEN` posts those events to Conversions API v3; the server
`metadata.conversion_id` is the pixel `conversionId`.
Checklist and creatives: `docs/REDDIT_ADS.md`.

Message-test landings are `/go/learn`, `/go/real-pnl`, and `/go/mistakes`
(`app/go_landings.py`). Each is noindex. Learn and Mistakes stay short:
headline, one-line subhead, **Create free account**, a trust line (free,
no card, read-only SnapTrade, major brokers), then only the proof for
that ad. Learn is free lessons plus paper trading (free forever).
Mistakes leads with the founder's BE covered-call buyback (−$2,357),
then the ONON early close. On those two the live demo is a text link,
**Try the live demo**, and the same Create free account button repeats
at the bottom and as a sticky bar on phones only after the hero button
scrolls away. `/go/real-pnl` is the Monday ad page
(`app/templates/go_real_pnl.html`): left-aligned headline "Discover the
truth behind your trading", side-by-side **Create free account**
and **Explore live demo**, the free/trial line under the buttons, and
a looping Lottie of the covered-call runs screen (`app/static/marketing/covered-call-scroll.json`, a 16:10 desktop window of the product UI from Short `u_YWl5fKEjo`). The window fades into the page on the right and bottom (a long cosine ramp), with rounded corners so the navy backing does not square off the top-left. A `#5b8cff` wash sits behind it along the left edge and across the top, and is gone before the nav. Overview, Real trades, Positions, Strategies, Pricing, and FAQ use the How it works gradient. Positions puts the video on the left. CTAs match the nav button. The trial strip under the steps is the footer blue, with “30 days free, no credit card” and Create free account. A navy break sits between that strip and Pricing, and between Pricing and FAQ.
Below that: the BE cumulative chart, ONON and RKLB catch tabs only,
a mid CTA, the position story (long-form `VssdUIrHcjs`, the full-length
pair of the if-held Short, muted and playing only while that section is
in view), the fit matrix, the homepage How it works block (including
`GZ3mPiagkLo`, without the strategy caption or the sync/privacy note),
a compact pricing blurb, and the FAQ accordion. Nav on that page is the logo
and Create free account. The risk disclaimer is the footer line, once.
Stills leave account totals and share counts off. Signup `?route=`
repeats that page's stored headline and subhead. On `/go/real-pnl` the
hero H1 is its own line; the stored headline (Open Graph title and the
signup echo) stays "What did your covered calls really make?". `?v=`
swaps an allow-listed headline for that stored sentence; `rolls` and
`runs` still record on `/go/real-pnl` and the hero shows the approved
H1 either way. The slug and variant stick on `ht_touch` and
are copied to `funnel_events` and `users.acquisition_landing` at
signup, beside the UTMs and `rdt_cid`. `/go/learn` sends signup to
`/learn`. Learn and Mistakes keep the marketing header (logo, Sign in,
sign-up) even when a session exists; signed-in visitors get **Go to
your dashboard** and do not see the app nav or the broker-data bar.
`/go/real-pnl` does not show Sign in or Go to your dashboard.
Logged-out public pages also record page views, CTA clicks, scroll
depth (25/50/75/100), time on page (visible-time buckets 5, 15, 30,
60, 120, and 300 seconds), and public video plays. A page view is
inserted with `client_beacon` FALSE and counts once the browser posts
`client_seen`. That post is an inline script at the top of `<head>`
on logged-out funnel pages (`_funnel_seen.html`, same paths as
`_is_public_path`), using `navigator.sendBeacon` and falling back to
`fetch` keepalive. The route is CSRF-exempt. `funnel.js` still records
scroll, time, clicks, and video plays, and it skips `client_seen` when
the head script already set `window.__htClientSeen`, so a visit does
not spend the beacon rate limit twice. `funnel.js` is a deferred
script ahead of the Bootstrap bundle and the hero Lottie file (that
file is `defer` too, on `/` and `/go/real-pnl`), so scroll tracking
does not wait on either download. The load-time scroll read is
scheduled with `requestIdleCallback` (`requestAnimationFrame` when
idle is missing) so it does not measure the page inside that handler.
Flash toasts wait for `DOMContentLoaded`, after the deferred Bootstrap
bundle; `defer` on an inline script does not. A client with JavaScript off never beacons. Ad pixels and Conversions API stay off
on DNT/GPC, on internal traffic (`?ht_internal=1`, the `ht_internal`
cookie, internal IPs, owner accounts), and on bot user agents; those
first-party rows still write. `REDDIT_CAPI_TEST_ID`, when set, adds
`data.test_id` to every v3 CAPI body for Event testing and must be
removed after. Admin → Analytics is `/admin/analytics`, two tabs.
**Paid** (default) counts only the live campaign: page views on
`/go/real-pnl`, scroll marks and time-on-page buckets on that path,
`signup_completed` rows whose landing or `utm_campaign` is `real-pnl`,
and **Where they went** — `cta_click` button labels already logged by
`funnel.js` on that path, plus a `video_play` row as `video:<id>`.
Paid counts start on `PAID_CAMPAIGN_START` (2026-10-05, America/New_York,
the Reddit ads launch). Today / 7 days / 30 days clamp their start to
that day, and By day does not list earlier days. The Product tab does not.
**Product** is the wider report that used to sit on this page: visitors
and top pages, each landing's visitors → CTA → signup → first lesson →
paper → broker → paid, referrers, and the 30-day step ladder (signups
per day, funnel, YouTube, source × campaign). That ladder stays off
the Paid card. Admin Overview's `/start` funnel is unchanged. The window is today,
7 days, or 30 days. Scroll reads existing `scroll_depth` rows (a visit
that reached 75% also has 50 and 25). Time is empty until a visit sends
a bucket. The page drops bots and crawlers (user agent), page views
with no JavaScript beacon (older rows with a NULL beacon flag still
count), and internal traffic: `?ht_internal=1` (sets the `ht_internal`
cookie), `INTERNAL_IPS`, and owner or test accounts — `cameron`,
`cameron3`, `happycameron`, `testingcameron`, `testingcameron1`, plus
`ADMIN_USERS` / `INTERNAL_USERS`. A visit is dropped when it is stamped
in `funnel_internal_visits`, when any row on that `visit_id` carries
one of those accounts, or when any row on that visit is a bot, so a
page view logged before login and a later beacon from a headless
session do not stay in the count. `demo` stays public. The bot pattern
treats `bot` as the end of a token, so `Googlebot` / `Applebot` /
`bingbot` / `redditbot` match and a word like `bottom` does not. Preview
fetchers that never run JavaScript are bots too (`Embedly`, Snap URL
Preview, WhatsApp, TelegramBot, Discordbot, LinkedInBot, Slack-ImgProxy,
`meta-externalagent`, GPTBot, ClaudeBot, PerplexityBot, Bytespider,
AhrefsBot, SemrushBot). Reddit's in-app browser stays human. A bare
`Reddit/Version …/iOS …` user agent is a phone. On the Paid tab the
old "N visits were left out" sentence is a collapsed disclosure, same
launch date and range as the rest of the card: one reason per visit
(Bot, then Our own traffic, then Left before tracking loaded, with
`Reddit/` and Other under that last bucket) and the top 15 left-out
user agents (about 120 characters) with device and reason. The list
does not show IP, email, click id, or visit id. A stored user agent is backfilled;
rows that never saved one stay in the count.

### Trader Profile (`/story`, endpoint `trader_story`)
**Status: Working. One story: headline, then right now, then the rest behind disclosures.**

Runs the position-review engine over the user's whole history and folds the
per-symbol fingerprints into one profile. The headline is the identity
sentence plus symbols, trade days, currently held, and since. The main
card is the recurring **On the clock / Last week** loop (`app/story_loop.py`)
in one card, so the profile is worth opening again: on the clock lists
open options inside 14d (spreads grouped) with the live mark (`+$450 · 3d`).
The headline counts the rows on the card. When some of those expiries
sit outside the usual roll or close window, it says how many of the
listed options are inside it. When more than eight are inside 14 days,
it says how many of that book are shown.
Profile summary, execution review (with the early-exit swings), notable
positions, performance by style, and year by year are closed disclosures.
**Collected** on the income book is premium received. Hero "currently held" is unique
Open symbols from `positions_summary` (same grain as Overview's strip), not
the review-engine `open_stories` count. Each watch runs the same
insight picker (`_collect_watch_insights` / `_pick_watch_insight`):
leftover-vs-expiry at this structure × this DTE, leftover on this
symbol, hold-later / close-earlier vs other shorts, roll/expire rate
at this horizon, rare-to-hold-this-far, live mark vs leftover, credit
size, then bookkeeping. Highest score wins; hold-later + leftover
compose when both independently clear. Numbers are never invented;
"naked call" only when `positions_summary` has an open Naked Call and
no covered-call label. Last week
reports fills/rolls/premium vs the median completed week and whether that
looked like them. Last week's fill count uses the same placed-trade
filter as the year rows and busiest day: dividend reinvestments,
dividends, and cash transfers are not fills. A last-week roll is a same-day close and open of the
same option type and contract size; a 20-lot close beside a 10-lot open stays two trades.
A spread opened and closed the same day is not a roll. Last week's Expired count is short
contracts that went to expiry; a long expiration is not included.
The week label includes the year when that week is not in the current
year. Performance by style has a total row of the displayed whole-dollar
P&L. Year-by-year premium and long-option cost use those same whole
dollars when the raw year sum is the income or directional book. Those two sit in the one Right now card. The lifetime
books, execution review, notable positions, style scoreboard, and
year-by-year rows are the disclosures under it. Details in
"App-shell UX layer" under Code Organization.

### Positions List (`/positions`)
**Status: Working. Same story order as Position Detail and Overview.** Entry point to position detail.

Lists all positions with strategy tags, P&L, status. Links to position detail.
Pagination in Python (`per_page = 25`).

Story order, top to bottom: the headline (total return, realized, unrealized,
win rate), then the positions table (one row per account and symbol, filters
in that card), then two collapsed disclosures — by strategy (the pager) and
the breakdown (counts and P&amp;L by strategy). Premium received is labeled
Collected. The symbol-table header sticks under the nav while the page
scrolls; it is not an inner 75vh scroller. Words wrap on spaces, so
headers and names such as Trades and Semiconductors stay whole.
A figure like $287,353.26 stays intact in its money column. On a phone
the table stays columns — symbol and account, total return, win rate,
and fills — and the rest opens from More. Money is never abbreviated.

What's working:
- Hero uses the same dark bar as Overview (brand and account filters).
  Total return, realized, unrealized, and win rate sit in that bar.
  "X open rows / Y closed rows" chips **and** the "Across N accounts" line honor
  every active filter (account,
  strategy, symbol, status, subsector, sector, date range). Pre-fix the
  chips read off the unfiltered df and lied about the body. "Open" is the
  list grain (one row per account × symbol × strategy). When unique Open
  symbols differ, a second chip names that count so it matches Overview's
  "currently held" teaser.
- Pagination + symbol-cell links preserve all 7 filter dimensions.
- "No accounts linked yet" copy fires only when the user genuinely has no
  linked accounts. Connected-but-empty users get a "data is pending"
  message instead.
- Quick Stats Winners shows raw `num_winners`, not the buggy
  `total_trades * win_rate` derivation that over-reported by 2-3x.
- P&amp;L by Strategy is a stacked realized vs unrealized bar (dividends
  count as realized so the stack still equals headline total P&amp;L).
- Date-filtered view (DATE_FILTERED_QUERY) uses the same realized /
  unrealized split and same status logic as the positions_summary mart;
  pre-fix the date view emitted a 3rd "Mixed" status the all-time view
  never showed, and derived realized_pnl from total_pnl by status which
  collapsed open-equity-with-interim-sells P&L into unrealized.

Architecture:
- Dividend attribution rules live in
  `dbt/macros/attribute_dividends_to_strategy.sql` (single source of
  truth). `dbt/models/marts/positions_summary.sql` calls the macro.
  The runtime DATE_FILTERED_QUERY in `app/positions_page.py` mirrors the macro
  output in inlined SQL (it has to — start/end dates come from the URL
  at request time, after dbt has finished building). `ATTRIBUTION_INVARIANT`
  comments in both files cross-reference; integration test
  `test_date_filtered_at_full_window_matches_mart` (set `RUN_BQ_TESTS=1`)
  pins them together.
- Buy and Hold → Dividend reclassification is a yield test, not "any
  coupon." A position is labeled Dividend only when dividends are
  ≥ 2.5% of invested capital AND ≥ 15% of the P&L story ($200 capital
  floor), or when dividends are ≥ 40% of (|price P&L| + dividends).
  The old `divs > greatest(price_pnl, 0)` rule labeled every underwater
  stock that paid anything (UFO −$6,571 / $17 dividend). Invested
  capital is `int_equity_fills` buy cash GREATEST the live snapshot
  cost basis. Pinned by `dbt/tests/dividend_strategy_is_real_yield.sql`.

Known issues:
- DATE_FILTERED_QUERY is still ~150 lines of inlined SQL in app/positions_page.py.
  Can't be a pure dbt mart because of the runtime parameterization, but
  the dividend-attribution complexity now lives in dbt.

### Symbols / Daily P&L (`/symbols`) — RETIRED (Aug 2026 surface audit)
**Status: URL 301s to `/positions`.** Position Detail answers everything it
did, one symbol at a time, with the tab strip for flipping between symbols.
`app/symbols_page.py` survives only as the home of the shared
`TRADES_QUERY` / `CURRENT_POSITIONS_QUERY` (consumed by `/accounts`) and
the `/api/nav/symbols` Cmd+K endpoint.

### Strategies (`/strategies`) — two views
**Status: Working. One story: headline, then the cards or the matrix, then the rest behind disclosures.**

One "Strategies" surface with a view switch (Aug 2026 surface audit):
**Performance** (default, `app/strategies.py`) and **Fit matrix**
(`?view=fit`, the former `/strategy-fit` page — win-rate/expectancy by
strategy × sector/DTE/moneyness, `app/strategy_fit.py` +
`render_strategy_fit_view`). `/strategy-fit` 301s to `/strategies?view=fit`.

Performance reads top to bottom as a compact headline (total return,
realized, unrealized, win rate), then one card per strategy, then —
only after a strategy is opened — three closed disclosures: breakdown
by type, the monthly result with days-to-expiration, and what moves
it (symbols plus by-account). The monthly chart is created when that
disclosure opens, then resized, so the canvas is not measured at zero
width. **Collected** is premium received (`premium_received`, tooltip
"Premium received."). **Net** is collected minus what was paid. Do not
label that figure "Net Premium".

Cards still roll up lifetime performance from `mart_strategy_performance`; monthly context comes from `mart_strategy_trend`. The breakdown by type is equity sessions vs option contracts vs attributed dividends. Equity and options are summed from `int_strategy_classification` joined through the `positions_summary` display strategy, so a Buy and Hold name the yield test relabeled to Dividend keeps its equity on the Dividend breakdown and off Buy and Hold. Dividends roll up from attributed `total_dividend_income` on `positions_summary`. That mirrors the Position Detail mental model for a single strategy label. Drill-in also shows last-12-month P&L, DTE buckets (options), and **what moves this strategy** — top contributors / drags by share of that strategy's P&L, lots collapsed to one row per symbol. The old per-lot symbol table duplicated Positions (`?strategy=`). The fit view uses the same headline, keeps the matrix as the main content (in-card sideways scroll, sticky names and totals, slide-out cell panel), and puts edge notes plus the narrated read in a disclosure after the matrix.

Tenant isolation: row-level query results go through `_filter_df_by_accounts(...)` before any pandas work, same as `/positions`. Pure `SUM(...) ...` aggregates without an account column rely on SQL `_account_sql_and` only. Failed `mart_strategy_trend` reads are logged instead of silently swallowed.

Symbol links in the concentration list preserve the selected account filter (`?account=`).

**Symbols vs positions (Sep 2026).** `mart_strategy_performance.num_symbols` is distinct tickers inside one account. Summing it across accounts counts position groups (account × symbol × strategy) — the grain `/positions` calls Positions. Cards and the strategy hero use `_population_label`: unique tickers are "symbols" (`STRATEGY_SYMBOL_GRAIN_QUERY` / the concentration list); the summed count is "positions", and it is only shown when the two differ. Fit-matrix row/column "sym" is `nunique` on the raw frame, not the sum of per-cell counts.

The fit matrix scrolls inside `.fit-table-wrap` (visible scrollbar, ~72vh). Strategy names stick left and the strategy total sticks right so a wide sector slice stays usable. The metric toggle (Total Return / Per trade / Win rate / Edge) rewrites cell values and the row, column, and grand totals in the same unit.

**Still could be stronger:** richer narrative on the cards, less request-time SQL (pre-aggregate symbol tables in dbt), DTE breakdown moved fully into the warehouse.
### Connected accounts (`/snaptrade/accounts`) and Settings (`/profile`)
**Status: One story each. Linking, rename, sync, and billing posts are unchanged.**

Connected accounts opens with the count and a **Connect an account** button, then the account list (nickname, sync, disconnect). How sync works, and each account's older-history note, stay closed. The one-time rename step (`/snaptrade/accounts/name-now`) is the same card: names, then **Save and continue**. Skip and Save keep `connecting`, `first`, and `paper` on the processing URL. A paper-first connect shows the same survey as a first real brokerage, then opens Practice. The survey thank-you names Practice, and the processing page goes there even when the paper account has no warehouse rows yet. A paper grant is recognized from the authorization brokerage when the account institution name is only Alpaca. A later real brokerage still shows that survey if it was never saved or skipped. Blank nicknames do not flash that names were saved. A connect or sync must not replace a nickname the user already saved (`display_nickname` on the SnapTrade row and on `broker_tenants`). Settings shows that nickname. A CSV-only account is on the same Connected accounts list, with its nickname and an Uploaded CSV label, and it has no SnapTrade sync button. The hero account count already included it. Hide account names on screen (`user_profiles.privacy_mode`) is an admin recording control in the Admin menu and masks names as Account N only for that admin. A non-admin's stored flag is ignored and cleared at startup. That control is separate from Private from HappyTrader admins.

Settings (`/profile`) opens with the person and the account / upload / broker counts, then the tab. Overview leads with connected accounts and the connect button. Accounts & data leads with sync and connect; groups, labels, and uploads stay closed (`#account-groups` still opens the groups disclosure). Plan & billing leads with plan status and the subscribe or portal button. Trial copy is **30-day free trial, no credit card**, and before a real brokerage is connected it says learning and paper trading are free and the 30-day trial starts when a real brokerage connects. Login & security keeps email and password open; delete account stays closed. Account deletion holds the cluster-wide seed-write lock from raw-table purge through the Postgres cascade. Inline and deferred SnapTrade writers discard every fetched frame when that account row is gone, and a CSV upload re-checks tenant ownership after entering the same lock; this prevents an in-flight sync or parsed upload from resurrecting purged history. The account picker is not on these pages.

### Accounts (`/accounts`) — two views
**Status: Working. One surface for per-account performance AND value/composition.**

**Performance** (default, `app/accounts_page.py`): per-account KPI cards,
P&L-earned charts, windowed KPI cards, Net deposits KPI, Fees KPI (Sep
2026 — lifetime/period sum of `mart_wealth_daily.fees_today`, the same
corrected source as Value & composition's income panel; re-windows
client-side via day-events like Net deposits, hidden when $0).
Breakdown tables list positions active in the selected range with
**lifetime** Stock/Option/Dividend/capital (do not feed Daily Review's
``week_start`` into attribution — that mixed full-to-date open P&L with
lifetime dividends under a 1M/3M label).
The **P&L by Strategy Over Time** chart is the same daily mark-to-market
walk as Cumulative P&L (`_build_account_chart_from_daily_pnl`), bucketed
by primary strategy per `(tenant_id, symbol)`. Do not attribute open
groups to today — that dumped lifetime unrealized onto the last date and
made a buy-and-hold account look like a cliff.
**Value & composition** (`?view=value`, `app/wealth.py` +
`render_wealth_view` — the former `/wealth` page, merged Aug 2026 surface
audit; `/wealth` 301s): reads `mart_wealth_daily` (account_value / cash /
equity / options per day, plus cumulative dividends / interest / fees).
Stacked-area chart of composition with a total line; hero shows allocation
+ change-over-time. While a U.S. session is live (or after the bell before
the next morning), the as-of date is Overview's `_snapshot_as_of_date` —
not the unfinished mart-today row — so Value and Overview agree on last close.

**History gap is disclosed, not hidden (Aug 2026).** Broker sync is not a
lifetime or 5-year archive: we *request* up to 1825 days; SnapTrade clamps
to whatever the broker still has on file (often ~1–2 years of trades).
Daily values start even later — the first SCD2 snapshot after connect.
Accounts Performance (All range) and Value & composition (EVERY range —
Sep 2026: the hero used to carry this as a quiet one-line caveat that
never appeared at all on Value's non-"All" default) share a quiet,
dismissible note with Positions (All time), Position Detail, Strategies,
Strategy fit, Sectors, Trader Profile, and Insights
(``_history_window_note.html``, localStorage key `ht-history-note-dismissed`)
that the record is complete from the date the account was **connected**
(`broker_tenants.created_at`, not the brokerage open date), with a CSV link for earlier years. Sync copy on
profile / get-started / snaptrade_accounts must not say "~5 years". CSV
fills in *trades*; it cannot recreate daily balances before snapshots started.

**Deposits & withdrawals toggle (Aug 2026).** Deposits/withdrawals move
account value without being trading gains, which distorts "how am I doing"
on balance-based surfaces. External cash movements are now CAPTURED (they
were previously dropped): SnapTrade `DEPOSIT` / `WITHDRAWAL` / `CONTRIBUTION`
/ `INTERNAL_CASH_TRANSFER_IN` / `INTERNAL_CASH_TRANSFER_OUT` activities map
to `action = 'cash_transfer'` / `instrument_type = 'Cash Event'` in
`stg_history` (deposit +, withdrawal −; `TRANSFER` /
`DISTRIBUTION` stay dropped — they can be SHARE transfers or ambiguous
income). Cash-only **`JOURNAL`** (no ticker, non-zero amount) is a
deposit — Schwab CSV `Journal` and SnapTrade `JOURNAL` both map that
way (Emmory `$500` `JOURNAL FRM …852`). Share journals keep a symbol/qty
and stay dropped. Schwab CSV uploads also use **`Funds Received`** and **`MoneyLink
Transfer`** for external cash — those map to `cash_transfer` in
`stg_history` (and the upload merge key) so a CSV backfill actually
itemizes deposits. Cash events often have a NULL ticker; `stg_history` must keep
those rows (do not filter with `underlying_symbol != 'CURRENCY_USD'` —
NULL comparisons drop them and the toggle becomes a warehouse-wide no-op). `mart_wealth_daily` exposes `net_deposit_today` +
`cumulative_net_deposits`. The value view's **"Exclude deposits &
withdrawals"** toggle (`?exclude_transfers=1`) subtracts lifetime
``cumulative_net_deposits`` from the account-value line (as-if-you-hadn't-
moved-money) and strips in-window cash flow from the change-over-time
numbers. Two modes, never stacked on one tenant: **itemized** (at least
one `cash_transfer` on or before the first snapshot — e.g. Emmory CSV)
uses Σ those rows, so the exclude line on day 1 is account value minus
real deposits (pre-snapshot trading P&L stays); **fallback** (no such
rows) treats day-1 account value as inferred opening cash
(``int_opening_cash``) so the exclude line starts at $0, then stacks
explicit transfers after that date. `/accounts` adds a **Net deposits** KPI card (its P&L chart was already
deposit-free by construction) that re-windows client-side like Realized.

**Opening cash + later transfers.** Broker activity feeds are a short T+1
window and cash movements were dropped before capture shipped, so most
accounts start mid-life. The first snapshot's `account_value` *is* the
missing deposit **unless** a CSV (or a long broker window) already
itemized the cash-ins. Both mart columns are 0 only for a $0 first snapshot
with no cash_transfer rows.

**Dedup caveat (accepted).** Transfer rows go through the same
`_dedup_history_rows` contract as every other history row: two
value-identical rows (same Date / Action / Description / Amount) collapse
to one. Schwab genuinely re-ships duplicates, so this is deliberate — but
it means two REAL same-day deposits of the same amount with identical
broker descriptions would fuse. Same trade-off trades already accept; do
NOT "fix" it by embedding SnapTrade activity ids in Description (an id
that varies between reads would accumulate duplicates on every T+1
re-read, which is worse).

**Containment.** `cash_transfer` is INERT in every trade/session/option/
dividend model (all filter to Equity/Call/Put/dividend). The one catch-all,
`mart_daily_pnl.other_amount` (feeds the P&L charts), has an explicit
`action <> 'cash_transfer'` guard. Regression:
`dbt/tests/cash_transfer_is_inert_in_trading_pnl.sql` (a cash_transfer row
must be a `Cash Event`); unit coverage in `tests/test_snaptrade_normalize.py`
and `tests/test_wealth_chart.py`.

### Sectors (`/sectors`)
**Status: Working. Headline, then one sector table, then the rest behind a disclosure (`app/sectors_page.py`).**

The page reads top to bottom as total return, realized, unrealized, and
win rate, then one row per sector, then a closed "Inside each sector"
disclosure (subsectors, collected premium, dividends, best and worst).
**Collected** is premium received. A sector name links to that sector's
block (`#{{ sector|replace(' ', '-')|lower }}`); the hash opens the
disclosure so Position Detail sector pills still land. View links to
Positions. Phone rows stack with `data-label`.

The header "Subsectors" count is `(sector, subsector)` pairs (`_sector_rollups`), the same rows the disclosure lists. A name-level `nunique()` under-counts when one label (often Unknown) sits under two sectors.

### Earnings Watch (`/earnings`)
**Status: Working. Upcoming earnings on held symbols (`app/earnings_page.py`);**
gated on `EARNINGS_FOLLOWER_ENABLED`, cross-links to the EarningsFollower
tandem product.

### AI Insights (`/insights`)
**Status: Working. One story: headline, then the patterns, then the rest behind disclosures.**

Reads `positions_summary` mart plus coaching signals, builds a deterministic
brief, then a model narrates it. Follows ARCHITECTURE.md: AI interprets,
doesn't compute. The headline is the exit-timing takeaway (left on the
table, giveback, days past peak, coverage). Patterns are the main card.
Exit timing by strategy and recent closes share one disclosure. The
write-up (generate, regenerate, model) and Ask AI stay on the page; a
saved narration starts closed. Links into a position stay on the recent
closes. "Realized" is the close result. "Given back" is the gap to the
peak, not a second P&amp;L. The headline dollar includes strategies with
fewer than 3 scored closes, in an Other strategies row. The percent
weights only the named rows, unless no strategy has 3 scored closes —
then the percent is the whole book, not 0%. Each row is "N scored of M
closed", and those counts add up to the headline slash (scored closes
over closed contracts). A strategy with closed contracts and zero
scored closes stays in that closed count, on Other strategies.
Displayed strategy dollars add up to that headline. The recent-closes
table lists every loaded gap over $10 (the query keeps the 20 largest)
and totals those visible closes only. A close from another year shows
the year. Ask AI's execution block includes the roll net, the same
dollar the profile card adds into the headline. The saved Ask AI
conversation is whole-book: a filtered page does not show it, and a
filtered question is not appended to it.

Users pick a model from the dropdown: **Included** (Flash, Haiku) vs
**HappyTrader AI** (Gemini Pro, Sonnet, Opus — `tier="paid"` in
`MODEL_CATALOG`). Paid rows appear when the vendor key is set; the add-on
is the spend gate. Add a model by appending a catalog row.

### Admin overview (`/admin`)
**Status: Working.** Operator pulse for “how is the site doing”: plan mix,
broken connections, open feedback, 7-day page use (`usage_events` — logged
from authenticated HTML navigations only, no query strings), broker mix,
weekly signups, newest people. Drill-downs stay at `/admin/users`,
`/admin/users/<id>/activity` (signup date, first and last touch, then a
chronological timeline of pre-signup visit events, milestones, and
in-app `app_page_view`s — Pacific time, no balances),
`/admin/audit`, `/admin/feedback`. Postgres-only so it still loads when
the warehouse is unhappy. Page views (`usage_events`) rank what people
open in the last 7 days (ranked unique people then views; bars are views;
demo excluded;
logged-out Home/Pricing/FAQ count). Non-admins get 404.

**Private from admins.** `admin_hidden_users` (created in `init_db`;
`active` / `opted_out_at` in `_migrate_admin_hidden_users_invite`) is
invite-only. Admin → Private accounts adds a username or email, which
inserts the row with `active` true and hides that person's book from
every admin. The Settings card ("Private from HappyTrader admins")
shows only when that row exists, on Overview and Preferences. The
friend can turn it off, which sets `active` false and `opted_out_at`
and keeps the row, so the card stays ("Off", with Turn on) and they
can turn it back on. A user with no row does not see the card, and
`POST set_admin_privacy` with `enabled=1` is rejected. Hidden-from-admin
filtering applies only while `active` is true. An admin cannot remove
someone or turn privacy off. Adding an invited user who turned it off
turns privacy back on and refreshes the "since" date; adding someone
already on leaves that date. The page lists currently-private
usernames and, separately, invited users who are off — usernames and
dates only, no balances. Unscoped warehouse reads (`tenant_ids is None`) drop those
tenants in `tenant_sql_and` / `filter_df_by_tenant_ids`, next to the
paper exclusion. If that list cannot be loaded, those unscoped admin
reads fail closed to the signed-in admin's own tenants plus the demo
tenant and flash "Private-account list unavailable, try again". They
do not fall open to every account. An explicit tenant list (a normal
user's own scope) is unchanged. The hidden set is cached on `flask.g`
for the request only; add and remove clear it before the next read,
and the warehouse cache key is the SQL predicate, so a new id cannot
reuse the previous result. An admin `?tenant=` / `?tenants=` that names
one 404s, including any tenant outside the admin's own accounts and
the demo tenant when the list is down. Impersonation and the digest
preview 404. The friend's own pages, the demo tenant, and admin-owned
accounts stay visible. This is an application gate, not encryption.
The card writes only `admin_hidden_users`. It does not set
`user_profiles.privacy_mode` and does not change the owner's own pages.
On-screen masking is a separate control, **Hide account names on screen**
(Admin menu only). It applies only while an admin is signed in.
`POST /privacy-mode` from anyone else is rejected, and startup sets
`privacy_mode` false for every non-admin.

### Get Started (`/get-started`) — one onboarding surface
**Status: Working. Broker-first (Sep 2026).** Choosing the paper path
(`POST /get-started/paper`) stores `users.app_view='simple'` and opens
Practice. Signup itself has no view picker, so it leaves the default
`full`. A first SnapTrade connection that is only Alpaca Paper does the
same write. Both skip the write when `app_view_chosen` is true — Settings,
the Simple hold card, and the Full-view prompt set that flag, and a later
paper path must not replace the click. The first real brokerage does not
change the view; if the user is on Simple it sets `full_view_offer` and
the shell shows a one-click "Switch to Full view" (Keep Simple dismisses
it). Simple nav is Practice, Learn, Overview, and Positions.
Full view keeps Practice in the top nav when the only connected accounts
are paper, or there are none. A real brokerage moves Practice and Learn
into the Account menu. `/practice` stays available either way.
Direct visits to Strategies, Sectors, Trader Profile, and AI Insights show a
switch-to-Full card instead of the page. Overview in Simple hides
Execution review, Performance by account, and the trader-profile link.
Daily change stays open under Accounts.
The position review does the same with its profile link. After the close,
Practice review uses the last price at close when a live quote is missing.
While the session is open, a failed or empty SnapTrade per-contract quote
falls back to the live chain bid/ask and the ticket says it is based on
the live bid/ask. Buying power is labelled separately from the paper
account value on Overview.
A paper order shows its brokerage status as soon as it is placed (Accepted,
Pending, Queued for next session, Filled at the price, Rejected with the
reason, or Canceled). An open order also shows how many contracts and the
limit price. While Practice stays open, a visible tab with an open order
polls that status about every 15 seconds, then less often. A hidden tab,
or a page with no open order, does not poll. The status read is cached
for 15 seconds. The confirmation updates in place. Open
orders sit at the top with Cancel. A fill starts one read of that paper
account so Positions can name it without waiting for the nightly sync, and
a Filled toast links to the position. The Positions line is a sentence, not
a P&L row, until the warehouse catches up.
No SnapTrade brokerage yet:
Connect brokerage is the primary CTA (pre-portal interstitial, then
SnapTrade), "I'll do this later" / skip to Overview is secondary, and
CSV is a quiet link for older history. The skip opens Overview with
`?later=1` and a session flag so Positions and the next Overview visit
do not bounce back to Get started. The empty Overview then says no
brokerage is connected yet. A CSV-only user still sees that
empty state rather than the dense profile. The page opened right
after the first-connect survey (`/get-started?from_sync=1`) or a first
CSV (`?from_upload=1`) says "Your data is in" and the primary button
is Go to Overview. Connect another account sits under that. It does
not open the long first-look profile. A later visit to Get started,
with warehouse rows, still opens that profile (`render_first_look_view`
in `app/first_look.py`), and that profile keeps Go to Overview.
Its win rate, average win/loss, profit factor, and busiest month use the
same `group_book_trades` units as Strategies and Trader Profile, so two
same-day, same-expiry spreads remain two results rather than netting together.
Connected but still waiting on data: manage accounts, with Connect
another account first. `/first-look` 301s here. New signups land here.
Cancelling the SnapTrade portal returns to `/snaptrade/accounts` with
an honest "nothing new was connected" message — not name-now claiming
"Connected N accounts". An unchanged account list is still treated as a
successful recovery when a returned account is broken, or when it was
linked in the last 12 hours and has not completed its first sync. That
recovery clears health state and kicks the catch-up pull, so it is not
mistaken for cancel. An older account whose `first_sync_completed`
flag was never set is not that recovery: cancelling the portal says
nothing new was connected, and adding another broker goes back to the
user's data with "<Broker> connected, syncing now." The post-upload and post-sync processing pages
land here on first data.

The SnapTrade Connection Portal callback **starts the first pull in the
background** (`_kick_post_connect_sync`). A brand-new user (no saved
survey, no prior account, no earlier tenant) still lands on
`/sync/processing?connecting=1&first=1` and sees the survey. Someone
who already finished or skipped that survey, or who already had a real
brokerage or an uploaded book, goes back to Settings or Connected
accounts when they started there, otherwise Overview, with a toast
`"<Broker> connected, syncing now"`. Alpaca Paper is not that book.
A paper-only first connect (including the Practice portal) still lands
on the survey, with `paper=1`, and Practice is the page after Save or
Skip. Adding a real brokerage later shows the survey again if they
never saved or skipped it. The quiz decision uses the
accounts and tenants that existed *before* this portal return was
saved (`app/onboarding_gate.py`). Every question on that survey is
multiple-select. The weekly-email toggle and the free-text line stay
as they are. A background pull stamps `last_sync_at` and
`holdings_last_successful_sync` before history is ready; those stamps
must not hide the survey. Only `first_sync_completed` on a real
account means that account is already onboarded. A paper row never
does, even after its first sync. A real account created more than 12
hours ago, or any real account that already existed before this
connect, still skips the quiz when `first_sync_completed` was never
set. `?first=1`
on a later visit is re-checked the same way, so a bookmarked
processing URL cannot reopen the survey. "I'll do this later" (`/overview?later=1`) is unchanged.
The processing redirect and one-time `data_ready` email wait until **every**
active tenant has queryable position or account-balance rows (a tenant row
from connect, or only the first account in a multi-account build, is not
enough). Account balances cover legitimate cash-only accounts that never
appear in `positions_summary`.

After SnapTrade connect, the first 10 users of every brokerage slug
(Schwab, Alpaca, Fidelity, Interactive Brokers, Vanguard, and Empower
included; each slug is its own cohort) see a note: if they choose to
subscribe, six months of Pro is included before the first charge. Applied
at checkout (`EARLY_BROKER_TRIAL_DAYS`, default 180). Optional
`EARLY_BROKER_PROMO_CODE` if a matching Stripe promotion code exists.
The trial applies only to the user's first Pro subscription and is
Pro-checkout-only, so it cannot be regranted after cancellation or
apply to sibling products on the shared Stripe account.
The cohort is stamped on `snaptrade_accounts.early_broker_cohort` at
first insert (`app/early_broker.py`) and kept. Startup backfill stamps
the first 10 users per slug who are not already flagged; it only sets
the flag true, so an existing grant is not revoked when a slug passes
10 users or when a previously excluded brokerage joins the offer. The
banner names the newest early-cohort row's stored `broker_slug` (the
brokerage on the SnapTrade authorization, which wins when it disagrees
with the account's `institution_name`) and says they are one of the
first 10 people to connect that broker. Surfaces: `/snaptrade/accounts`,
`/sync/processing`, `/get-started` / first look. Create the matching
Stripe promotion code before setting the env var (Checkout already
allows promo codes).

### Upload (`/upload`)
**Status: Working. CSV is the older-history fallback; broker connect leads.**
The page opens with Connect a brokerage (SnapTrade). CSV upload parses
Schwab's web export for years the sync didn't include, or a brokerage
that doesn't sync yet. History and current-positions
files are both optional (upload either or both). The account picker is
**tenant-addressed** (same nicknames as Positions, `option value` is
`tenant_id`) so picking an existing account merges into that tenant —
it must not mint a new `manual:manual:<label>` from a nickname. “Create
new account” is the only path that creates an owner-scoped manual tenant
(`manual:manual:<user_id>:<label>`), and even then a typed name that
uniquely matches an owned nickname/account_name attaches instead of
duplicating. An ambiguous shared broker label
(several SnapTrade tenants all named `Schwab Account`) is rejected —
it must not mint `manual:manual:Schwab Account` beside them. Schwab CSV
equity Price is cents (`$58.97`) while SnapTrade keeps the fill Price
(`58.965`); `_dedup_history_rows` collapses those on Amount@2dp so the
same buy is not counted twice. The page lists a collapsed section
per brokerage; Schwab's section (open by default) holds export steps plus
the history / positions file drop, account picker, and submit — copy that
branch when another parser ships. Every other broker is a request
that posts to `/feedback` (prepopulated topic, optional sample-CSV offer,
free-text notes).

### Removed pages (do not resurrect without a product decision)
- **Journal** (2025) — conflicted with "works fully without user input."
  All code and models are gone.
- **Mirror Score / Benchmark / Trade Kinds / Taxes** (2026) — cut in the
  product focus passes; their marts (`mart_benchmark` etc.) still build and
  feed other surfaces.
- **Community** (Aug 2026 surface audit) — feed/follows/public profiles
  shipped flag-off, saw no usage, and argued with the "compare traders to
  themselves" identity. Routes, templates, nav, flag, and model helpers are
  deleted; the Postgres tables (`user_follows`, `community_posts`,
  `community_published_trades`) remain until a deliberate drop migration.
- **Daily P&L `/symbols`, standalone `/wealth`, `/strategy-fit`,
  `/first-look`** (Aug 2026 surface audit) — merged/retired as above; all
  four legacy URLs 301 to their new homes.

---

## Architectural Principles

### 1. Trade-Level Canonical Grain

The canonical grain of the system is **one closed trade**.

All aggregation rolls up from trade-level features.
Not from position-day. Not from strategy-day. Not from account-day.

### 2. dbt Owns Computation

Heavy logic belongs in dbt.

**dbt should compute:**
- Trade-level derived features
- Weekly aggregates
- Pattern detection inputs
- Mirror Score components
- Benchmark-relative calculations
- Strategy classification
- Equity session detection
- Option contract lifecycle

**Flask should:**
- Authenticate users
- Select account scope
- Query precomputed tables
- Render views
- Never perform heavy aggregation

**Current violations (known debt):**
- `_build_chart_from_daily_pnl` in `app/pnl_charts.py`: stateful equity P&L simulation via
  row iteration. Hard to move to dbt because of running average-cost logic, but heavy.
- `_build_option_matrices` (also `app/pnl_charts.py`): nested groupby + loops in Flask.
- `DATE_FILTERED_QUERY` in `app/positions_page.py`: runtime-parameterized analytical SQL (not a
  static mart) — documented rationale exists but still violates the principle.

If logic is found in Flask that belongs in dbt: flag it, move it, document it.

**No `WITH RECURSIVE` in dbt models or macros.** BigQuery allows a recursive CTE only at the top level of a statement. dbt unit tests wrap model SQL in an outer query, so a recursive CTE errors the unit test, skips every later test on that model, and fails the warehouse rebuild (`bigquery_update.yml`) — including the nightly run. Running average-cost and other row-by-row state belong in window functions (reset an episode when quantity goes flat, then `exp(sum(ln(retain ratio)))` to scale older basis). Do not use scripting or a JS UDF for that walk. `tests/test_no_recursive_cte.py` fails CI if any `*.sql` file under `dbt/models` or `dbt/macros` contains `with recursive`.

**Before pushing dbt changes** (avoids learning errors only in prod): with `~/.dbt/profiles.yml` and network, run
`cd dbt && ../.venv/bin/dbt parse && ../.venv/bin/dbt build`, or `scripts/dbt-validate.sh` (same). `parse` is fast and offline; `build` must succeed against BigQuery. If a snapshot fails on the first `build` but succeeds on `dbt snapshot --select <name>`, re-run the full `build` once (rare BQ/dag race).

### 3. Multi-Account Is Required

Users trade multiple accounts. All logic must:
- Scope by `tenant_id` (the isolation key; display `account` labels collide)
- Support "All Accounts" view
- Avoid assuming single-account structure

Users can **group** accounts (kids / sara / 401ks) on Settings → Accounts & data.
Membership is many-to-many on `tenant_id`; `?groups=` is the union of selected
groups' members, then intersected with `?account=` / `?tenant=` / `?tenants=`.
The Account control lives in the page header of surfaces whose data
follows the account scope (not the top nav). It lists nicknames only
(no broker masks or account numbers) and is hidden when the user has
one account. It writes `?tenants=` so a filtered view stays shareable.
A cookie (`ht_tenants`) restores that URL on a later visit that has no
account query. An explicit `?tenants=` / `?tenant=` / `?account=` on a
link wins and does not overwrite the cookie. `?scope=all` (Reset)
clears the cookie and the filter. Groups stay a multi-select on the
page toolbar, to the left of the other filters, with Apply and Reset.
Account values are `tenant_id` (`?tenants=`). Groups always lists every
group (picking an account must not hide the others). Selecting groups
limits the account list to members.
With two or more accounts and no groups yet, the Groups slot is a quiet
"Group accounts" link to Settings → Accounts & data (`#account-groups`) —
not an empty dropdown. Never key groups on the SnapTrade `"Schwab Account"`
label. In-page links (status pills, movers, pagination, Cmd+K, the logo)
must keep `?tenants=` / `?groups=` via the `scoped_url` template global —
plain `url_for` drops the picker. Reset links use `url_for(..., scope='all')`
so they clear the saved account filter as well as the query. Drill-ins to
one physical account use `tenant=<tenant_id>`, never the colliding display label.

### 4. Performance Rules

Page speed matters.
- No heavy queries in request handlers
- No per-request aggregations over raw trade tables
- Always read from precomputed marts
- Optimize for weekly read performance
- Market data comes from `stg_daily_prices` in BigQuery (not live yfinance calls)

**Query-cache lifecycle (Aug 2026).** Every user-facing BQ read goes through
`cached_query_df` (`app/query_cache.py`): per-worker L1 TTLCache (10 min) +
shared Redis L2 (`ccwj-query-cache` on Render, `QUERY_CACHE_REDIS_URL`, TTL
24h — default `QUERY_CACHE_REDIS_TTL_SECONDS=86400`). The long L2 TTL is safe
ONLY because the cache is explicitly flushed when the data actually changes:
`bigquery_update.yml` and `prices_refresh.yml` end with a
`curl -fsS POST https://happytrader.me/internal/cache/flush` (`X-Cache-Flush-Token` =
`CACHE_FLUSH_TOKEN` secret, set both as a GitHub secret and a Render env
var). A non-2xx fails that job. The old `ccwj.onrender.com` host 301s here,
and curl does not follow it. The warehouse rebuild also passes `?ready=1` so users whose
every active tenant now has position or account-balance rows can get the
`data_ready` email (dedupe `email_sends`; skip tenant-only or partial
multi-account builds). The evening prices
flush must not, or a user still waiting on their first rebuild gets a
false "your data is ready." The Flask-Limiter store uses
`RATELIMIT_STORAGE_URI`, else the same `QUERY_CACHE_REDIS_URL`, else
`memory://`. The endpoint (`app/cache_ops.py`) clears the cache and warms the
hottest per-user query sets in a background thread — Overview (full batch,
including `/overview/below`), Today, Positions (all-time), Accounts
(plus the `acct_chart` payload), Trader Profile, and the top open Position
Detail symbols, per user with linked tenants plus one unscoped (admin)
pass. Users with a handful of accounts also get each tenant warmed so a
`?tenant=` click is a cache hit. If you change any of those queries' SQL
construction, keep the view and the warmer reading the same builder
(`build_daily_review_batch`, `accounts_query_batch`,
`position_detail_query_batch`, `story_query_batch`) or warming silently
stops matching. The warmer stamps a Redis sentinel so the skeleton shell
skips on the next navigation. New page queries should use `cached_query_df`
(or `_bq_parallel`, which wraps it) — a direct `client.query().to_dataframe()`
in a request handler bypasses the whole cache and re-pays 1-5s per load.
The BigQuery client itself is memoized process-wide (`get_bigquery_client`)
— do not construct per-request clients.

### 5. Pricing Precedence (CLOSE-BASED for equities; broker for cash/options/intraday)

The product reads "what is this symbol worth right now" from two
fundamentally different sources, and they have different freshness and
precision profiles. Mixing them silently is the most expensive bug class
in the repo (May 2026: a single position page showed $7,465 / $7,463.61 /
$11,709 across three "current value" totals — three different sources,
three different prices, all rendered to the user as if they agreed).

**CLOSE-BASED REPORTING (June 2026 amendment).** The rule used to be
"broker snapshot wins when fresh, even for today." That captured the
broker's transient AFTER-HOURS mark whenever a sync landed after the 4pm
ET bell (real case June 2026: a 1:49pm PT manual sync pulled 4:49pm ET
extended-hours marks, so every "current value" disagreed with the close
the trader actually traded against). We flipped it for **equities/ETFs**:
reporting now anchors on the **official daily close**, and the broker mark
is used only as the intraday "right now" price before the close publishes.
The after-hours drift is surfaced separately (Today → After-hours
movers), never in the core numbers.

**The rule, anywhere a UI surface displays "current value":**

1. **Equities snap to the official close once published.** For an
   equity/ETF, today's price is `stg_daily_prices.close_price` where
   `date = current_date()` whenever that row exists (yfinance only
   publishes today's close AFTER the regular session ends, so its
   presence means "the bell rang, snap to it"). **Before** the close
   publishes (intraday), fall back to the broker live mark
   `market_value / quantity` from a FRESH `stg_current`
   (`snapshot_date >= current_date - 7`) — derive `mv / quantity`, not
   `current_price` directly (Schwab once shipped `Price` = per-share cost
   basis; see `~/.cursor/skills/broker-sync-safety/SKILL.md` 2026-05-11).
   Then latest prior close, then raw broker `current_price`. Cash and
   OPTIONS stay broker-based (no per-contract close exists; the broker
   mark is the only intraday option price). This ladder lives at the
   chokepoints: `int_enriched_current`, `mart_daily_pnl` (`broker_today_prices`
   + today CASE), `int_equity_sessions`, `mart_account_equity_daily`
   (equity-sleeve repricing — cash/margin/options untouched), and the
   Flask LIVE TODAY OVERRIDEs in `_build_chart_from_daily_pnl` /
   `_build_account_chart_from_daily_pnl` (which read close-priced
   `int_enriched_current`).

2. **yfinance fills the gap when broker is stale or absent.**
   `stg_daily_prices.close_price` (yfinance daily close) is also the
   fallback for stale snapshots, cold-start users, or positions where the
   broker never reported a snapshot. yfinance is the only legitimate
   source for HISTORICAL prices (broker doesn't ship per-day OHLC) and for
   contextual data (SPY/QQQ benchmarks, sector metadata, ex-dividend
   amounts).

3. **Today's equity row prefers the close; historical days are
   always yfinance.** For `mart_daily_pnl`'s *today* row, the official
   close wins over the broker mark once published, else the broker live
   mark carries intraday — see the "PRICE PRECEDENCE" header comment in
   `dbt/models/marts/mart_daily_pnl.sql`. For every historical day
   yfinance is the only source. For "snap to close" to show the settled
   close the SAME evening, today's close must be in `stg_daily_prices` at
   build time — the evening price-only refresh
   (`.github/workflows/prices_refresh.yml`) exists for exactly this.

4. **Use full-precision broker fields, not derived ones.** Schwab's
   stg_history fill `price` rounds to 2 decimals; stg_current's
   `cost_basis` and `market_value` carry full broker precision. For OPEN
   options, derive total P&L from snapshot's `unrealized_pnl` directly,
   not from `net_cash_flow + market_value` (mixing rounded fills with
   precise marks accumulates ~$1-2 of drift per contract — caused the
   May 2026 invariant card $1.39 disagreement).

**Surfaces that legitimately stay yfinance-only** (do not "fix" these):

- `mart_benchmark` (entry/exit hold P&L; needs historical close)
- `int_option_trade_kinds` (moneyness on open_date; historical)
- `int_option_rolls` (underlying close on roll date; historical)
- `int_dividend_events` (per-share div × holdings; broker doesn't ship
  per-share div amounts cleanly)
- `weekly_review.py` SPY/QQQ market context queries (no broker source
  for benchmarks)
- `weekly_review.py` WEEKLY_STOCK_MOVEMENT / TRADING_DAYS (date range
  + market calendar)

**Enforcement.** `dbt/tests/int_enriched_current_equity_price_consistent.sql`
is the structural invariant — for every Equity row in `int_enriched_current`,
`abs(qty * current_price - market_value) <= $0.01`. The Position Detail page
also computes a runtime invariant (`invariant_warning` in `app/position_detail.py`)
that compares **Hero total return**, **Breakdown by Type total**, and **chart
terminal** (`> $1` gap → admin-only card). Σ labeled strategy rows are not
included; attribution partitions equity across strategies and may diverge from
ledger rollups while the three checks above still agree.

**Anti-pattern to avoid.** `_align_position_pnl_chart_with_kpi` in
`app/pnl_charts.py` used to silently rescale the chart series when the
chart's terminal disagreed with the KPI. That hid a structural bug for
months. The function is now restricted to sub-$1 rounding noise; larger
gaps log loudly and trip the invariant card. Do not weaken this guard.

### 6. Option P&L Attribution (realize-on-close + MTM-while-open)

Daily option marks are this product's unique value proposition. We sync
broker snapshots so the chart can show a real options leg moving every
day — not just two cash steps on STO and BTC dates. Every chart that
plots options P&L over time MUST follow this rule:

**For each option contract, the chart shows:**

1. **$0 contribution before `open_date`** — the position didn't exist.
2. **Daily mark-to-market while open** — at each date `d`, contribute
   `cost_basis + market_value` from the snapshot (sign-correct for
   shorts and longs both; matches `short_aware_unrealized_pnl` in
   `app/upload.py`). Carry forward the last-known snapshot value
   across snapshot gaps (weekends, sync skips) up to `close_date`.
3. **$0 contribution while open if the contract has NEVER been
   snapshotted** — defer the credit to `close_date` rather than
   crediting STO premium on STO date. This applies to contracts opened
   before snapshot infrastructure existed for that user.
4. **Realized P&L on each close date** — a one-shot close (BTC, STC,
   expiry, assignment, exercise) credits the full `net_cash_flow` on
   that date. If the same contract is reduced on several dates, each
   date gets only its incremental realized result; the final cumulative
   result still reconciles to `int_option_contracts.realized_pnl`.

**The mart shape:**

`mart_daily_pnl` exposes two columns per (account, user_id, symbol, date):

- `cumulative_options_pnl` — running sum of realized contributions
  across every contract that closed on or before this date.
  Monotonically accumulates.
- `open_options_unrealized_pnl` — point-in-time MTM at `d` of all
  currently-open contracts. NOT cumulative; on dates with no open
  contracts the value is 0.

The chart formula at any date is **`cumulative_options_pnl +
open_options_unrealized_pnl`**. Nothing else. There is NO `options_amount`
running-sum branch and no separate `option_market_value` add-on — those
exist as legacy diagnostics only and using them double-counts.

**`int_option_contract_daily_pnl`** is the per-contract per-date grain
that powers the mart. Adding a new option-aware UI surface? Read from
that model directly rather than hand-rolling another aggregation.

**Why this matters (the bug we're avoiding).** Pre-fix the chart
summed `stg_history.amount` for option fills on their fill date. A
short call sold for $3,000 in premium and held to OTM expiry showed a
$3,000 SPIKE on STO date and stayed flat through expiry — claiming the
P&L was earned on day 1 when in reality it was at risk for 7 days and
crystallized on day 7. For BTC closes the chart drew a $3,000 spike up
on STO date and an offsetting $3,800 spike down on BTC date — same net,
totally wrong shape. Realize-on-close fixes this by attributing the
realized P&L to the actual realization moment. Multi-day partial closes
remain separate increments; never move all prior realized P&L onto the
latest reduction date. If a contract is scaled back in between reductions,
carry only the still-open average basis into the next close; the new opening
cash must not retroactively change an earlier close. That carry lives in
`int_option_contract_daily_pnl` as a window, not a recursive CTE: remaining
quantity is cumulative opens-minus-closes lifted back to zero at each flat
or over-close, and remaining basis is opening cash scaled by the product of
the retain ratios inside the episode (`exp` of a running `ln`). A same-day
reopen that lands exactly when prior quantity is flat starts the next
episode. If that day's closes cross the flat boundary, the carried close
and the re-opened close are separate basis events even though their realized
P&L is reported as one daily increment. MTM starts a new valuation epoch on every quantity-changing fill:
until a fresh EOD snapshot arrives, an old mark cannot describe the scaled
or reopened quantity. A reused OCC therefore emits zero open-option MTM on
proven-flat dates and after a reopen with no new mark, rather than carrying a
prior episode's value on top of realized P&L. A tape whose first event date
contains a close fails open to snapshot evidence rather than treating
incomplete quantity history as proof of flatness. When a close predates the broker's available opening history, its
known closing cash stays on that close date (with no invented opening basis)
instead of being shifted onto a later episode. The latest
close still absorbs the residual versus
`int_option_contracts.realized_pnl`. See "No `WITH RECURSIVE`" under
Architectural Principles — dbt's unit-test wrapper makes a recursive CTE
fail the warehouse build.

**Schwab's snapshot lags actual expiry by 1-2 trading days.** The
`status` and `close_date` columns in `int_option_contracts` realize
a past expiry only when the official close (or a broker fill) is in,
and the today-row patch in chart helpers
filters live `current_df` rows by `option_expiry >= today` to avoid
double-counting an expired contract that the broker hasn't dropped yet.
Both layers must keep this invariant.

**Expiry settlement from the official close.** Do not wait for the
broker's expired / as-of / cash-settlement line, and do not book the
opening credit just because the calendar date has passed. Once the
expiry session is over — 4:00 PM ET, or 4:15 PM ET for cash-settled
index roots, and any time after that New York date — a contract with
no closing activity realizes from `stg_daily_prices` on the expiry
date (`otm_at_expiry` in `int_option_contracts`, same rule in
`app/expiry_settlement.py`). OTM and ATM settlement cash is $0 (short
keeps the premium, long loses the debit). ITM index options
(SPX/SPXW/XSP/NDX/RUT, plus the weekly aliases and VIX/DJX/OEX/XEO/RVX)
add intrinsic, strike vs close × 100 × contracts (short pays, long
receives). ITM equity stays option-cash only, the same as assignment;
the shares are the equity line. The row is
`close_type='Settled at expiry (est.)'` until a broker close arrives,
and that close replaces the estimate — `net_cash_flow` already
includes the broker cash, so intrinsic is not added again. Price is
the exact underlying, else SPXW→SPX / NDXP→NDX / RUTW→RUT when the
exact symbol has no row. The price loader fetches those index closes
from Yahoo (`^GSPC`/`^SPX` for SPX and SPXW, `^GSPC`/10 for XSP,
`^NDX`, `^RUT`, `^VIX`) and writes them under the broker root.
No official close stays Open, P&L $0 (or the live snapshot mark),
until the next weekday after expiry (Friday → Monday). Equity still
missing then expires at $0 under the same estimate label, with
`close_date` on the expiry. A cash-settled index (SPX/SPXW/XSP/NDX/
NDXP/RUT/RUTW/VIX/DJX/OEX/XEO/RVX) never takes that $0 fallback: it
stays `Settlement pending` with realized $0, so a missing ^GSPC print
cannot book an ITM spread as a worthless win. `int_enriched_current`
drops `status='Closed'`, so the chart does not keep the broker's
stale mark on top of a realized credit.

**Reconciliation invariant.** `cumulative_options_pnl(today) +
open_options_unrealized_pnl(today)`, summed across all (account,
user_id, symbol) rows for a position, MUST equal
`Σ int_option_contracts.total_pnl` for the same scope. The position
page renders an admin-only invariant card that surfaces any
disagreement; `scripts/audit/reconcile.py` CHECK 9 enforces this in CI.

**Where this rule lives:**
- Per-contract grain: `dbt/models/intermediate/int_option_contract_daily_pnl.sql`
- Mart: `dbt/models/marts/mart_daily_pnl.sql`
- Position chart: `_build_chart_from_daily_pnl` in `app/pnl_charts.py`
- Account chart: `_build_account_chart_from_daily_pnl` in `app/pnl_charts.py`
- Tests: `tests/test_chart_options_pnl.py`

**Historical marks come from `int_option_marks_daily` (Aug 2026 rewire).**
`stg_current.snapshot_date` is always `current_date()` — the live snapshot
carries TODAY's mark only. Historical per-day marks live in the SCD2
snapshot `snapshot_options_market_values_daily` (accumulating since
2026-08-04; the prior generation died in the dataset-expiration incident),
which `int_option_marks_daily` unfolds into one end-of-day mark per
(tenant, contract, day) — latest `dbt_valid_from` wins on multi-sync days,
the SCD2 `user_id=-1` MERGE sentinel maps back to NULL. Both
`int_option_contract_daily_pnl` and `int_option_pnl_series` union it
(history, `date < current_date()`) with live `stg_current` (today) —
disjoint by construction. Before this rewire the accumulated history was
consumed by NOTHING: every historical day contributed $0 MTM and the
"daily option values" differentiator existed only for today's row. Days
before first capture still fall through to $0 + realize-on-close.

**Execution review (`int_option_exit_quality` + `app/execution_quality.py`,
Aug 2026).** Every resolved contract is graded against the record of what
happened after the decision — this is the "grade the trader on ALL the
data we know" differentiator surface. Two evidence layers: (1) the EXPIRY
COUNTERFACTUAL, computable for the entire trade record from
`stg_daily_prices` (needs no snapshot history): for early BTC/STC closes,
`early_close_vs_expiry_delta` = closing cash − hypothetical expiry
settlement (negative = paid to close a contract that went on to expire
worthless; positive = dodged an ITM finish). A rolled-away contract's own
intrinsic at its ORIGINAL expiry answers roll necessity ("never tested"
vs "sidestepped $X"). Assignments/exercises/expiries are deliberately
ungraded (NULL delta). (2) the MARKS RECORD (peak capture / giveback via
`int_option_exit_analysis`, now a TABLE — it's read at request time by
insights + weekly_review), gated per-contract on `data_reliable` and
strengthening automatically as `int_option_marks_daily` coverage accrues.
Insights **Data Coverage** is reliable / contracts held since marks began
(August 2026), never reliable / lifetime closed — that denominator made a
working pipeline look like 3% coverage. `data_reliable` is density ≥40%
with ≥2 snapshots (`greatest(days_in_trade,1)` so same-day 0DTE marks
count). Surfaces: Trader Profile "Execution review" card (gated ≥5 graded
contracts — the "after X days of data" promise), Position review early-exit
callout (≥2 graded), and day-row verdicts (the review shows them as "In hindsight: …"; the stored sentence still starts "After the fact:")
appended to the completing close's headline via the `exit_notes`
param of `build_position_story`. Copy register: neutral evidence, counts
and dollars, never advice — every early close also removed risk, and the
sentences must not pretend otherwise. READABILITY REGISTER (Aug 2026
pass, user feedback "a lot of words, I don't know the takeaway"): these
surfaces are TAKEAWAY-FIRST, not prose-first. The profile card is one
headline number, then long and short books (one bold number each, detail
under it, never repeated in a chip). The largest early-exit swings sit
in their own list with the dollar in its own column. Overview verdict rows name the contract, what you closed at, what it was worth at expiry, and whether that saved or cost money. The full
`sentence` form is reserved for the weekly EMAIL (no layout to lean on).
New execution copy must follow this shape — no paragraph blocks on pages. All three models keep one row per
contract (`dbt/tests/option_exit_quality_one_row_per_contract.sql`);
queries are tenant-scoped + project tenant_id (pinned in
`tests/test_tenant_filtered_queries_carry_tenant_id.py`); aggregation +
phrasing pinned by `tests/test_execution_quality.py`.

**Execution review recurring surfaces (Aug 2026 follow-up).** The
lifetime card alone is read-once; three surfaces make the grading
RECURRING: (1) **Verdict maturation** — a verdict "lands" on the closed
contract's `option_expiry` (the day the counterfactual becomes knowable).
Overview's "Execution Review" section (`_overview_below.html`) shows
every graded early close whose expiry has passed
(`overview_graded_verdicts`: close cash, expiry worth, saved or cost,
and a total) plus a secondary list of pending contracts
(`verdicts_pending`, each contract and its expiry). The card is hidden
when both are empty. The weekly summary EMAIL still sends only verdicts
that matured in the last 7 days (`_VERDICTS_SQL` in
`app/email_digests_cli.py` reuses `verdicts_landed` for the sentence,
with that 7-day window).
Complementary legs of one structure (put/call spread, iron condor,
straddle/strangle) on the same `tenant_id` + expiry collapse to one
row whose dollar is the **net** vs holding every leg — a VICR $210
put and $190 put are one Put Spread, not two offsetting ±$25k lines.
Standalone options stay their own verdict. Pending counts use the
same grouping.
(2) **Rolling self-comparison** — `execution_trend` (90-day window,
≥3 recent AND ≥3 baseline exits) adds the "number that moves" sentence +
chip to the Trader Profile card: recent avg early-close delta per
contract vs the lifetime baseline before the window. (3) **Live
open-contract record** — `OPEN_OPTION_RECORD_QUERY` (int_option_contracts
Open rows) + `open_option_record`: shorts show % of premium captured so
far, longs show mark vs paid, both with days-left; strictly
observational, never advice. Verdicts live in `build_daily_review_batch`
(Overview); the open-contract record lives in `build_today_batch` (Today).
Windowing is client-side (no dates in SQL) so cached frames stay valid across
days.

---

## Mirror Score Rules

The Mirror Score:
- Reflects process, not profitability
- Is composed of 4 equally weighted components
- Must function without journaling
- Must be explainable in plain language
- Must not depend on external benchmarking

It is not a leaderboard score, performance score, or risk-adjusted return metric.
It is a behavioral consistency signal.

Definitions are expected to evolve. Design for flexibility.

---

## Market Comparison Rules

Market comparison is contextual only. It should:
- Normalize emotional reactions
- Provide environmental context (SPY/QQQ week and YTD returns)
- Show "outperforming/underperforming X indexes" as framing

It should not:
- Affect Mirror Score (unless explicitly decided later)
- Introduce gamification or create win/loss badges

The market is framing, not scoring.

---

## Pattern Detection Rules

When identifying loss patterns:
- Only surface patterns supported by data
- No speculative language
- No psychological labeling (e.g., "revenge trading")
- Use neutral phrasing

Good: "Losses clustered after prior losses."
Bad: "You revenge traded."

Patterns must be deterministic, traceable to trade-level data, and link to supporting trades.

---

## Email digests read the warehouse directly — keep SQL + templates in sync

The lifecycle/product email crons (`app/email_digests_cli.py`, run on Render —
weekly summary / weekly preview / re-engagement / connection reminder) run
**outside dbt** and query marts + intermediate models with **inlined SQL**
(`mart_weekly_summary`, `int_enriched_current`, `stg_earnings_calendar`,
`stg_daily_prices`, …). They are a **hidden downstream consumer of the schema**:
renaming/removing a column, changing a mart's grain, or altering a data
definition silently breaks a digest. The sub-query raises a runtime
`400 Unrecognized name: <col>`, the CLI **catches it and the whole section just
vanishes from the email** — no failing dbt test, no failing pytest, nothing in
the UI. The only symptom is a user saying "my email is missing X."

**Therefore: any change to a dbt model column, mart shape, or user-facing data
definition MUST also update, in the same change:**
1. the inlined SQL in `app/email_digests_cli.py` (the `_*_SQL` constants for
   weekly_summary / weekly_preview), AND
2. the matching render/template code in `app/email.py` (the `send_*_email`
   helpers + `_wrap_html`) if the fields those templates read changed.

This is the same "surface-change consistency" discipline the Flask routes get —
the email CLI is just an easily-forgotten surface because it's a cron, not a
page. Grep `email_digests_cli.py` for the model/column you're touching before
calling a schema change done.

**Canonical example (Jul 2026):** `int_enriched_current` exposes the option
strike as `option_strike`, not `strike`. The weekly_preview expirations query
selected `strike`, 400'd every run, and the entire "Options expiring" section
disappeared from every preview email with no error surfaced to the user or any
test. Fix: `option_strike AS strike` in `_EXPIRATIONS_SQL`.

To preview a template fully populated without sending, monkeypatch
`app.email.send_email` to capture `html_body`, call the `send_*_email` helper
with sample data, and render the HTML (e.g. headless Chrome `--screenshot`).

---

## Build Pipeline

### Local Development (`refresh.sh`)
```
git pull → dbt build (targeted: stg_history+ stg_current+ stg_account_balances)
→ python current_position_stock_price.py
→ dbt build (targeted: stg_daily_prices+)
```
Use `--prices` flag to skip git pull and first dbt pass (prices only).

### CI/CD
- **Pytest** (`.github/workflows/ci.yml`): runs on every PR and on pushes that touch `app/` / `tests/` / `dbt/` / `scripts/`. Uses a Postgres service so DB-backed tests run; BigQuery integration tests stay opt-in via `RUN_BQ_TESTS=1`.
- **Warehouse rebuild** (`.github/workflows/bigquery_update.yml`): `workflow_dispatch` fired by the app after every CHANGED seed write (`_dispatch_warehouse_rebuild` in `app/upload.py`), push to master/main (dbt model/loader paths), nightly scheduled backstop, manual dispatch.
  ```
  checkout → dbt build (full) → python current_position_stock_price.py → dbt build (full)
  ```
- **Reconcile audit** (`.github/workflows/reconcile.yml`): nightly + manual; runs `scripts/audit/reconcile.py` and fails the job on any FAIL check.
- **Evening prices** (`.github/workflows/prices_refresh.yml`): snaps equities to the official close after the bell.
- **Ops alert** (`.github/workflows/ops_alert.yml`): Telegram ping on a real **failure** of the warehouse rebuild, evening prices, or reconcile audit, then a Cursor cloud agent (`scripts/ops_cursor_hotfix.py` → `POST /v1/agents`) to open a non-draft `cursor/` pull request with the fix and tests, wait for CI, and stop. The agent never merges, never pushes to master, and does not re-run the failed workflow. It posts the PR link and the root cause to Telegram (`workflow_dispatch` `notify_kind=ready`); a person replies Ship to approve. Follow-up Telegrams when the agent launches, when that PR is ready, and when a `cursor/*` PR merges — each is a short sentence (`warehouse rebuild failed` / `a Cursor agent is working on it` / `a hotfix is ready to review` / `the hotfix is live`), not the raw workflow name. Auto-agents are capped at **two** `[cursor-hotfix]` commits in 48 hours (not consecutive-from-tip — a human commit between auto-fixes used to reset the streak). Skip if a Hotfix agent for that workflow is already ACTIVE. After the cap Telegram still pages the failure but no new agent is launched. `ops_alert` uses a per-workflow concurrency group so parallel failures cannot spawn two agents at once. Cancelled overlapping rebuilds do not fire. Needs `TELEGRAM_BOT_TOKEN` + `TELEGRAM_CHAT_ID` (Telegram) and `CURSOR_API_KEY` (agent launch, no-ops if unset). Lives in GHA rather than a Cursor Automation because Automations' workflow-run trigger only fires for *push*-started runs — production warehouse rebuilds are `workflow_dispatch` / `schedule`. The key owner's Cursor account must have GitHub connected to this repo. Pinned by `tests/test_ops_cursor_hotfix.py` and `tests/test_ops_telegram.py`.
- **Product Telegram pings** (`app/ops_notify.py`): signup, Pro / AI subscribe, cancel, first data (trial clock), feedback, broken broker connection. Same bot token/chat id on the **Render web service** (GitHub secrets only cover CI). Early-stage default is all of those; quiet later with `OPS_NOTIFY_EVENTS=none` or a subset (`subscribe,cancel`). Never blocks a user request.

Note: the warehouse workflow runs two full `dbt build`s vs local targeted selects. These could be aligned.

**Deploy/CI churn guards (July 2026; simplified Aug 2026).** Since the seed-store
migration, syncs write BigQuery directly — there are no data commits to `master`
at all, so a data change can never redeploy the Flask app. (The **`ccwj` Render
web service Build Filter** — Ignored Paths: `dbt/**`, `docs/**`, `tests/**`,
`scripts/**`, `.github/**`, `.cursor/**`, `**/*.md` — remains as a guard for
non-app CODE commits; **it's a dashboard toggle, not in `render.yaml`** — see
`docs/SNAPTRADE_SETUP.md`.) Rebuild churn is bounded by: (1) the byte-exact
no-op skip in `_commit_git_paths` (no change → no write → no dispatch); (2)
**weekend webhook auto-syncs are history-only** (`history_only` in
`_run_sync`/`_sync_one_connection`, gated by `_market_closed_all_day`): they
still read activities to catch Friday's T+1 fills but never rewrite the
drifting positions/balances snapshots, so a quiet weekend produces no write →
no build (the intraday poll `--intraday` is history-only for the same reason
every run); (3) the workflow's single concurrency group with
cancel-in-progress collapsing rapid dispatches into one build.

---

## Error Handling (Known Debt)

Several `except: pass` blocks in the page modules silently swallow errors:
- Dashboard: portfolio chart, mirror score history, trader profile
- Position detail (`app/position_detail.py`): entire chart/query block
- Get-started (`app/marketing.py`): has-data check

These make debugging difficult. Errors should at minimum be logged.

---

## Code Organization

**routes.py was split into per-page modules (Aug 2026 refactor).** The old
~8,900-line monolith is now:

- `app/routes.py` (~1,000 lines) — SHARED page plumbing only: tenant scoping
  (`_tenants_for_scope`, `_user_account_list`, `_user_tenant_list`), account
  label mapping/disambiguation, `_bq_parallel`, leg/session/tag helpers —
  plus a re-export facade so `from app.routes import X` keeps working for
  older callers and tests. The facade imports at the BOTTOM of routes.py are
  load-bearing (page modules import helpers from app.routes at import time);
  don't move them up.
- `app/pnl_charts.py` — all cumulative-P&L chart machinery shared by
  Position Detail / Symbols / Accounts (`_build_chart_from_daily_pnl`,
  `_build_account_chart_from_daily_pnl`, partition hygiene, KPI alignment,
  `_build_option_matrices`, CHART_DATA[_ALL]_QUERY).
- Page modules, one per surface, endpoint names unchanged:
  `app/marketing.py` (landing/pricing/FAQ/health/onboarding),
  `app/positions_page.py` (/positions), `app/position_detail.py`
  (/position/<symbol> + tag routes), `app/sectors_page.py` (/sectors),
  `app/accounts_page.py` (/accounts, incl. the ?view=value wealth view
  rendered by `app/wealth.py`), `app/strategies.py` (/strategies, incl.
  the ?view=fit matrix rendered by `app/strategy_fit.py`),
  `app/earnings_page.py` (/earnings), `app/profile_page.py` (/profile).
  `app/symbols_page.py` is queries + the Cmd+K API + a 301 only.
- Routes register via `@app.route` on import (same pattern as admin.py /
  snaptrade.py); `app/__init__.py` imports every page module. No blueprints —
  endpoint names and every `url_for()` caller are unchanged.
- When a test monkeypatches a helper a page uses (e.g. `get_bigquery_client`,
  `_tenants_for_scope`), it must patch the PAGE module's namespace (where the
  name is resolved at call time), not `app.routes`.

**Global nav UX (Aug 2026).** `app/static/js/nav.js` (loaded from base.html for
authenticated users only) owns two cross-page behaviors: (1) the **Cmd+K / "/"
quick-switcher** — palette listing the user's symbols (open positions first;
`/api/nav/symbols` in `app/symbols_page.py`, tenant-scoped in SQL, response
cached server-side via `cached_query_df` and client-side in per-user
sessionStorage for 10 min) plus static page destinations; also opened by the navbar "Jump to…"
button; and (2) the **navigation progress bar** (`#ht-progress`) that animates
on internal link clicks / form submits so BigQuery-backed page loads don't feel
frozen. Shared CSS (palette, progress bar, and the `.ht-sticky` sticky-`thead`
wrapper class used on the longest tables — positions list, Daily Review
position breakdown + trades-this-week) lives in base.html's style block.
`scripts/dev_render_pages.py` renders any page as a logged-in dev user to
/tmp/ht_pages for headless-Chrome screenshots (mobile QA). CAVEAT: new
headless Chrome enforces a ~500px minimum viewport, so `--window-size=390`
screenshots are actually 500px layouts cropped to 390 — to QA true phone
width, wrap the rendered HTML in a 390px iframe and screenshot that.

**App-shell UX layer (Aug 2026).** Five surfaces added in one pass:
- **Skeleton-first render** (`app/skeleton.py` + `templates/_skeleton.html`):
  the four BigQuery-heavy pages (`/overview`, `/positions`, `/accounts`,
  `/position/<symbol>`) serve a standalone shimmer shell to genuine browser
  navigations (`Sec-Fetch-Mode: navigate`) — no base.html Postgres context
  processors — which re-fetches the same URL with `X-HT-Full: 1` and
  document.write()s the real page. A full render under 4s (warm cache) sets
  a 24h per-endpoint cookie **and** a Redis sentinel; the post-rebuild
  warmer stamps the same sentinel so the next click skips the shell. Test
  clients / curl / monitors send no Sec-Fetch-Mode header and always get
  the full page; `?_full=1` is the JS-error escape hatch. Overview's
  X-HT-Full response defers watch/heatmap/scorecards to `/overview/below`
  so first paint is not gated on attribution. Pinned by
  `tests/test_skeleton_shell.py`.
- **PWA install** (`app/static/manifest.webmanifest`, `app/static/sw.js`
  served at `/sw.js` scope-root from `app/marketing.py`, icons generated by
  `scripts/generate_pwa_icons.py`): service worker caches STATIC assets +
  `/offline` fallback only — navigations and data are network-only, never
  cached (auth pages must not be servable stale). Account → Install app
  is a button in the menu (not `href="#"`). nav.js calls Chromium's
  `beforeinstallprompt` when the browser has one; otherwise it opens
  `#htInstallModal` with Safari / home-screen steps. The item hides when
  the app is already installed (`display-mode: standalone`).
- **Time-machine day review** (`/daily-review/day/<yyyy-mm-dd>`,
  `day_detail()` in `app/weekly_review.py`, `templates/day_detail.html`):
  every past Daily-Review heatmap cell links to a per-day drill-down
  (account swing vs prior day, fills, option P&L moves, dividends, SPY/QQQ
  context, prev/next weekday nav). All five queries are tenant-scoped and
  project `tenant_id`.
- **Position review** (`app/position_story.py`, called from
  `app/position_detail.py`; UI card titled "Position review", internal
  names keep the `story` vocabulary): plain-English day-by-day review of
  the position, not a transaction-log rehash. A per-account state machine
  detects and names maneuvers — rolls (same-day close+open of the same
  type and size, strike/expiry direction, net credit; a 2-lot close and
  a 1-lot open stay two fills; a replacement short plus a new wing is
  narrated as the roll and the wing, not applied again as a spread),
  defined-risk structures whose opens span
  ≤7 days and whose earlier wings are still open when the last wing lands
  (iron condor / vertical / strangle of one size, named from matching
  opens on the last wing so a condor short put is not a wheel; a contract
  closed on an earlier day is not part of that spread), wheels (named at assignment
  of a standalone CSP, then
  covered calls → called away, with cumulative premium — the put sale
  itself is not a wheel), covered vs naked calls, kept
  premium on OTM expiry, splits ("your 100 shares became 300", also
  required to keep running-share state honest across pre/post-split
  fill units), assignment/exercise voice (short vs long inferred from
  tracked state or the same-day mechanical share fill at the strike,
  which is swallowed rather than double-narrated). Assignment/exercise
  cards receive a realized-P&L chip only when exactly one closed
  contract/session owns the matched warehouse close date; multi-close
  dates stay blank rather than assigning the day's net to one event.
  Between trade days
  it narrates INTERLUDES from the daily-mark chart series — "A quiet 13
  weeks: +$3,434 with no trades placed" — the data only HappyTrader has
  (per-day option marks), plus "no activity / fully out of the position"
  breaks for long gaps while closed. While narrating, the engine
  accumulates a BEHAVIORAL FINGERPRINT (`_new_stats()`: rolls,
  premium collected, covered calls, kept-at-expiry, wheels completed,
  contract W/L, quiet-stretch P&L, adds/trims…) recorded by the same
  branches that write the sentences, so the mirror can never disagree
  with the review rows. `compose_story_summary()` turns that fingerprint
  plus the tab-strip book rank into the position summary card above the
  day-by-day review: symbol, account, and trade-day span; up to two
  stat tiles (income premium collected, kept-at-expiry, directional
  net, and the other fingerprint facts — a tile is omitted when its
  count is zero, and a net is never labeled premium); a P&L rank
  bar; and, when at least two early exits were graded, an early-exit
  callout (`symbol_execution_callout`). The day-by-day review stays
  collapsed behind "Show the day-by-day review".
  Chart↔review choreography: tapping a chart point pins the value card
  (date, running total, that day's change) and does not open or scroll
  the review. The pinned card is in normal flow directly under the
  plot, above the legend, so the canvas and its points do not move.
  If the card is below the viewport, the page scrolls down just enough
  to show it, and stops before a point would sit under the sticky bars.
  A second tap on the same screen spot, within about a second,
  dismisses the card and does not follow a link the scroll moved
  under the finger. After that second, or after the person moves or
  scrolls, a tap on a link still opens that day or trade. A phone
  tap keeps the finger's position for the click, so a dense chart
  selects the day under the finger.
  The close button dismisses the card. Only a tap on a link navigates.
  Dismissing, including with Escape or a click elsewhere, does not
  scroll the page and does not swallow that click. The feedback button
  hides while a card is pinned.
  The card links to `/position/<symbol>?day=` for a same-day
  trade and `?trade=` for a trade that runs longer than one day. The
  phone back button returns to `#pnl-chart`. Clicking a review day still
  pops that day's dot on the chart (click again to put it away).
  Leg-filter aware. Pinned by `tests/test_position_story.py` and
  `tests/test_position_focus.py`. COPY REGISTER: all user-facing copy is
  deliberately professional/buttoned-up (Aug 2026 revision) — no
  book/story/chapter metaphors; "trade days", "positions", factual
  sentences. Keep new sentences in that register.
- **Trader profile** (`/story`, `app/trader_story.py`, endpoint
  `trader_story`, nav "Trader Profile"): runs the review engine across
  EVERY symbol the user traded (one `stg_history` scan +
  `int_dividend_events` + `positions_summary` rollup + public
  `stg_split_events`, all through `_bq_parallel`; trades/divs/summary
  tenant-scoped in SQL AND DataFrame-filtered, pinned in
  `tests/test_tenant_filtered_queries_carry_tenant_id.py`), then folds
  the per-symbol fingerprints into one profile. The page is a headline,
  then one Right now card for the recurring loop
  (`app/story_loop.py`, `compose_story_loop`): ON THE CLOCK is open options
  expiring within 14d (same-tenant complementary legs grouped like
  Execution Review). Hero currently-held is unique Open symbols from
  `positions_summary`. Each watch shows live unrealized P&amp;L from
  `OPEN_OPTION_RECORD_QUERY` plus the single strongest claim from the
  same insight picker (leftover at this structure × DTE, leftover on
  this symbol, hold-later / close-earlier, horizon roll/expire, rare
  hold, live-vs-leftover, credit size). A 10-day short call does not
  inherit a 2-DTE leftover. Open strategy labels
  (`STORY_OPEN_STRATEGIES_QUERY`) name naked/covered when unambiguous —
  never invent leftover % or say "naked" without the classification
  row. Evidence, not advice. LAST WEEK compares
  the prior ISO week to the median of prior weeks
  (≥4) and headlines like/unlike (quiet when they usually trade, a
  roll burst, first expiries). Questions, not advice. Then a PROFILE
  SUMMARY
  (takeaway-first: ONE identity headline — income vs directional vs
  stock — then two tinted books, a contract-record bar, and a quiet
  dividends / busiest-day line. Kept-at-expiry sits inside the income
  book. The card never repeats the hero's symbols/trade-days/since
  counts),
  NOTABLE POSITIONS cards
  (same five claims, tinted by the sign of P&L, with one shared bar
  scale so a small result stays small),
  (Top performer / Largest loss / Most active / Longest held / Most
  re-entered — each linking to the position page whose history proves
  the claim),   a per-style scoreboard (income/directional/stock ×
  symbols, profitable count, P&L), and YEAR-BY-YEAR rows computed
  straight from fills. The header's trade days sum each symbol's active
  days; year rows say calendar days (each date once) and new symbols
  (first year in the narrated history). Those new symbols add up to
  the narrated book. The header symbol count is every symbol on
  Positions, including names with no fills to narrate.
  Profile "Kept at expiry" reuses Execution Review's
  `kept_at_expiry` realized-P&L total when that card is on the page
  (two or more contracts; the fact stays even when the profile already
  has six other facts, and it is removed when the card omits the row).
  Long exits, short buybacks, and the roll net add up to the execution
  headline. A single early close in a bucket is Other early closes.
  CONSISTENCY INVARIANT: yearly premium sums STO
  credits from fills, so the fingerprint's `premium_collected` must
  count a roll's open leg too (recorded in the roll branch; pinned by
  `test_roll_open_leg_counts_as_premium_collected`) — otherwise the
  summary and the yearly rows disagree on the same page. Interlude
  (quiet-stretch) stats stay zero here: they need the per-day chart
  series, too heavy to build 90× per load; that voice remains a
  Position Detail feature. No profile-specific mart — the page is
  composed in pandas from cached queries (~all-symbol history for one
  user is thousands of rows, not millions). Skeleton-wrapped. Pinned by
  `tests/test_trader_story.py`.
- **Dark mode**: navbar toggle → localStorage → inline head script sets
  `data-bs-theme` pre-paint. Ink/surface colors are `--ht-ink` /
  `--ht-label` / `--ht-muted` / `--ht-surface` tokens on `:root` and
  `[data-bs-theme="dark"]` in base.html — page style blocks must use
  those, not hardcoded `#0f172a` (light-only ink, vanishes on a dark
  card) or `#94a3b8` (dark-only muted, vanishes on white). Bootstrap 5.3
  handles its components; leftover hardcoded light surfaces are
  overridden in base.html's `[data-bs-theme="dark"]` block; charts
  recolor via Chart.js global defaults + theme-aware `borderColor`
  ternaries in page templates. New templates with hardcoded light
  styling need a token or a dark override.

**Design refresh layer (Sep 2026 de-AI pass).** base.html carries a
global "Design refresh" style block that owns the app's look. Full
token list: `docs/VISUAL_BRAND.md`. Short version agents must follow:

- **UI face:** Instrument Sans (400–700) from Google Fonts. Body stack is
  `"Instrument Sans", ui-sans-serif, system-ui, sans-serif`. Do not load
  Inter, Geist, Public Sans, Plus Jakarta Sans, Manrope, Space Grotesk, or Outfit.
- **Numbers:** JetBrains Mono on tickers, prices, P&L, and table dates.
  All figures use `font-variant-numeric: tabular-nums`.
- **The field is dark.** Public pages are `#05070c`. The logged-in app is
  `#0a0e17` with cards `#121826`. There is no light theme.
- **Brand `#5b8cff`** (purply-blue) is the wordmark tail (`trader`) and the
  primary button (text `#0a0e17`). Green is only for gains.
- **Blue `#5b8cff`** is selected nav, links, and focus. Selected nav is
  blue at 15% fill with blue text.
- **Up `#28c08a` is only a gain. Down `#f0556d` is only a loss.**
  Those hexes live once, as `--gain` and `--loss` in `base.html`.
  `--color-positive`, `--color-negative`, `--pd-gain`, and `--pd-loss`
  are aliases. Shared classes `.section-header`, `.tile`, `.disclosure`,
  and the flat `.card` / outline `.badge` rules are the same system the
  position page uses. Strategy swatches stay data colors.
- **Wordmark:** lowercase `happy` in white plus `trader` in mint, weight
  650, tracking `-0.03em`. No icon, no all-caps.
- **Strategy swatches are not the brand.** Covered Call / CSP / Wheel
  color maps (including CSP and Poor Man's Covered Call at `#6f42c1`)
  stay as data colors. Do not retint them to copper.

The layer still uses body-prefixed selectors so it out-ranks each
page's own `<style>` block (`body .card.p-4` beats the Bootstrap
utility's `!important`). Tables stay .95rem with uppercase column
headers. `.ht-statbar` is the KPI strip (one bordered row of
label-over-value stats on /positions and /position/<symbol>) — reuse
it instead of inventing another card grid. Two rules: (1) never set a
heading `color` globally — headings must inherit so dark heroes and
dark mode stay readable; hero H1s are font-weight 700 with little or
no negative letter-spacing, not 800; (2) new-page KPI strips should
reuse `.ht-statbar`.

### Visual brand

Agents restyling a page should match `docs/VISUAL_BRAND.md` and the
tokens above. Do not drift back to an "AI SaaS" kit: no Inter, no
Bootstrap purple or indigo (`#6f42c1`, `#7c3aed`, `#6366f1`, `#4338ca`)
as a brand or AI accent, no night-sky gradients, no cool slate page
fill (`#eef1f6`), no cream page fill (`#f7f5f2` / `#fffcf8`),
and no cool dark canvas (`#151e30` / `#0b1220`). Feature
icon tints for AI / mirror use the copper wash
`rgba(184,115,51,.14)`, not a purple blob. User-chosen profile accent
presets (violet / teal / amber / rose / slate) are a settings control,
not the product brand.

Remaining debt:
- Auth/account fetching is inconsistent: some modules use `app.auth`, others use `app.models`.
- BigQuery project/dataset (`ccwj-dbt.analytics`) is hardcoded in query strings across files.

---

## What This Product Is Not

Do not add:
- Real-time trading signals
- Trade recommendations
- Position management automation
- Social comparison features
- Gamification systems
- Achievement badges

Unless explicitly instructed.

---

## When in Doubt

Ask: "Does this reinforce the trading mirror concept?"
Ask: "Is this process-focused or outcome-focused?"

If unclear: stop. Ask the human. Do not assume.

---

## Development Behavior Rules

- Do not invent data models
- Do not fabricate columns
- Do not create placeholder metrics without marking them clearly
- Leave TODO comments when assumptions are required
- Prefer structural clarity over cleverness
- Simplicity over feature sprawl

---

## Success Criteria

The product succeeds if:
- A trader understands why a week went poorly
- A trader sees recurring behavioral patterns
- A trader feels grounded after a volatile week
- A trader adjusts behavior based on insight
- The app cannot be replaced by a simple P/L dashboard

---

## Internal Design Check

Before shipping a change, ask:
1. Does this make Overview stronger?
2. Does this move logic out of Flask and into dbt?
3. Does this increase clarity?
4. Does this reduce cognitive noise?
5. If the change touches `stg_history` / staging `user_id`, `mart_daily_pnl`, or `_build_chart_from_daily_pnl`: did you validate **multiple symbols** (including at least one dividend-heavy position like JEPI) and rule out **`user_id`-NULL splits** on the same `account` mask? See `.cursor/rules/position-detail-orphan-tenancy-reconciliation.mdc`.
6. If the change touches running share counts, FIFO cost basis, or anything that JOINs `stg_history.quantity` to `stg_current`: did you validate against at least one symbol with a known stock split during the user's trade window (XLU is the canonical anchor)? See `.cursor/rules/stock-splits-share-unit.mdc`.

If not, reconsider.
