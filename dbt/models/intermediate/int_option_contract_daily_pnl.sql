/*
    Daily option P&L attribution per contract.

    THE RULE (codified in AGENTS.md "Option P&L Attribution"):

        For each option contract, the chart should show:
          - $0 contribution before open_date
          - daily mark-to-market while open (snapshot exists,
            last-known value carried forward across snapshot gaps
            like weekends and sync-skip days)
          - $0 contribution while open if NO snapshot has yet
            existed for the contract (defer credit to the close
            date — DO NOT credit STO premium on the open date)
          - the FULL realized P&L on close_date (BTC, STC, expiry,
            assignment, exercise) — credit stays at that value forever
            after; we do NOT continue emitting rows post-close

    Why: cash-flow attribution (sum option fills on their fill date —
    the pre-fix behavior of ``mart_daily_pnl.cumulative_options_pnl``)
    creates a misleading time series. A short call that opens for a
    $3,000 premium and expires worthless 7 days later is correctly
    +$3,000 of realized P&L on day 7, not +$3,000 on day 1. Crediting
    on STO front-loads every short-premium trade by [open→close] days,
    which both lies about the timing AND creates false "volatility" in
    the chart (premium spike at STO, equal-and-opposite dip at BTC).

    Daily option marks are this product's unique value prop — we sync
    snapshots so the chart can show a real options leg, not just two
    cash steps. This model is what makes that promise visible.

    OUTPUT GRAIN: one row per (account, user_id, symbol, trade_symbol,
    date, is_realized_close) for every day of the contract's open lifetime
    PLUS one realized row on each distinct close date. Pre-snapshot days within the open
    lifetime are EMITTED with mtm=0 — they contribute nothing but their
    presence keeps the date spine dense for downstream aggregation.

    DENSE SPINE: rows for every date in [open_date, close_date) (open
    lifetime) plus close_date itself for closed contracts. Without the
    dense spine, downstream had to do a per-symbol LAST_VALUE IGNORE
    NULLS carry-forward, which got stuck after the last contract closed
    (it kept emitting the carried-forward MTM forever instead of
    snapping to 0). With the dense spine, mart_daily_pnl just SUMs and
    the result is automatically correct on every date.

    EMISSION KEY: ``is_realized_close``
        - false → MTM contribution (open lifetime, point-in-time per day)
        - true  → realized contribution (single row on close_date)

    Downstream (mart_daily_pnl) computes:

        cumulative_options_pnl(d) =
            SUM(realized_today over date <= d)         -- cumulates
        open_options_unrealized_pnl(d) =
            SUM(mtm_today at d, all open contracts)    -- point-in-time

    The chart helper reads both fields and adds them. There is NO
    third "options_amount" cash flow contribution — that would
    triple-count.
*/

with contracts as (
    select
        tenant_id,
        account,
        user_id,
        underlying_symbol as symbol,
        trade_symbol,
        open_date,
        close_date,
        status,
        net_cash_flow,
        contracts_sold_to_open,
        contracts_bought_to_open,
        contracts_closed,
        -- Realized P&L of the CLOSED portion + the date to attribute it.
        -- For a fully-closed contract realized_pnl == net_cash_flow and
        -- realized_close_date == close_date (unchanged behavior). For a
        -- PARTIAL close (still Open, close_date NULL) these carry the
        -- realized wedge of the sold portion on the closing-fill date while
        -- the open remainder keeps marking to market via the spine below.
        realized_pnl,
        realized_close_date
    from {{ ref('int_option_contracts') }}
    where open_date is not null
),

-- Per-contract per-snapshot MTM.
--
-- Schwab convention: ``cost_basis`` is positive for BOTH shorts
-- (= premium received) and longs (= premium paid). ``market_value``
-- is negative for shorts (cost-to-close) and positive for longs
-- (current asset value). The single unified formula:
--
--     unrealized = market_value - sign(quantity) * cost_basis
--
-- collapses to:
--   - short (qty<0):  mv - (-1)*cb = mv + cb   (premium kept minus cost to close)
--   - long  (qty>0):  mv - (+1)*cb = mv - cb   (current value minus cost paid)
--
-- This matches the override in ``stg_current.cleaned`` which is the
-- SOURCE OF TRUTH for unrealized P&L sign correction.
-- ``short_aware_unrealized_pnl`` in app/upload.py is the Python
-- mirror of the same rule.
--
-- TWO SOURCES, DISJOINT BY CONSTRUCTION (Aug 2026 rewire):
--   * TODAY — the live ``stg_current`` snapshot (snapshot_date =
--     current_date()), the freshest mark available.
--   * HISTORY — ``int_option_marks_daily`` (date < current_date()),
--     the SCD2 options snapshot unfolded to one end-of-day mark per
--     contract per day. Before this rewire the accumulated history
--     was consumed by NOTHING and every historical day contributed
--     $0 MTM; the "daily option values" differentiator only existed
--     for today's row. History accumulates from 2026-08-04 (prior
--     generation lost to the dataset-expiration incident); days
--     before first capture still fall through to $0 + the realized
--     credit on close_date, exactly as before.
snapshots as (
    select
        tenant_id,
        account,
        user_id,
        underlying_symbol as symbol,
        trade_symbol,
        snapshot_date as date,
        case
            when quantity is null or quantity = 0
            then coalesce(market_value, 0) - coalesce(cost_basis, 0)
            when quantity < 0
            then coalesce(market_value, 0) + coalesce(cost_basis, 0)
            else coalesce(market_value, 0) - coalesce(cost_basis, 0)
        end as mtm_unrealized_pnl
    from {{ ref('stg_current') }}
    where snapshot_date is not null
      and instrument_type in ('Call', 'Put')
      and underlying_symbol is not null
      and trim(underlying_symbol) != ''

    union all

    select
        tenant_id,
        account,
        user_id,
        underlying_symbol as symbol,
        trade_symbol,
        date,
        mtm_unrealized_pnl
    from {{ ref('int_option_marks_daily') }}
    where date < current_date()
),

-- Per-contract last snapshot date. Used to cap the lifetime spine —
-- for OPEN contracts without recent snapshot activity (the typical
-- "tenant migration" pattern: position was synced under an orphan
-- (account, NULL user_id) tuple through some date, then reassigned
-- to a real user_id under a new account label; snapshot rows for the
-- old tenant stop appearing in snapshot_options_market_values_daily
-- but the orphan int_option_contracts row stays Open forever),
-- carrying forward the last-known MTM all the way to current_date()
-- propagates STALE MTM into mart_daily_pnl (real example May 2026:
-- Schwab Account NULL PLTR 270115C00120000 last snapshot 5/7,
-- contract reassigned to Cameron Investment uid=9 on 5/8 — old
-- tenant's chart kept showing -$4,235 indefinitely).
last_snapshot_per_contract as (
    select
        tenant_id,
        account,
        user_id,
        trade_symbol,
        max(date) as last_snapshot_date
    from snapshots
    group by 1, 2, 3, 4
),

-- Contracts currently in the broker's live snapshot (today). Used to
-- decide whether the lifetime spine should extend to current_date()
-- vs cap at last_snapshot_date. The split matters when the daily
-- snapshot sync lags the live snapshot:
--
--   * currently_owned = TRUE
--       The contract is still in the trader's portfolio today even
--       if snapshot_options_market_values_daily hasn't booked a
--       row for current_date() yet (Schwab sync runs nightly; live
--       fetch updates intra-day). Extend the spine to current_date()
--       so carry-forward propagates the last-known snapshot MTM
--       (e.g. 5/8 snapshot) onto 5/9, 5/10, 5/11 — that's the
--       trader's true unrealized exposure during the gap, not $0.
--
--   * currently_owned = FALSE
--       Either the contract was reassigned/migrated to another
--       tenant, or the broker connection silently dropped. No
--       carry-forward beyond last_snapshot_date — better to under-
--       report MTM than to keep crediting a position the trader
--       no longer holds in the chart's terminal value.
--
-- This is the fix for the May-2026 "PLTR LEAP shows $0 MTM on Mon
-- but -$4,235 in the int_option_contracts headline" reconciliation
-- gap. Pre-fix the spine ended on Friday's snapshot date; the chart
-- "snapped to 0" over the weekend even though the position was
-- still on the books and the int_option_contracts.total_pnl
-- (which reads cur.unrealized_pnl) said -$4,235.
currently_owned as (
    select distinct
        tenant_id,
        account,
        user_id,
        trade_symbol
    from {{ ref('stg_current') }}
    where instrument_type in ('Call', 'Put')
),

-- Daily opening/closing quantities serve two purposes: the realized-basis
-- walk below and an end-of-day "is this OCC actually open?" mask for MTM.
-- One OCC can be closed and later reused before expiry; int_option_contracts
-- deliberately keeps one lifetime row, so the dense spine must independently
-- zero carried marks while history says the quantity is flat.
option_open_events as (
    select
        tenant_id,
        account,
        user_id,
        trade_symbol,
        trade_date as open_event_date,
        sum(abs(quantity)) as opened_qty,
        sum(amount) as opening_cash
    from {{ ref('stg_history') }}
    where instrument_type in ('Call', 'Put')
      and action in ('option_sell_to_open', 'option_buy_to_open')
    group by 1, 2, 3, 4, 5
),

history_close_events as (
    select
        tenant_id,
        account,
        user_id,
        trade_symbol,
        least(trade_date, coalesce(option_expiry, trade_date)) as close_event_date,
        sum(abs(quantity)) as closed_qty,
        sum(amount) as closing_cash
    from {{ ref('stg_history') }}
    where instrument_type in ('Call', 'Put')
      and action in (
          'option_buy_to_close', 'option_sell_to_close',
          'option_expired', 'option_assigned', 'option_exercised'
      )
    group by 1, 2, 3, 4, 5
),

option_quantity_daily as (
    select
        tenant_id,
        account,
        user_id,
        trade_symbol,
        date,
        sum(opened_qty) as opened_qty,
        sum(closed_qty) as closed_qty,
        sum(opened_qty - closed_qty) as qty_delta
    from (
        select
            tenant_id, account, user_id, trade_symbol,
            open_event_date as date,
            opened_qty,
            0.0 as closed_qty
        from option_open_events

        union all

        select
            tenant_id, account, user_id, trade_symbol,
            close_event_date as date,
            0.0 as opened_qty,
            closed_qty
        from history_close_events
    )
    group by 1, 2, 3, 4, 5
),

option_quantity_state as (
    select
        *,
        case
            -- A close on the first observed quantity-event date may belong
            -- to an opening fill outside the broker window. Daily netting
            -- can hide that fact (close 1 + open 2 = +1), so retain it as an
            -- explicit completeness flag for the flat-quantity mask.
            when date = min(date) over (
                partition by tenant_id, account, user_id, trade_symbol
            )
             and coalesce(closed_qty, 0) > 1e-9
            then 1 else 0
        end as history_starts_with_close
    from option_quantity_daily
),

-- Dense date spine across the open lifetime of each contract:
-- [open_date, close_date) for closed contracts (close_date itself is
-- owned by the realized branch), or [open_date, last_snapshot_date]
-- for open contracts that have snapshot data, else just [open_date]
-- alone for open contracts that have NEVER been snapshotted (their
-- contribution is $0 every day under realize-on-close anyway).
-- ``generate_date_array`` is inclusive on both ends, so we subtract
-- 1 day from close_date to get the half-open interval.
contract_lifetime as (
    select
        c.tenant_id,
        c.account,
        c.user_id,
        c.symbol,
        c.trade_symbol,
        c.open_date,
        c.close_date,
        date_d as date
    from contracts c
    left join last_snapshot_per_contract ls
        on c.account = ls.account
        and (c.user_id is not distinct from ls.user_id)
        and (c.tenant_id is not distinct from ls.tenant_id)
        and c.trade_symbol = ls.trade_symbol
    left join currently_owned co
        on c.account = co.account
        and (c.user_id is not distinct from co.user_id)
        and (c.tenant_id is not distinct from co.tenant_id)
        and c.trade_symbol = co.trade_symbol
    cross join unnest(
        generate_date_array(
            c.open_date,
            case
                -- Closed: spine ends day before close_date (realized
                -- branch owns close_date itself).
                when c.close_date is not null
                    then date_sub(c.close_date, interval 1 day)
                -- Open AND still in today's broker snapshot: extend
                -- spine to current_date() so the carry-forward
                -- window function propagates the last-known MTM
                -- across the snapshot-vs-today gap. Without this,
                -- a Friday-synced position has $0 MTM on Mon/Tue
                -- and the chart "snaps to 0" while the headline
                -- KPI (which reads stg_current live) says
                -- -$4,235. See currently_owned CTE header.
                when co.trade_symbol is not null
                    then current_date()
                -- Open with snapshot history but not currently
                -- owned (tenant migration / dropped connection):
                -- cap at last_snapshot_date — better to
                -- under-report MTM than to credit a position the
                -- trader no longer holds.
                --
                -- ``greatest(last_snapshot, open_date)`` because
                -- snapshot history can predate open_date for
                -- tenant-migrated contracts. Real example May 2026:
                -- RDDT 135C synced under (Schwab Account, NULL) on
                -- 5/8, then reassigned to (Schwab Account, uid=7) on
                -- 5/12 by the orphan-id cleanup script. The new
                -- tenant's int_option_contracts row sees open_date=
                -- 5/12 (the assignment day) but the snapshot table
                -- has 5/8 rows under uid=7 (the assignment also
                -- moved historical snapshot rows). Without
                -- ``greatest``, generate_date_array(5/12, 5/8) is
                -- empty and the contract contributes nothing — even
                -- though stg_current has a fresh today snapshot. The
                -- ``greatest`` floor ensures at least one row gets
                -- generated so today's snapshot lands on the chart.
                when ls.last_snapshot_date is not null
                    then greatest(ls.last_snapshot_date, c.open_date)
                -- Open with no snapshot ever: spine is just
                -- [open_date]. Contribution is $0 (defer to close).
                else c.open_date
            end
        )
    ) as date_d
    -- Defensive: if open_date > close_date for some pathological
    -- contract (synthetic snapshot_only contracts can have close_date
    -- equal to open_date when the contract is born already-closed),
    -- generate_date_array returns empty → no spurious rows.
),

-- Carry-forward last-known snapshot value per contract per date.
--
-- This uses a UNION-then-window pattern instead of a LEFT JOIN
-- because snapshot dates can fall OUTSIDE the contract's lifetime
-- spine (e.g. tenant-migrated contracts where the snapshot table
-- has rows from BEFORE open_date — see contract_lifetime header).
-- A simple LEFT JOIN on cl.date = s.date wouldn't see those earlier
-- snapshots and carry-forward via window inside the spine alone
-- would miss them entirely. By unioning all snapshot rows into the
-- spine, the window function can carry forward snapshots from
-- before open_date through the lifetime; we then re-join the spine
-- to retain only lifetime dates. If no snapshot has been recorded
-- for this contract yet, mtm_unrealized stays NULL (pre-snapshot
-- warm-up window) and downstream COALESCE-to-0 emits a $0
-- contribution for that day.
spine_with_snapshots as (
    select
        cl.tenant_id,
        cl.account,
        cl.user_id,
        cl.symbol,
        cl.trade_symbol,
        cl.date,
        cast(null as float64) as snap_mtm,
        cast(null as float64) as qty_delta,
        0 as mark_epoch_delta,
        0 as history_starts_with_close,
        2 as row_kind,
        true as in_lifetime
    from contract_lifetime cl
    union all
    select
        s.tenant_id,
        s.account,
        s.user_id,
        s.symbol,
        s.trade_symbol,
        s.date,
        s.mtm_unrealized_pnl as snap_mtm,
        cast(null as float64) as qty_delta,
        0 as mark_epoch_delta,
        0 as history_starts_with_close,
        1 as row_kind,
        false as in_lifetime
    from snapshots s
    union all
    select
        q.tenant_id,
        q.account,
        q.user_id,
        c.symbol,
        q.trade_symbol,
        q.date,
        cast(null as float64) as snap_mtm,
        q.qty_delta,
        case
            -- A mark describes the quantity that existed when it was taken.
            -- Any fill changes that quantity, so a new valuation epoch must
            -- wait for its own snapshot instead of inheriting the old mark.
            when coalesce(q.opened_qty, 0) > 1e-9
              or coalesce(q.closed_qty, 0) > 1e-9
            then 1 else 0
        end as mark_epoch_delta,
        q.history_starts_with_close,
        0 as row_kind,
        false as in_lifetime
    from option_quantity_state q
    join contracts c
      on (q.tenant_id is not distinct from c.tenant_id)
     and q.account = c.account
     and (q.user_id is not distinct from c.user_id)
     and q.trade_symbol = c.trade_symbol
),
spine_state as (
    select
        tenant_id,
        account,
        user_id,
        symbol,
        trade_symbol,
        date,
        snap_mtm,
        in_lifetime,
        row_kind,
        sum(qty_delta) over (
            partition by tenant_id, account, user_id, trade_symbol
            order by date, row_kind  -- quantity event before EOD mark
            rows between unbounded preceding and current row
        ) as running_qty,
        sum(mark_epoch_delta) over (
            partition by tenant_id, account, user_id, trade_symbol
            order by date, row_kind
            rows between unbounded preceding and current row
        ) as mark_epoch,
        max(history_starts_with_close) over (
            partition by tenant_id, account, user_id, trade_symbol
        ) as history_starts_with_close
    from spine_with_snapshots
),
spine_filled as (
    select
        tenant_id,
        account,
        user_id,
        symbol,
        trade_symbol,
        date,
        in_lifetime,
        row_kind,
        last_value(snap_mtm ignore nulls) over (
            partition by
                tenant_id, account, user_id, trade_symbol, mark_epoch
            order by date, row_kind
            rows between unbounded preceding and current row
        ) as mtm_unrealized_pnl,
        running_qty,
        history_starts_with_close,
        min(running_qty) over (
            partition by tenant_id, account, user_id, trade_symbol
        ) as min_running_qty,
        last_value(running_qty ignore nulls) over (
            partition by tenant_id, account, user_id, trade_symbol
            order by date, row_kind
            rows between unbounded preceding and unbounded following
        ) as final_running_qty
    from spine_state
),
-- Restrict back to lifetime-only dates. Multiple rows can exist per
-- (contract, date) when both a lifetime row AND a snapshot row landed
-- on the same date; pick exactly one via row_number.
contract_daily_mtm as (
    select
        tenant_id,
        account,
        user_id,
        symbol,
        trade_symbol,
        date,
        mtm_unrealized_pnl,
        running_qty,
        min_running_qty,
        history_starts_with_close,
        final_running_qty
    from (
        select *,
               row_number() over (
                   partition by tenant_id, account, user_id, trade_symbol, date
                   order by in_lifetime desc  -- prefer the lifetime row
               ) as rn
        from spine_filled
        where in_lifetime
    )
    where rn = 1
),

open_mtm as (
    select
        d.tenant_id,
        d.account,
        d.user_id,
        d.symbol,
        d.trade_symbol,
        d.date,
        case
            -- Only complete quantity history can prove a flat gap. A broker
            -- window that starts with a close is explicitly flagged because
            -- same-day netting may hide the missing opening quantity.
            when d.min_running_qty is not null
             and d.min_running_qty >= -1e-9
             and coalesce(d.history_starts_with_close, 0) = 0
             -- An Open contract whose observed tape nets to zero began
             -- before the history window or has ambiguous same-day ordering.
             -- Its live mark is evidence; do not fail closed on quantity.
             and not (
                 lower(trim(coalesce(c.status, ''))) = 'open'
                 and abs(coalesce(d.final_running_qty, 0)) < 1e-9
             )
             and abs(coalesce(d.running_qty, 0)) < 1e-9
            then 0.0
            else coalesce(d.mtm_unrealized_pnl, 0)
        end as pnl_today,
        false as is_realized_close
    from contract_daily_mtm d
    join contracts c
      on (d.tenant_id is not distinct from c.tenant_id)
     and d.account = c.account
     and (d.user_id is not distinct from c.user_id)
     and d.trade_symbol = c.trade_symbol
),

-- Realized credit. Most contracts have one close date and retain the
-- contract-level row. A contract reduced on several dates needs one
-- INCREMENTAL row per date; putting its cumulative realized_pnl on only the
-- latest date erases the earlier result and overstates the latest session.
--
-- Uses ``realized_pnl`` (from int_option_contracts). For a fully-closed
-- contract this equals net_cash_flow (OTM expiry → premium; BTC → premium
-- − cost-to-close; assignment/exercise → option cash flows only, the
-- underlying stock lives on the equity P&L line) plus, for an ITM
-- cash-settled index with no broker close yet, the estimated intrinsic.
-- Attributed on close_date
-- — identical to the pre-partial-close behavior. For a PARTIAL close the
-- credit is the realized wedge of the sold portion, attributed on the
-- closing-fill date (realized_close_date) even though the contract stays
-- Open; the open remainder is marked to market by the spine above, so the
-- two never overlap in meaning.
--
-- For fully-OPEN contracts (never closed anything) realized_close_date is
-- NULL, so no row is emitted — MTM only, deferring any credit to close.
--
-- stg_history amount is already net cash. Each close takes its share of the
-- still-open average basis carried forward from earlier reductions, so a
-- later scale-in cannot rewrite an earlier close. A same-day reopen that
-- lands exactly when prior quantity is flat starts the next episode and is
-- not basis for that close. The latest row absorbs any small difference
-- versus int_option_contracts.realized_pnl (broker basis, fees, or rounding),
-- so the per-date rows still reconcile exactly to the contract headline.
--
-- That carry is a window (close_basis_walk), not a self-referential CTE.
-- dbt unit tests wrap this model in an outer query, and BigQuery rejects a
-- recursive CTE anywhere except the top-level statement — the warehouse
-- rebuild fails and every later test on this model is skipped.
contract_terminal_events as (
    -- Calendar/snapshot settlement can close a remainder without a broker
    -- history row. Once int_option_contracts dates that terminal event, add
    -- the still-open quantity here so the residual lands on that date.
    select
        c.tenant_id,
        c.account,
        c.user_id,
        c.trade_symbol,
        c.realized_close_date as close_event_date,
        greatest(
            coalesce(c.contracts_sold_to_open, 0)
            + coalesce(c.contracts_bought_to_open, 0)
            - coalesce(c.contracts_closed, 0),
            0
        ) as closed_qty,
        0.0 as closing_cash
    from contracts c
    where c.realized_close_date is not null
      and not exists (
          select 1
          from history_close_events h
          where (h.tenant_id is not distinct from c.tenant_id)
            and h.account = c.account
            and (h.user_id is not distinct from c.user_id)
            and h.trade_symbol = c.trade_symbol
            and h.close_event_date = c.realized_close_date
      )
),

option_close_events as (
    select * from history_close_events
    union all
    select * from contract_terminal_events
),

option_open_totals as (
    select
        tenant_id,
        account,
        user_id,
        trade_symbol,
        sum(opened_qty) as total_opened_qty
    from option_open_events
    group by 1, 2, 3, 4
),

close_running as (
    select
        ce.tenant_id,
        ce.account,
        ce.user_id,
        ce.trade_symbol,
        ce.close_event_date,
        ce.closed_qty,
        ce.closing_cash,
        count(*) over (
            partition by ce.tenant_id, ce.account, ce.user_id, ce.trade_symbol
        ) as close_date_count,
        sum(ce.closed_qty) over (
            partition by ce.tenant_id, ce.account, ce.user_id, ce.trade_symbol
        ) as total_closed_qty,
        sum(ce.closed_qty) over (
            partition by ce.tenant_id, ce.account, ce.user_id, ce.trade_symbol
            order by ce.close_event_date
            rows between unbounded preceding and current row
        ) as cumulative_closed_qty
    from option_close_events ce
),

open_state_at_close as (
    select
        cr.*,
        coalesce(sum(
            case when oe.open_event_date < cr.close_event_date
                 then oe.opened_qty else 0 end
        ), 0) as prior_opened_qty,
        coalesce(sum(
            case when oe.open_event_date < cr.close_event_date
                 then oe.opening_cash else 0 end
        ), 0) as prior_opening_cash,
        coalesce(sum(
            case when oe.open_event_date = cr.close_event_date
                 then oe.opened_qty else 0 end
        ), 0) as same_day_opened_qty,
        coalesce(sum(
            case when oe.open_event_date = cr.close_event_date
                 then oe.opening_cash else 0 end
        ), 0) as same_day_opening_cash,
        coalesce(ot.total_opened_qty, 0) as total_opened_qty
    from close_running cr
    left join option_open_events oe
      on (cr.tenant_id is not distinct from oe.tenant_id)
     and cr.account = oe.account
     and (cr.user_id is not distinct from oe.user_id)
     and cr.trade_symbol = oe.trade_symbol
     and oe.open_event_date <= cr.close_event_date
    left join option_open_totals ot
      on (cr.tenant_id is not distinct from ot.tenant_id)
     and cr.account = ot.account
     and (cr.user_id is not distinct from ot.user_id)
     and cr.trade_symbol = ot.trade_symbol
    -- Name every close_running column. cr.* turns each window result
    -- into a group-by member, and an ordinal list drops whichever
    -- column lands past the last number.
    group by
        cr.tenant_id,
        cr.account,
        cr.user_id,
        cr.trade_symbol,
        cr.close_event_date,
        cr.closed_qty,
        cr.closing_cash,
        cr.close_date_count,
        cr.total_closed_qty,
        cr.cumulative_closed_qty,
        ot.total_opened_qty
),

close_state_floor as (
    select
        *,
        cumulative_closed_qty - closed_qty as prior_cumulative_closed_qty,
        -- A negative prefix is an unmatched pre-window close, not inventory
        -- that a later opening must fill. Normally the end-of-day net finds
        -- that prefix. When the first known close and a reopen share a date,
        -- same-day netting hides it; the lifetime close/open deficit proves
        -- how much of that pre-open balance may be reflected below zero.
        least(
            prior_opened_qty + same_day_opened_qty - cumulative_closed_qty,
            greatest(
                prior_opened_qty - cumulative_closed_qty,
                -greatest(total_closed_qty - total_opened_qty, 0)
            )
        ) as raw_qty_after_close
    from open_state_at_close
),

close_state_floors as (
    select
        *,
        least(
            0,
            coalesce(
                min(raw_qty_after_close) over (
                    partition by tenant_id, account, user_id, trade_symbol
                    order by close_event_date
                    rows between unbounded preceding and 1 preceding
                ),
                0
            )
        ) as prior_qty_floor,
        least(
            0,
            min(raw_qty_after_close) over (
                partition by tenant_id, account, user_id, trade_symbol
                order by close_event_date
                rows between unbounded preceding and current row
            )
        ) as qty_floor_through_close
    from close_state_floor
),

close_state_available as (
    select
        *,
        -- Reflect the daily quantity walk at zero. This is the quantity
        -- genuinely carried into the close date after prior basis-less
        -- closes have been discarded. Raw cumulative closes permanently
        -- offset later openings and can otherwise hide a flat-and-reopen
        -- boundary.
        prior_opened_qty - prior_cumulative_closed_qty
        - prior_qty_floor as prior_open_qty_available
    from close_state_floors
),

close_state_quantities as (
    select
        *,
        -- Every new negative floor is an additional close with no visible
        -- opening basis. This handles repeated pre-window reductions, even
        -- when each shares a date with a reopen and end-of-day netting would
        -- otherwise hide the deficit.
        least(
            closed_qty,
            greatest(prior_qty_floor - qty_floor_through_close, 0)
        ) as basisless_closed_qty
    from close_state_available
),

close_state_base as (
    select
        *,
        greatest(closed_qty - basisless_closed_qty, 0)
            as allocatable_closed_qty,
        -- A close can flatten the quantity carried into the day, then consume
        -- part of a same-day reopen. Keep those as two basis events. Pooling
        -- both episodes would average the old and new premiums together and
        -- shift realized P&L between this date and the next close.
        same_day_opened_qty > 0
        and prior_open_qty_available > 1e-9
        and closed_qty - basisless_closed_qty
            - prior_open_qty_available > 1e-9
            as crosses_prior_flat_boundary
    from close_state_quantities
),

close_state as (
    select
        tenant_id,
        account,
        user_id,
        trade_symbol,
        close_event_date,
        case
            when crosses_prior_flat_boundary
            then prior_open_qty_available
            else allocatable_closed_qty
        end as closed_qty,
        case
            when crosses_prior_flat_boundary then 0.0
            else closing_cash
        end as closing_cash,
        close_date_count,
        -- stg_history has a date but no reliable intraday fill order. At an
        -- exact flat boundary, a same-day open is the next episode (close,
        -- then reopen), not basis for the episode that just closed. This is
        -- the FIFO interpretation and prevents the reopen premium from being
        -- shifted onto the earlier close. A first-day round trip still needs
        -- its same-day open because cumulative closes exceed prior opens.
        case
            when basisless_closed_qty > 1e-9
             and allocatable_closed_qty <= 1e-9
            then prior_opened_qty
            when crosses_prior_flat_boundary
            then prior_opened_qty
            when same_day_opened_qty > 0
             and abs(
                 allocatable_closed_qty - prior_open_qty_available
             ) <= 1e-9
            then prior_opened_qty
            else prior_opened_qty + same_day_opened_qty
        end as opened_qty_to_date,
        case
            when basisless_closed_qty > 1e-9
             and allocatable_closed_qty <= 1e-9
            then prior_opening_cash
            when crosses_prior_flat_boundary
            then prior_opening_cash
            when same_day_opened_qty > 0
             and abs(
                 allocatable_closed_qty - prior_open_qty_available
             ) <= 1e-9
            then prior_opening_cash
            else prior_opening_cash + same_day_opening_cash
        end as opening_cash_to_date,
        1 as close_event_seq
    from close_state_base

    union all

    select
        tenant_id,
        account,
        user_id,
        trade_symbol,
        close_event_date,
        allocatable_closed_qty - prior_open_qty_available as closed_qty,
        closing_cash,
        close_date_count,
        prior_opened_qty + same_day_opened_qty as opened_qty_to_date,
        prior_opening_cash + same_day_opening_cash as opening_cash_to_date,
        2 as close_event_seq
    from close_state_base
    where crosses_prior_flat_boundary
),

allocatable_close_state as (
    -- A broker window can begin with a close whose opening fill is absent.
    -- The basis walk cannot allocate missing opening cash, so number only
    -- the later allocatable closes contiguously.  The basis-less close cash
    -- is still emitted below on its actual date.
    select
        *,
        row_number() over (
            partition by tenant_id, account, user_id, trade_symbol
            order by close_event_date, close_event_seq
        ) as basis_event_num
    from close_state
    where opened_qty_to_date > 0
),

close_basis_deltas as (
    -- opened_qty_to_date is nondecreasing across close dates: a same-day
    -- reopen excluded at a flat boundary shows up as this delta on the
    -- next close, which is the same quantity the old row-by-row step
    -- added as opened_qty_to_date - opened_qty_seen.
    select
        cs.*,
        cs.opened_qty_to_date - coalesce(
            lag(cs.opened_qty_to_date) over (
                partition by cs.tenant_id, cs.account, cs.user_id, cs.trade_symbol
                order by cs.basis_event_num
            ),
            0
        ) as opened_qty_delta,
        cs.opening_cash_to_date - coalesce(
            lag(cs.opening_cash_to_date) over (
                partition by cs.tenant_id, cs.account, cs.user_id, cs.trade_symbol
                order by cs.basis_event_num
            ),
            0
        ) as opening_cash_delta
    from allocatable_close_state cs
),

close_basis_cum as (
    select
        d.*,
        sum(d.opened_qty_delta - d.closed_qty) over (
            partition by d.tenant_id, d.account, d.user_id, d.trade_symbol
            order by d.basis_event_num
            rows between unbounded preceding and current row
        ) as qty_cum
    from close_basis_deltas d
),

close_basis_remaining as (
    -- Lift the cumulative (opens - closes) so it never stays negative.
    -- An over-close clamps to flat; the next open is a new pile of
    -- contracts, not a fill of a hole. That is
    -- greatest(prior_remaining + new_opens - closed, 0).
    select
        c.*,
        c.qty_cum - least(
            0,
            min(c.qty_cum) over (
                partition by c.tenant_id, c.account, c.user_id, c.trade_symbol
                order by c.basis_event_num
                rows between unbounded preceding and current row
            )
        ) as remaining_open_qty
    from close_basis_cum c
),

close_basis_available as (
    select
        r.*,
        greatest(
            coalesce(
                lag(r.remaining_open_qty) over (
                    partition by r.tenant_id, r.account, r.user_id, r.trade_symbol
                    order by r.basis_event_num
                ),
                0
            ) + r.opened_qty_delta,
            0
        ) as available_qty
    from close_basis_remaining r
),

close_basis_ratios as (
    select
        a.*,
        least(
            coalesce(safe_divide(a.closed_qty, a.available_qty), 0),
            1.0
        ) as close_fraction,
        1.0 - least(
            coalesce(safe_divide(a.closed_qty, a.available_qty), 0),
            1.0
        ) as retain_ratio
    from close_basis_available a
),

close_basis_flags as (
    -- A close that consumes every contract still open ends the episode.
    -- The next close must not inherit that episode's basis. The first
    -- close of a contract starts an episode too.
    select
        q.*,
        case
            when coalesce(
                lag(q.close_fraction) over (
                    partition by q.tenant_id, q.account, q.user_id, q.trade_symbol
                    order by q.basis_event_num
                ),
                1
            ) >= 1
            then 1
            else 0
        end as starts_episode
    from close_basis_ratios q
),

close_basis_episodes as (
    select
        f.*,
        sum(f.starts_episode) over (
            partition by f.tenant_id, f.account, f.user_id, f.trade_symbol
            order by f.basis_event_num
            rows between unbounded preceding and current row
        ) as basis_episode
    from close_basis_flags f
),

close_basis_logs as (
    -- Inside an episode every prior retain ratio is in (0, 1]. The
    -- running sum of ln(retain) is the log of the product that scales
    -- older opening cash down to what is still open. The episode-ending
    -- row has retain 0, so its ln is left null and is not part of any
    -- later product (that row is the last one in the episode).
    select
        e.*,
        coalesce(
            sum(
                case
                    when e.retain_ratio > 0 then ln(e.retain_ratio)
                    else null
                end
            ) over (
                partition by
                    e.tenant_id, e.account, e.user_id, e.trade_symbol, e.basis_episode
                order by e.basis_event_num
                rows between unbounded preceding and 1 preceding
            ),
            0
        ) as log_retain_before
    from close_basis_episodes e
),

close_basis_cash as (
    -- available opening cash at this close =
    --   sum_{j in episode, j <= i}(opening_cash_delta_j * product of retain
    --   ratios from j through i-1).
    -- The product is exp(log_retain_before_i - log_retain_before_j).
    -- Factoring exp(log_retain_before_i) out of the sum leaves a plain
    -- running sum. A new episode has log_retain_before 0, so it starts
    -- from that close's own opening cash.
    select
        l.*,
        exp(l.log_retain_before) * sum(
            l.opening_cash_delta * exp(-l.log_retain_before)
        ) over (
            partition by
                l.tenant_id, l.account, l.user_id, l.trade_symbol, l.basis_episode
            order by l.basis_event_num
            rows between unbounded preceding and current row
        ) as available_opening_cash
    from close_basis_logs l
),

close_basis_walk as (
    select
        c.*,
        c.opened_qty_to_date as opened_qty_seen,
        c.opening_cash_to_date as opening_cash_seen,
        c.available_opening_cash * (1.0 - c.close_fraction)
            as remaining_opening_cash,
        c.available_opening_cash * c.close_fraction
            as allocated_opening_cash
    from close_basis_cash c
),

multi_close_raw as (
    select
        walk.tenant_id,
        walk.account,
        walk.user_id,
        walk.trade_symbol,
        walk.close_event_date,
        walk.close_date_count,
        sum(walk.closing_cash + walk.allocated_opening_cash) as raw_increment
    from close_basis_walk walk
    where walk.close_date_count > 1
    group by 1, 2, 3, 4, 5, 6

    union all

    -- A close can predate the broker's available opening history.  Its
    -- opening basis is unknowable, but its closing cash is known.  Keep that
    -- cash on the close session instead of moving it into a later episode's
    -- final reconciliation row.  A basis-less close never crosses a flat
    -- boundary (that needs prior opened quantity), so it is one event.
    select
        s.tenant_id,
        s.account,
        s.user_id,
        s.trade_symbol,
        s.close_event_date,
        s.close_date_count,
        s.closing_cash as raw_increment
    from close_state s
    where s.close_date_count > 1
      and s.opened_qty_to_date <= 0
),

multi_close_reconciled as (
    select
        r.*,
        sum(r.raw_increment) over (
            partition by r.tenant_id, r.account, r.user_id, r.trade_symbol
        ) as raw_total,
        max(r.close_event_date) over (
            partition by r.tenant_id, r.account, r.user_id, r.trade_symbol
        ) as latest_close_event_date
    from multi_close_raw r
),

multi_close_realized as (
    select
        c.tenant_id,
        c.account,
        c.user_id,
        c.symbol,
        c.trade_symbol,
        r.close_event_date as date,
        r.raw_increment
        + case
            when r.close_event_date = r.latest_close_event_date
            then c.realized_pnl - r.raw_total
            else 0
          end as pnl_today,
        true as is_realized_close
    from multi_close_reconciled r
    join contracts c
      on (r.tenant_id is not distinct from c.tenant_id)
     and r.account = c.account
     and (r.user_id is not distinct from c.user_id)
     and r.trade_symbol = c.trade_symbol
    where c.realized_close_date is not null
),

realized_close as (
    select
        c.tenant_id,
        c.account,
        c.user_id,
        c.symbol,
        c.trade_symbol,
        c.realized_close_date as date,
        c.realized_pnl as pnl_today,
        true as is_realized_close
    from contracts c
    where c.realized_close_date is not null
      and not exists (
          select 1
          from close_state s
          where (s.tenant_id is not distinct from c.tenant_id)
            and s.account = c.account
            and (s.user_id is not distinct from c.user_id)
            and s.trade_symbol = c.trade_symbol
            and s.close_date_count > 1
      )
),

-- v2 tenant_id is carried natively from staging through the contract grain.
all_rows as (
    select * from open_mtm
    union all
    select * from realized_close
    union all
    select * from multi_close_realized
)

select * from all_rows
