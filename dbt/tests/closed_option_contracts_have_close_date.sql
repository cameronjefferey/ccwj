/*
    A Closed option contract must have a close_date. int_option_exit_analysis
    (and therefore mart_coaching_signals.total_closed) filters
    `close_date is not null`, while int_strategy_classification counts
    status='Closed'. A snapshot-dropped contract with NULL close_date
    made CHECK 12 fail (run 33301622998): coach lagged classification
    by 1–2 Covered Call / Put Spread contracts.

    Settlement pending is the one Closed row that keeps a NULL close_date
    on purpose. A cash-settled index whose expiry session is over, whose
    next weekday has started, and whose official close is still missing
    is status Closed / close_type 'Settlement pending' with realized and
    total $0 (int_option_contracts). Dating that row would let the coach
    narrate an unsettled contract as a finished $0 close, and booking
    net_cash_flow would be the worthless-win the pending state exists to
    prevent (short_itm_expiry_not_booked_worthless). Run 52173324435
    failed this test on that one row after Yahoo rate-limited the SPXW
    index print and the loader republished prices without it. Coach
    counts skip the same close_type
    (coach_closed_matches_classified_option_contracts). Any other Closed
    row with a NULL close_date still fails here.
*/

select
    tenant_id,
    account,
    user_id,
    trade_symbol,
    status,
    close_type,
    close_date,
    open_date,
    option_expiry
from {{ ref('int_option_contracts') }}
where status = 'Closed'
  and close_date is null
  and coalesce(close_type, '') != 'Settlement pending'
