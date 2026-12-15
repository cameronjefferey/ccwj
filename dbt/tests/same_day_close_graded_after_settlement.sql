-- A same-day close on a session that is already over, with the
-- settlement close in the price table, is graded. Today before the
-- close is final stays out of this test (option_expiry < today).

select
    tenant_id,
    trade_symbol,
    close_date,
    option_expiry
from {{ ref('int_option_exit_quality') }}
where close_type = 'Closed'
  and close_date = option_expiry
  and option_expiry < current_date('America/New_York')
  and underlying_close_at_expiry is not null
  and contracts > 0
  and gradeable_early_close is not true
