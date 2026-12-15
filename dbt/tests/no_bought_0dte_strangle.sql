-- A call buy and a put buy that both expire the day they were opened
-- stay Long Call and Long Put. Date-only fills must not call that a
-- strangle or a straddle. Longer-dated pairs are not in this test.

select
    tenant_id,
    trade_symbol,
    strategy,
    open_date,
    option_expiry
from {{ ref('int_strategy_classification') }}
where strategy in ('Strangle', 'Straddle')
  and direction = 'Bought'
  and open_date is not null
  and open_date = option_expiry
