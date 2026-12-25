-- A same-day close on a session that is already over, with the
-- settlement close in the price table, is graded. Today before the
-- close is final stays out of this test (option_expiry < today).

with expiry_closes as (
    select
        upper(trim(symbol)) as symbol,
        date as expiry_date,
        any_value(close_price) as close_price
    from {{ ref('stg_daily_prices') }}
    where date is not null
      and close_price is not null
    group by 1, 2
)

select
    q.tenant_id,
    q.trade_symbol,
    q.close_date,
    q.option_expiry
from {{ ref('int_option_exit_quality') }} q
left join expiry_closes exact
    on upper(trim(q.symbol)) = exact.symbol
    and q.option_expiry = exact.expiry_date
left join expiry_closes parent
    on exact.close_price is null
    and q.option_expiry = parent.expiry_date
    and parent.symbol = case upper(trim(q.symbol))
        when 'SPXW' then 'SPX'
        when 'NDXP' then 'NDX'
        when 'RUTW' then 'RUT'
    end
where q.close_type = 'Closed'
  and q.close_date = q.option_expiry
  and q.option_expiry < current_date('America/New_York')
  and coalesce(exact.close_price, parent.close_price) is not null
  and q.contracts > 0
  and (
      q.underlying_close_at_expiry is null
      or q.gradeable_early_close is not true
  )
