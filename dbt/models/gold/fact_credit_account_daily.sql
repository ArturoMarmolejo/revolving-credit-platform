-- One row per account per day; adds the statement period that day falls into
with daily as (
    select
        account_id,
        cast(first_event_ts as date)                                  as activity_date,
        count(*)                                                      as logical_payments,
        sum(case when final_status = 'POSTED'   then 1 else 0 end)    as posted_payments,
        sum(case when final_status = 'REVERSED' then 1 else 0 end)    as reversed_payments,
        sum(case when attempts > 1              then 1 else 0 end)    as autopay_retried,
        sum(net_amount)                                               as net_collected
    from {{ source('silver', 'payments_logical') }}
    group by account_id, cast(first_event_ts as date)
)

select
    concat_ws('|', d.account_id, cast(d.activity_date as string))     as account_day_key,
    d.*,
    s.statement_id,
    s.closing_balance                                                  as statement_closing_balance,
    s.minimum_due                                                      as statement_minimum_due
from daily d
left join {{ source('silver', 'statements') }} s
    on  s.account_id = d.account_id
    and d.activity_date between s.period_start and s.period_end
