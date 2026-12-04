-- Ledger basis: every POSTED event (payments and reversals) is booked on its own date,
-- exactly how the source ledger counts it. Used for reconciliation against /ledger/totals.
with booked as (
    select
        cast(p.event_ts as date) as business_date,
        a.market,
        p.method,
        p.signed_amount
    from {{ source('silver', 'payments') }} p
    join {{ source('silver', 'accounts') }} a
        on a.account_id = p.account_id
    where p.status = 'POSTED'
)

select
    business_date,
    market,
    method,
    concat(cast(business_date as string), '|', market, '|', method) as ledger_key,
    count(*)                                                        as events,
    sum(signed_amount)                                              as net_amount
from booked
group by business_date, market, method
