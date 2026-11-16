-- Ledger basis: every POSTED event (payments and reversals) is booked on its own date,
-- exactly how the source ledger counts it. Used for reconciliation against /ledger/totals.
select
    cast(p.event_ts as date)                                          as business_date,
    a.market,
    p.method,
    concat_ws('|', cast(cast(p.event_ts as date) as string), a.market, p.method) as ledger_key,
    count(*)                                                          as events,
    sum(p.signed_amount)                                              as net_amount
from {{ source('silver', 'payments') }} p
join {{ source('silver', 'accounts') }} a
    on a.account_id = p.account_id
where p.status = 'POSTED'
group by cast(p.event_ts as date), a.market, p.method
