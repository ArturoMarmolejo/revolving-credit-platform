select
    plan_id,
    account_id,
    principal,
    promo_apr_pct,
    start_date,
    end_date,
    term_days,
    status                                   as source_status,
    current_date()                           as as_of_date,
    datediff(end_date, current_date())       as days_remaining,
    case
        when end_date < current_date()                    then 'EXPIRED'
        when end_date <= date_add(current_date(), 30)     then 'EXPIRING_30D'
        else 'ACTIVE'
    end                                      as plan_state
from {{ source('silver', 'financing_plans') }}
