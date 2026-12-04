{% if target.type == 'bigquery' %}
    {% set days_left = "date_diff(end_date, current_date(), day)" %}
    {% set in_30 = "date_add(current_date(), interval 30 day)" %}
{% else %}
    {% set days_left = "datediff(end_date, current_date())" %}
    {% set in_30 = "date_add(current_date(), 30)" %}
{% endif %}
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
    {{ days_left }}                          as days_remaining,
    case
        when end_date < current_date()       then 'EXPIRED'
        when end_date <= {{ in_30 }}         then 'EXPIRING_30D'
        else 'ACTIVE'
    end                                      as plan_state
from {{ source('silver', 'financing_plans') }}
