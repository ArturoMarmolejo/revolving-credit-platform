-- One row per logical payment (AutoPay retries and reversals already collapsed in Silver)
select
    logical_payment_id,
    account_id,
    statement_id,
    method,
    attempts,
    final_status,
    net_amount,
    first_event_ts,
    last_event_ts,
    cast(first_event_ts as date) as payment_date
from {{ source('silver', 'payments_logical') }}
