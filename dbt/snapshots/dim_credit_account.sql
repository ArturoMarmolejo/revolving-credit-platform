{% snapshot dim_credit_account %}

{{
    config(
        target_schema=target.schema,
        unique_key='account_id',
        strategy='check',
        check_cols=['market', 'status', 'credit_limit', 'apr_bps',
                    'apr_pct', 'autopay_enabled'],
        file_format='iceberg'
    )
}}

select
    account_id, customer_token, market, status, credit_limit,
    apr_bps, apr_pct, autopay_enabled, opened_date, updated_at
from {{ source('silver', 'accounts') }}

{% endsnapshot %}
