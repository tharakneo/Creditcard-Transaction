with score_changes as (
    select
        customer_id,
        {{ credit_score_adjustment('usage_pct') }} as score_change
    from {{ ref('int_customer_usage') }}
)

select
    c.customer_id,
    c.name,
    c.phone_number,
    c.address,
    c.email,
    c.annual_income,
    c.credit_score + coalesce(s.score_change, 0) as credit_score
from {{ ref('stg_customers') }} c
left join score_changes s using (customer_id)
