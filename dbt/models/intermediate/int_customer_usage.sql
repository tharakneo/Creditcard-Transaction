with updated_balances as (
    select
        c.card_id,
        c.customer_id,
        c.credit_limit,
        c.current_balance + coalesce(b.total_approved_amount, 0) as new_balance
    from {{ ref('stg_cards') }} c
    left join {{ ref('int_card_balances') }} b using (card_id)
)

select
    customer_id,
    sum(new_balance)                                        as total_balance,
    sum(credit_limit)                                       as total_limit,
    safe_divide(sum(new_balance), sum(credit_limit)) * 100  as usage_pct
from updated_balances
group by customer_id
