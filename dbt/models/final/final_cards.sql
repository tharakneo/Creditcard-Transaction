with new_balances as (
    select
        c.card_id,
        c.customer_id,
        c.card_type_id,
        c.card_number,
        c.expiration_date,
        c.issue_date,
        c.credit_limit,
        round(c.current_balance + coalesce(b.total_approved_amount, 0), 2) as current_balance
    from {{ ref('stg_cards') }} c
    left join {{ ref('int_card_balances') }} b using (card_id)
),

score_deltas as (
    select
        orig.customer_id,
        updated.credit_score - orig.credit_score as score_delta
    from {{ ref('stg_customers') }} orig
    join {{ ref('final_customers') }} updated using (customer_id)
),

limit_adjusted as (
    select
        nb.card_id,
        nb.customer_id,
        nb.card_type_id,
        nb.card_number,
        nb.expiration_date,
        nb.issue_date,
        nb.current_balance,
        round(
            nb.credit_limit * case
                when sd.score_delta >= 0   then 1.00
                when sd.score_delta <= -20 then 0.85
                when sd.score_delta <= -10 then 0.90
                else                            0.95
            end,
            -2
        ) as credit_limit
    from new_balances nb
    left join score_deltas sd using (customer_id)
)

select * from limit_adjusted
