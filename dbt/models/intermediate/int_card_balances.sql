select
    card_id,
    sum(amount) as total_approved_amount
from {{ ref('int_approved_transactions') }}
where status = 'approved'
group by card_id
