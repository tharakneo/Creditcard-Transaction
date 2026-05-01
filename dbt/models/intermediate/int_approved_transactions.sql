select
    transaction_id,
    card_id,
    merchant_name,
    `timestamp`,
    amount,
    location,
    transaction_type,
    related_transaction_id,
    case when status = 'pending' then 'approved' else status end as status
from {{ ref('stg_stream_transactions') }}
