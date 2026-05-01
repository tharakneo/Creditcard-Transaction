select
    cast(card_id as int64)          as card_id,
    cast(customer_id as int64)      as customer_id,
    cast(card_type_id as int64)     as card_type_id,
    card_number,
    expiration_date,
    cast(credit_limit as numeric)   as credit_limit,
    cast(current_balance as numeric) as current_balance,
    issue_date
from {{ source('transactions31', 'cards') }}
