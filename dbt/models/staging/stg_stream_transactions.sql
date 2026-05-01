select
    cast(transaction_id as int64)          as transaction_id,
    cast(card_id as int64)                 as card_id,
    merchant_name,
    cast(`timestamp` as timestamp)         as `timestamp`,
    cast(amount as numeric)                as amount,
    location,
    transaction_type,
    cast(related_transaction_id as int64)  as related_transaction_id,
    status
from {{ source('transactions31', 'stream_transactions') }}
