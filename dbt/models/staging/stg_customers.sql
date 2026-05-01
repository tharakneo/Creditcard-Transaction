select
    cast(customer_id as int64)      as customer_id,
    name,
    phone_number,
    address,
    email,
    cast(credit_score as int64)     as credit_score,
    cast(annual_income as numeric)  as annual_income
from {{ source('transactions31', 'customers') }}
