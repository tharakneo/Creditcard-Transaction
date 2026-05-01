-- Fails if any transaction is still 'pending' after the batch run
select *
from {{ ref('int_approved_transactions') }}
where status = 'pending'
