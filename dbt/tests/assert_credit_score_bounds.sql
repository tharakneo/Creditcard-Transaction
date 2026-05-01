-- Fails if any customer credit score falls outside the valid 300–850 range
select *
from {{ ref('final_customers') }}
where credit_score < 300 or credit_score > 850
