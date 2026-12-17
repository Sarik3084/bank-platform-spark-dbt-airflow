select
    customer_id,
    category,
    count(1) as duplicate_count
from {{ ref('customer_spend_by_category') }}
group by customer_id, category
having count(1) > 1