select payment_type, payment_name
from {{ ref('payment_types') }}
