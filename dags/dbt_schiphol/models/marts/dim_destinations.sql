select
    iata_code,
    destination_name,
    city,
    country
from {{ ref('stg_destinations') }}
