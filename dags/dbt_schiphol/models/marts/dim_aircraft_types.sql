select
    {{ dbt.hash(dbt.concat(["iata_main", "'|'", "iata_sub"])) }} as aircraft_type_key,
    iata_main,
    iata_sub,
    description as aircraft_description
from {{ ref('stg_aircrafttypes') }}
