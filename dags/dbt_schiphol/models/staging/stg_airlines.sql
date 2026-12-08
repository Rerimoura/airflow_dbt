with source as (

    select * from {{ source('schiphol_raw', 'airlines') }}

),

cleaned as (

    select
        nullif(upper(trim(iata)), '') as iata_code,
        nullif(upper(trim(icao)), '') as icao_code,
        nullif(trim(nvls), '')        as nvls_code,
        trim(name)                    as airline_name,
        _loaded_at
    from source

)

select *
from cleaned
qualify row_number() over (
    partition by iata_code, icao_code, nvls_code
    order by _loaded_at desc
) = 1
