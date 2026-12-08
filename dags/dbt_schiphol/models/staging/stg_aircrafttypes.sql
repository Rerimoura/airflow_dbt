with source as (

    select * from {{ source('schiphol_raw', 'aircrafttypes') }}

),

cleaned as (

    select
        upper(trim(iata_main)) as iata_main,
        upper(trim(iata_sub))  as iata_sub,
        trim(description)      as description,
        _loaded_at
    from source

)

select *
from cleaned
qualify row_number() over (
    partition by iata_main, iata_sub
    order by _loaded_at desc, description
) = 1
