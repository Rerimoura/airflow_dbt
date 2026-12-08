-- A tabela raw não tem chave única e é append-only; mantemos um registro por código IATA.
with source as (

    select * from {{ source('schiphol_raw', 'destinations') }}

),

cleaned as (

    select
        nullif(upper(trim(iata)), '') as iata_code,
        trim(name)                    as destination_name,
        nullif(trim(city), '')        as city,
        nullif(trim(country), '')     as country,
        _loaded_at
    from source

)

select *
from cleaned
where iata_code is not null
qualify row_number() over (
    partition by iata_code
    order by _loaded_at desc, destination_name
) = 1
