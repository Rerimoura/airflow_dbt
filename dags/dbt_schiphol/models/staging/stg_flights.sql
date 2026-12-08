-- Um registro por voo. O id vem da API e é a chave primária no PostgreSQL (upsert).
-- A deduplicação abaixo é uma salvaguarda caso a raw tenha versões repetidas do mesmo id.
with source as (

    select *
    from {{ source('schiphol_raw', 'flights') }}
    where id is not null

),

deduplicated as (

    select *
    from source
    qualify row_number() over (
        partition by id
        order by last_updated_at desc nulls last, _loaded_at desc
    ) = 1

)

select
    id as flight_id,
    upper(nullif(trim(flight_direction), '')) as flight_direction,   -- A = chegada, D = partida
    nullif(trim(flight_name), '')             as flight_name,
    nullif(trim(flight_number), '')           as flight_number,
    nullif(trim(main_flight), '')             as main_flight,
    upper(nullif(trim(prefix_iata), ''))      as airline_iata,
    upper(nullif(trim(prefix_icao), ''))      as airline_icao,
    upper(nullif(trim(aircrafttype_iata_main), '')) as aircraft_iata_main,
    upper(nullif(trim(aircrafttype_iata_sub), ''))  as aircraft_iata_sub,
    aircraft_registration,
    service_type,
    is_operational_flight,

    -- primeiro aeroporto da lista de rota informada pela API
    upper(nullif(trim({{ dbt.split_part('route', "','", 1) }}), '')) as route_first_iata,
    route,
    codeshares,
    flight_states,
    eu,
    visa,

    terminal,
    gate,
    pier,

    schedule_datetime,
    estimated_landing_time,
    actual_landing_time,
    actual_off_block_time,
    public_estimated_off_block_time,
    last_updated_at,
    _loaded_at

from deduplicated
