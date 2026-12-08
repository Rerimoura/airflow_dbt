-- Grão: um voo físico operado. A API lista cada código compartilhado (codeshare) como um registro
-- próprio (ex.: KL1283 e DL9179 são o mesmo voo); main_flight aponta para o voo operador,
-- então mantemos só os registros em que flight_name = main_flight.
-- Atraso = horário real menos horário programado:
-- chegadas usam actual_landing_time; partidas usam actual_off_block_time.
-- Portável: roda no BigQuery e no Snowflake (macros em macros/).
with flights as (

    select * from {{ ref('stg_flights') }}

),

with_delay as (

    select
        *,
        case flight_direction
            when 'A' then {{ minutes_between('schedule_datetime', 'actual_landing_time') }}
            when 'D' then {{ minutes_between('schedule_datetime', 'actual_off_block_time') }}
        end as delay_minutes
    from flights

)

select
    f.flight_id,
    f.flight_direction,
    f.flight_name,
    f.main_flight,
    f.flight_number,
    {{ local_date('f.schedule_datetime', 'Europe/Amsterdam') }} as schedule_date,
    f.schedule_datetime,
    f.airline_iata,
    -- Companhias fora do cadastro da API (ex.: cargueiras) ficam com o código IATA no lugar do nome.
    coalesce(a.airline_name, f.airline_iata, 'Não informada') as airline_name,
    a.iata_code is not null as airline_in_registry,
    case
        when f.aircraft_iata_main is null then null
        else {{ dbt.hash(dbt.concat(["f.aircraft_iata_main", "'|'", "coalesce(f.aircraft_iata_sub, '')"])) }}
    end as aircraft_type_key,
    f.route_first_iata,
    d.city    as route_first_city,
    d.country as route_first_country,
    f.terminal,
    f.gate,
    f.pier,
    f.service_type,
    f.is_operational_flight,
    f.flight_states,
    f.delay_minutes,
    f.delay_minutes > 15 as is_delayed,
    f.last_updated_at,
    f._loaded_at as loaded_at
from with_delay as f
left join {{ ref('dim_airlines') }} as a
    on f.airline_iata = a.iata_code
left join {{ ref('dim_destinations') }} as d
    on f.route_first_iata = d.iata_code
-- main_flight nulo = sem informação de codeshare, mantém o registro
where coalesce(f.main_flight, f.flight_name) = f.flight_name
