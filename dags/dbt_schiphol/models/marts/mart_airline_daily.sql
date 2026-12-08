-- Mart pronto para o dashboard: voos e atraso médio por companhia, dia e direção.
select
    schedule_date,
    flight_direction,
    airline_iata,
    any_value(airline_name) as airline_name,
    count(*)                                              as flights,
    count(case when delay_minutes is not null then 1 end) as flights_with_actuals,
    count(case when is_delayed then 1 end)                as delayed_flights,
    {{ safe_ratio(
        'count(case when is_delayed then 1 end)',
        'count(case when delay_minutes is not null then 1 end)'
    ) }} as delayed_share,
    round(avg(delay_minutes), 1)                          as avg_delay_minutes
from {{ ref('fct_flights') }}
group by schedule_date, flight_direction, airline_iata
