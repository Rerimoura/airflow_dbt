-- Mart para o dashboard: voos e atraso por destino/origem, dia e direção.
-- route_first_iata é o primeiro aeroporto da rota informada pela API.
select
    schedule_date,
    flight_direction,
    route_first_iata                                      as destination_iata,
    any_value(route_first_city)                           as city,
    any_value(route_first_country)                        as country,
    count(*)                                              as flights,
    count(case when delay_minutes is not null then 1 end) as flights_with_actuals,
    count(case when is_delayed then 1 end)                as delayed_flights,
    {{ safe_ratio(
        'count(case when is_delayed then 1 end)',
        'count(case when delay_minutes is not null then 1 end)'
    ) }} as delayed_share,
    round(avg(delay_minutes), 1)                          as avg_delay_minutes
from {{ ref('fct_flights') }}
where route_first_iata is not null
group by schedule_date, flight_direction, route_first_iata
