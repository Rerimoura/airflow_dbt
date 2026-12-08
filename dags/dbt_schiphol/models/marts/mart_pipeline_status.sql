-- Uma linha só: de quando são os dados e quanto histórico existe.
-- Alimenta o "última atualização" do dashboard.
select
    max(loaded_at)                                       as last_loaded_at,
    max(last_updated_at)                                 as last_flight_update_at,
    min(schedule_date)                                   as first_schedule_date,
    max(schedule_date)                                   as last_schedule_date,
    count(*)                                             as total_flights,
    count(case when airline_in_registry then 1 end)      as flights_with_airline_in_registry,
    {{ safe_ratio('count(case when airline_in_registry then 1 end)', 'count(*)') }} as airline_registry_coverage
from {{ ref('fct_flights') }}
