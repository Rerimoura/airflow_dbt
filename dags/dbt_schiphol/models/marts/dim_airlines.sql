-- Uma linha por código IATA. Quando mais de uma companhia usa o mesmo IATA
-- (ex.: companhias extintas), fica a primeira em ordem de ICAO.
select
    iata_code,
    icao_code,
    nvls_code,
    airline_name
from {{ ref('stg_airlines') }}
where iata_code is not null
qualify row_number() over (partition by iata_code order by icao_code, airline_name) = 1
