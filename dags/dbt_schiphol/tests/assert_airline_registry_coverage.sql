-- Falha (error) se menos de 95% dos voos tiverem a companhia no cadastro da API.
-- Abaixo de 100% já gera o aviso do teste relationships; este aqui só derruba o
-- pipeline se o cadastro de companhias estiver realmente quebrado (ex.: carga vazia).
select
    airline_registry_coverage
from {{ ref('mart_pipeline_status') }}
where airline_registry_coverage < 0.95
