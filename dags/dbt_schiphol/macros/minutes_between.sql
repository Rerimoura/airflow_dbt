{# Minutos inteiros entre dois timestamps (truncando, como o timestamp_diff do BigQuery). #}
{% macro minutes_between(start_ts, end_ts) %}
    {{ return(adapter.dispatch('minutes_between', 'schiphol_dbt')(start_ts, end_ts)) }}
{% endmacro %}

{% macro bigquery__minutes_between(start_ts, end_ts) %}
    timestamp_diff({{ end_ts }}, {{ start_ts }}, minute)
{% endmacro %}

{% macro snowflake__minutes_between(start_ts, end_ts) %}
    trunc(datediff('second', {{ start_ts }}, {{ end_ts }}) / 60)
{% endmacro %}
