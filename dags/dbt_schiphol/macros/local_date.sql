{# Data local de um timestamp em um fuso horário IANA (ex.: 'Europe/Amsterdam'). #}
{% macro local_date(ts, tz) %}
    {{ return(adapter.dispatch('local_date', 'schiphol_dbt')(ts, tz)) }}
{% endmacro %}

{% macro bigquery__local_date(ts, tz) %}
    date({{ ts }}, '{{ tz }}')
{% endmacro %}

{% macro snowflake__local_date(ts, tz) %}
    to_date(convert_timezone('{{ tz }}', {{ ts }}))
{% endmacro %}
