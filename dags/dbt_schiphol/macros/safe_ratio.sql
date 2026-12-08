{# Divisão que devolve nulo (e não erro) quando o denominador é zero. Funciona em qualquer warehouse. #}
{% macro safe_ratio(numerator, denominator) %}
    (({{ numerator }}) * 1.0 / nullif(({{ denominator }}), 0))
{% endmacro %}
