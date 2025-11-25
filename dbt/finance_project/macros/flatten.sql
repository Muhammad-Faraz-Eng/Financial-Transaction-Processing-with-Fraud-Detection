{% macro flatten(col, key) %}
    ({{ col }} ->> '{{ key }}')
{% endmacro %}
