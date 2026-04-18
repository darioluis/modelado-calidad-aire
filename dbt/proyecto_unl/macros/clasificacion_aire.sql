{% macro clasificar_ica(indice) %}
    CASE 
        WHEN {{ indice }} <= 50 THEN 'Bueno'
        WHEN {{ indice }} > 50 AND {{ indice }} <= 100 THEN 'Moderado'
        WHEN {{ indice }} > 100 THEN 'Dañino'
        ELSE 'Desconocido'
    END
{% endmacro %}
