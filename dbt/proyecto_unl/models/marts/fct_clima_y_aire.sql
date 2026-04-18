{{ config(materialized='table') }}
WITH clima AS (
    SELECT * FROM {{ ref('stg_clima') }}
),
aire AS (
    SELECT * FROM {{ ref('stg_calidad_aire') }}
)
SELECT 
    COALESCE(c.nombre_ciudad, a.nombre_ciudad) AS nombre_ciudad,
    c.temp_celsius,
    c.condicion_climatica,
    a.indice_ica,
    a.particulas_pm25,
    {{ clasificar_ica('a.indice_ica') }} AS categoria_calidad_aire
FROM clima c
FULL OUTER JOIN aire a ON c.nombre_ciudad = a.nombre_ciudad
