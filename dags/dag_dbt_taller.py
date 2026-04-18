import os
import subprocess
from datetime import datetime
from airflow.decorators import dag, task
from tenacity import retry, stop_after_attempt, wait_exponential

# ==========================================
# 1. FUNCIÓN DE RESILIENCIA (TENACITY)
# ==========================================
@retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=2, max=10))
def ejecutar_dbt_resiliente(comando: str, directorio: str):
    print(f"Ejecutando: {comando} en {directorio}")
    resultado = subprocess.run(
        comando, cwd=directorio, shell=True, capture_output=True, text=True
    )
    if resultado.returncode != 0:
        print(f"Error dbt:\n{resultado.stderr}\n{resultado.stdout}")
        raise Exception(f"Fallo en: {comando}")
    
    print(f"Éxito:\n{resultado.stdout}")
    return True

# ==========================================
# 2. DEFINICIÓN DEL DAG (TASKFLOW API)
# ==========================================
@dag(
    dag_id='dag_dbt_taller',
    description='Generación y ejecución dinámica de dbt con Jinja y Tenacity',
    schedule_interval=None, 
    start_date=datetime(2026, 2, 10),
    catchup=False,
    tags=['ETL', 'dbt', 'Jinja', 'UNL']
)
def taller_semana10_flujo():
    
    DBT_DIR = "/opt/airflow/dbt/proyecto_unl"

    @task
    def desplegar_codigo_dbt():
        dirs = {
            "staging": os.path.join(DBT_DIR, "models", "staging"),
            "marts": os.path.join(DBT_DIR, "models", "marts"),
            "macros": os.path.join(DBT_DIR, "macros"),
            "seeds": os.path.join(DBT_DIR, "seeds")
        }
        
        for d in dirs.values():
            os.makedirs(d, exist_ok=True)

        # 1. Crear Semillas (CSV)
        with open(os.path.join(dirs["seeds"], "datos_clima.csv"), "w", encoding="utf-8") as f:
            f.write("ciudad,temperatura,clima\nLoja,22,Soleado\nQuito,15,Nublado\nGuayaquil,30,Caluroso\nCuenca,18,Lluvioso")
            
        with open(os.path.join(dirs["seeds"], "calidad_aire.csv"), "w", encoding="utf-8") as f:
            f.write("ciudad_id,indice_ica,particulas_pm25\nLoja,45,12.5\nQuito,110,35.2\nGuayaquil,85,25.0\nCuenca,55,15.1")

        # 2. Crear sources.yml
        with open(os.path.join(dirs["staging"], "sources.yml"), "w", encoding="utf-8") as f:
            f.write("""version: 2
sources:
  - name: raw_data
    schema: public
    tables:
      - name: datos_clima
      - name: calidad_aire
""")

        # 3. Crear Modelos Staging
        with open(os.path.join(dirs["staging"], "stg_clima.sql"), "w", encoding="utf-8") as f:
            f.write("""WITH source AS (
    SELECT * FROM {{ source('raw_data', 'datos_clima') }}
)
SELECT ciudad AS nombre_ciudad, temperatura AS temp_celsius, clima AS condicion_climatica FROM source
""")

        with open(os.path.join(dirs["staging"], "stg_calidad_aire.sql"), "w", encoding="utf-8") as f:
            f.write("""WITH source AS (
    SELECT * FROM {{ source('raw_data', 'calidad_aire') }}
)
SELECT ciudad_id AS nombre_ciudad, indice_ica, particulas_pm25 FROM source
""")

        # 4. Crear Macros en Jinja
        with open(os.path.join(dirs["macros"], "utils_temperatura.sql"), "w", encoding="utf-8") as f:
            f.write("""{% macro celsius_a_fahrenheit(col) %}
ROUND(({{ col }} * 9.0 / 5.0) + 32.0, 2)
{% endmacro %}
""")

        with open(os.path.join(dirs["macros"], "clasificacion_aire.sql"), "w", encoding="utf-8") as f:
            f.write("""{% macro clasificar_ica(indice) %}
    CASE 
        WHEN {{ indice }} <= 50 THEN 'Bueno'
        WHEN {{ indice }} > 50 AND {{ indice }} <= 100 THEN 'Moderado'
        WHEN {{ indice }} > 100 THEN 'Dañino'
        ELSE 'Desconocido'
    END
{% endmacro %}
""")

        # 5. Crear Modelos Marts
        with open(os.path.join(dirs["marts"], "fct_resumen_clima.sql"), "w", encoding="utf-8") as f:
            f.write("""{{ config(materialized='table') }}
{% set climas = ['Soleado', 'Nublado', 'Caluroso', 'Lluvia'] %}
WITH staging AS (
    SELECT * FROM {{ ref('stg_clima') }}
)
SELECT 
    nombre_ciudad,
    {{ celsius_a_fahrenheit('temp_celsius') }} AS temp_fahrenheit,
    {% for clima in climas %}
    SUM(CASE WHEN condicion_climatica = '{{ clima }}' THEN 1 ELSE 0 END) AS dias_{{ clima | lower }}
    {% if not loop.last %} , {% endif %}
    {% endfor %}
FROM staging
GROUP BY nombre_ciudad, temp_celsius
""")

        with open(os.path.join(dirs["marts"], "fct_clima_y_aire.sql"), "w", encoding="utf-8") as f:
            f.write("""{{ config(materialized='table') }}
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
""")
        print("Archivos dbt creados exitosamente mediante Python.")

    @task
    def sembrar_datos():
        ejecutar_dbt_resiliente("dbt seed", DBT_DIR)

    @task
    def ejecutar_transformaciones():
        ejecutar_dbt_resiliente("dbt run", DBT_DIR)

    desplegar_codigo_dbt() >> sembrar_datos() >> ejecutar_transformaciones()

dag_principal = taller_semana10_flujo()