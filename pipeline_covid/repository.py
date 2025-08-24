from pipeline_covid.assets import leer_datos, chequeos_entrada, datos_procesados, metricas_exceso, exportar_resultados
from dagster import Definitions

defs = Definitions(
    assets=[
        leer_datos,
        chequeos_entrada,
        datos_procesados,
        metricas_exceso,
        exportar_resultados
    ]
)
