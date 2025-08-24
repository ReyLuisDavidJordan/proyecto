import pandas as pd
import requests
from io import StringIO
from dagster import asset, AssetIn, asset_check, AssetCheckResult, Definitions, AssetChecksDefinition

# 0. Filtros configurables
@asset
def filtros():
    return {
        "paises": ["Ecuador", "Peru"],  
        "columnas": [
            "location",
            "date",
            "new_cases",
            "people_vaccinated",
            "population",
            "excess_mortality_cumulative"  # para métricas de exceso
        ]
    }

# 1. Leer datos desde la URL oficial (sin transformar)
@asset(ins={"filtros": AssetIn()})
def leer_datos(filtros: dict):
    URL = "https://covid.ourworldindata.org/data/owid-covid-data.csv"
    r = requests.get(URL)
    r.raise_for_status()
    df = pd.read_csv(StringIO(r.text))
    df.columns = df.columns.str.strip()
    return df

# 2. Chequeos de entrada (asset checks)
@asset_check(asset="leer_datos")
def chequeos_entrada(leer_datos: pd.DataFrame):
    resultados = []

    # Check 1: columnas clave no nulas
    for col in ["location", "date", "population"]:
        if col in leer_datos.columns:
            nulos = int(leer_datos[col].isna().sum())
            resultados.append(
                AssetCheckResult(
                    passed=nulos == 0,
                    metadata={"columna": col, "filas_afectadas": nulos, "regla": f"{col} no nulo"}
                )
            )

    # Check 2: fechas ≤ hoy
    if "date" in leer_datos.columns:
        leer_datos["date"] = pd.to_datetime(leer_datos["date"], errors='coerce')
        filas_futuras = int((leer_datos["date"] > pd.Timestamp.today()).sum())
        resultados.append(
            AssetCheckResult(
                passed=filas_futuras == 0,
                metadata={"filas_afectadas": filas_futuras, "regla": "max(date) <= hoy"}
            )
        )

    # Check 3: población positiva
    if "population" in leer_datos.columns:
        poblacion_negativa = int((leer_datos["population"] <= 0).sum())
        resultados.append(
            AssetCheckResult(
                passed=poblacion_negativa == 0,
                metadata={"filas_afectadas": poblacion_negativa, "regla": "population > 0"}
            )
        )

    # Check 4: new_cases ≥ 0 (permitimos negativos pero documentamos)
    if "new_cases" in leer_datos.columns:
        new_cases_neg = int((leer_datos["new_cases"] < 0).sum())
        resultados.append(
            AssetCheckResult(
                passed=True,  # permitimos negativos pero documentamos
                metadata={
                    "filas_afectadas": new_cases_neg,
                    "regla": "new_cases < 0",
                    "nota": "permitidos si documentados"
                }
            )
        )

    return resultados

# 3. Procesar datos (limpieza y filtrado)
@asset(ins={"leer_datos": AssetIn(), "filtros": AssetIn()})
def datos_procesados(leer_datos: pd.DataFrame, filtros: dict) -> pd.DataFrame:
    df = leer_datos.copy()

    # 1. Eliminar filas con nulos en new_cases o people_vaccinated
    df = df.dropna(subset=["new_cases", "people_vaccinated"])

    # 2. Eliminar duplicados
    df = df.drop_duplicates()

    # 3. Filtrar por países configurados
    df = df[df["location"].isin(filtros["paises"])]

    # 4. Seleccionar columnas esenciales
    columnas_finales = [col for col in filtros["columnas"] if col in df.columns]
    df = df[columnas_finales]

    return df

# 4. Calcular métricas (ejemplo: exceso de mortalidad acumulada suavizada)
@asset(ins={"datos_procesados": AssetIn()})
def metricas_exceso(datos_procesados: pd.DataFrame) -> pd.DataFrame:
    df = datos_procesados.copy()
    if "excess_mortality_cumulative" in df.columns:
        df = df.sort_values(["location", "date"])
        df["exceso_7d"] = df.groupby("location")["excess_mortality_cumulative"].transform(
            lambda x: x.rolling(7, min_periods=1).mean()
        )
        return df[["location", "date", "exceso_7d"]]
    else:
        return pd.DataFrame()

# 5. Exportar resultados
@asset(ins={"metricas_exceso": AssetIn()})
def exportar_resultados(metricas_exceso: pd.DataFrame):
    if not metricas_exceso.empty:
        metricas_exceso.to_csv("metricas_exceso.csv", index=False)
        print("Resultados exportados en 'metricas_exceso.csv'")
    else:
        print("No se generaron métricas porque faltaba la columna de exceso de mortalidad")

# 6. Perfilado de datos (EDA)
@asset(ins={"leer_datos": AssetIn()})
def perfilado_datos(leer_datos: pd.DataFrame):
    perfilado = {}

    # Columnas y tipos
    perfilado["columnas"] = str(leer_datos.dtypes.astype(str).to_dict())

    # Min, max y % faltantes para new_cases y people_vaccinated
    for col in ["new_cases", "people_vaccinated"]:
        if col in leer_datos.columns:
            perfilado[f"{col}_min"] = leer_datos[col].min()
            perfilado[f"{col}_max"] = leer_datos[col].max()
            perfilado[f"{col}_missing_pct"] = float(leer_datos[col].isna().mean() * 100)
        else:
            perfilado[f"{col}_min"] = None
            perfilado[f"{col}_max"] = None
            perfilado[f"{col}_missing_pct"] = None

    # Rango de fechas
    if "date" in leer_datos.columns:
        fechas = pd.to_datetime(leer_datos["date"], errors="coerce")
        perfilado["fecha_min"] = str(fechas.min())
        perfilado["fecha_max"] = str(fechas.max())
    else:
        perfilado["fecha_min"] = None
        perfilado["fecha_max"] = None

    # Guardar CSV
    perfilado_df = pd.DataFrame.from_dict(perfilado, orient="index", columns=["valor"])
    perfilado_df.to_csv("tabla_perfilado.csv")
    print("Perfilado guardado en 'tabla_perfilado.csv'")

    return perfilado_df

# -----------------------------
# Definición para Dagster
# -----------------------------
defs = Definitions(
    assets=[
        filtros,
        leer_datos,
        datos_procesados,
        metricas_exceso,
        exportar_resultados,
        perfilado_datos,
    ],
    asset_checks=[chequeos_entrada],
)
