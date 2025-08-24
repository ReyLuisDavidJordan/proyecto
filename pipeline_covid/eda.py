import pandas as pd


# 1. Cargar CSV

df = pd.read_csv("compact.csv")  
df.columns = df.columns.str.strip() 


# 2. Filtrar países

paises = ["Ecuador", "Peru"]  # reemplaza Perú si quieres otro país comparativo
df = df[df["country"].isin(paises)]


# 3. Mostrar información básica

print("Tipos de columnas:")
print(df.dtypes)
print("\nPrimeras filas:")
print(df.head())


# 4. Columnas a perfilar

columnas_relevantes = [
    "new_cases",
    "people_vaccinated",
    "excess_mortality_cumulative"
]


# 5. Calcular métricas de perfilado

perfilado = []

for col in columnas_relevantes:
    if col in df.columns:
        minimo = df[col].min()
        maximo = df[col].max()
        faltantes = df[col].isna().mean() * 100
        perfilado.append({
            "columna": col,
            "minimo": minimo,
            "maximo": maximo,
            "% faltantes": f"{faltantes:.2f}%"
        })
    else:
        perfilado.append({
            "columna": col,
            "minimo": None,
            "maximo": None,
            "% faltantes": "N/A"
        })

# Rango de fechas
min_fecha = df["date"].min()
max_fecha = df["date"].max()
print(f"\nRango de fechas: {min_fecha} → {max_fecha}")

# -----------------------------
# 6. Guardar perfilado
# -----------------------------
tabla_perfilado = pd.DataFrame(perfilado)
tabla_perfilado.to_csv("tabla_perfilado.csv", index=False)
print("\nPerfilado generado en 'tabla_perfilado.csv'")
