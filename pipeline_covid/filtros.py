from dagster import asset

@asset
def filtros():
    return {
        "paises": ["Ecuador", "Peru"],  # aquí puedes cambiar o agregar países
        "columnas": [
            "country",
            "date",
            "excess_mortality_cumulative",
            "excess_mortality_cumulative_absolute",
            "new_cases",
            "people_vaccinated"
        ]
    }
