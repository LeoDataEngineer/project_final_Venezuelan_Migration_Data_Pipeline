import pandas as pd
import pycountry
import os

output_dir = "../data"
os.makedirs(output_dir, exist_ok=True)  # crea la carpeta si no existe

## ingestan de datos de migración internacional desde el repositorio de Humanitarian Data Exchange (HDX) y filtra los datos para obtener solo las migraciones salientes de Venezuela. Luego, convierte los códigos ISO-2 de los países de destino a nombres legibles y guarda el resultado en un archivo CSV.

url = "https://data.humdata.org/dataset/e09595bd-f4c5-4a66-8130-5a05f14d5e64/resource/67b2d6fc-ff4f-4d04-a75e-80e3de81b072/download/international_migration_flow.csv"

df_migration = pd.read_csv(url)

venezuela_out = df_migration[
    (df_migration["country_from"] == "VE") & 
    (df_migration["num_migrants"] >= 1)
].copy()



def iso2_a_pais(codigo):
    # Si es nulo
    if pd.isna(codigo):
        return "Desconocido"
    
    # Casos especiales que pycountry puede no resolver bien
    especiales = {
        "XK": "Kosovo",
        "HK": "Hong Kong",
        "MO": "Macao",
        "TW": "Taiwan"
    }
    
    if codigo in especiales:
        return especiales[codigo]
    
    # Buscar país por código ISO-2
    pais = pycountry.countries.get(alpha_2=codigo)
    
    return pais.name if pais else codigo


def main():
    venezuela_out["country_to_name"] = venezuela_out["country_to"].apply(iso2_a_pais)

    # Convertir migration_month a datetime
    venezuela_out["migration_month"] = pd.to_datetime(venezuela_out["migration_month"], format="%Y-%m")

    venezuela_out["year"] = venezuela_out["migration_month"].dt.year

    # venezuela_out.to_csv("../data/venezuela_out_migration.csv", index=False)

   
    venezuela_out.to_csv(f"{output_dir}/venezuela_out_migration.csv", index=False)
if __name__ == "__main__":
    main()