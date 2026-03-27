import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from dotenv import load_dotenv
from pathlib import Path
import os

output_dir = Path(__file__).resolve().parent.parent / "data"
os.makedirs(output_dir, exist_ok=True)  # crea la carpeta si no existea la carpeta si no existe

# =========================
# Cargar variables de entorno
# =========================

env_path = Path(__file__).resolve().parent.parent / ".env"
load_dotenv(dotenv_path=env_path, override=True)

db_host = os.getenv("POSTGRES_HOST")
db_port = os.getenv("POSTGRES_PORT")
db_name = os.getenv("POSTGRES_DB")
db_user = os.getenv("POSTGRES_USER")
db_password = os.getenv("POSTGRES_PASSWORD")
# db_sslmode = os.getenv("POSTGRES_SSLMODE", "require")



def main():
    conn = None
    cur = None
    try:
        # =========================
        # Conexión a PostgreSQL
        # =========================
        conn = psycopg2.connect(
            host=db_host,
            port=db_port,
            database=db_name,
            user=db_user,
            password=db_password,
            # sslmode=db_sslmode
        )

        cur = conn.cursor()

        # =========================
        # Leer CSVs
        # =========================
        df_migration = pd.read_csv(f"{output_dir}/venezuela_out_migration.csv")
        df_crisis = pd.read_csv(f"{output_dir}/crisis_2019_2022.csv")
        df_freedom = pd.read_csv(f"{output_dir}/libertad.csv")

        # =========================
        # LIMPIEZA MÍNIMA / TIPOS
        # =========================

        # migration_month viene como YYYY-MM -> convertir a fecha válida YYYY-MM-01
        df_migration["migration_month"] = pd.to_datetime(
        df_migration["migration_month"]
        ).dt.date

        # =========================
        # VACIAR TABLAS
        # =========================
        cur.execute("TRUNCATE TABLE raw.migration_flows RESTART IDENTITY;")
        cur.execute("TRUNCATE TABLE raw.crisis;")
        cur.execute("TRUNCATE TABLE raw.freedom;")

        # =========================
        # INSERT raw.migration_flows
        # =========================
        migration_rows = df_migration[[
            "country_from",
            "country_to",
            "migration_month",
            "num_migrants",
            "country_to_name",
            "year"
        ]].values.tolist()

        migration_query = """
            INSERT INTO raw.migration_flows (
                country_from,
                country_to,
                migration_month,
                num_migrants,
                country_to_name,
                year
            ) VALUES %s
        """

        execute_values(cur, migration_query, migration_rows)

        # =========================
        # INSERT raw.crisis
        # =========================
        crisis_rows = df_crisis[[
            "year",
            "poverty_income_pct",
            "extreme_poverty_pct",
            "unemployment_rate",
            "inflation",
            "source_note"
        ]].values.tolist()

        crisis_query = """
            INSERT INTO raw.crisis (
                year,
                poverty_income_pct,
                extreme_poverty_pct,
                unemployment_rate,
                inflation,
                source_note
            ) VALUES %s
        """

        execute_values(cur, crisis_query, crisis_rows)

        # =========================
        # INSERT raw.freedom
        # =========================
        freedom_rows = df_freedom[[
            "year",
            "freedom_score",
            "political_prisoners",
            "civic_space_score",
            "repression_level"
        ]].values.tolist()

        freedom_query = """
            INSERT INTO raw.freedom (
                year,
                freedom_score,
                political_prisoners,
                civic_space_score,
                repression_level
            ) VALUES %s
        """

        execute_values(cur, freedom_query, freedom_rows)

        # =========================
        # Confirmar transacción
        # =========================
        conn.commit()

        print("✅ Datos cargados correctamente en:")
        print("   - raw.migration_flows")
        print("   - raw.crisis")
        print("   - raw.freedom")

    except Exception as e:
        if conn:
            conn.rollback()
        print(f"❌ Error durante la carga: {e}")

    finally:
        if cur:
            cur.close()
        if conn:
            conn.close()
            
if __name__ == "__main__":
    main()            
            