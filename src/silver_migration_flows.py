from pyspark.sql.functions import col
import psycopg2
from dotenv import load_dotenv
from pathlib import Path
import os


env_path = Path(__file__).resolve().parent.parent / ".env"
load_dotenv(dotenv_path=env_path, override=True)

db_host = os.getenv("POSTGRES_HOST")
db_port = os.getenv("POSTGRES_PORT")
db_name = os.getenv("POSTGRES_DB")
db_user = os.getenv("POSTGRES_USER")
db_password = os.getenv("POSTGRES_PASSWORD")


def main(spark):
    # =========================
    # CONFIG POSTGRES
    # =========================
    postgres_host = db_host
    postgres_port = db_port
    postgres_db = db_name
    postgres_user = db_user
    postgres_password = db_password

    postgres_url = f"jdbc:postgresql://{postgres_host}:{postgres_port}/{postgres_db}?sslmode=require"

    postgres_properties = {
        "user": postgres_user,
        "password": postgres_password,
        "driver": "org.postgresql.Driver"
    }

    try:
        # =========================
        # LEER DESDE RAW.MIGRATION_FLOWS
        # =========================
        df_raw = (
            spark.read
            .jdbc(
                url=postgres_url,
                table="raw.migration_flows",
                properties=postgres_properties
            )
        )

        print("Datos leídos desde raw.migration_flows:")
        df_raw.show()
        df_raw.printSchema()

        # =========================
        # TRANSFORMACIÓN SILVER
        # NO incluir id ni created_at
        # =========================
        df_silver = df_raw.select(
            col("country_from").cast("string").alias("country_from"),
            col("country_to").cast("string").alias("country_to"),
            col("migration_month").cast("date").alias("migration_month"),
            col("num_migrants").cast("int").alias("num_migrants"),
            col("country_to_name").cast("string").alias("country_to_name"),
            col("year").cast("int").alias("year")
        )

        df_silver = df_silver.dropna(subset=["year", "migration_month"])
        df_silver = df_silver.dropDuplicates([
            "country_from",
            "country_to",
            "migration_month",
            "year"
        ])

        print("Datos transformados para silver.migration_flows:")
        df_silver.show()
        df_silver.printSchema()
        print(df_silver.columns)

        # =========================
        # TRUNCATE SILVER.MIGRATION_FLOWS
        # =========================
        conn = psycopg2.connect(
            host=postgres_host,
            port=postgres_port,
            dbname=postgres_db,
            user=postgres_user,
            password=postgres_password,
            sslmode="require"
        )

        cur = conn.cursor()
        cur.execute("TRUNCATE TABLE silver.migration_flows RESTART IDENTITY;")
        conn.commit()
        cur.close()
        conn.close()

        print("Tabla silver.migration_flows vaciada correctamente.")

        # =========================
        # ESCRIBIR EN SILVER.MIGRATION_FLOWS
        # =========================
        (
            df_silver.write
            .jdbc(
                url=postgres_url,
                table="silver.migration_flows",
                mode="append",
                properties=postgres_properties
            )
        )

        print("Datos cargados en silver.migration_flows correctamente.")

    except Exception as e:
        print(f"Error en el pipeline silver.migration_flows: {e}")
        raise
    