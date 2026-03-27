from pyspark.sql.functions import col
from pyspark.sql.types import DecimalType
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

    # Para Aiven, mejor con SSL explícito
    postgres_url = f"jdbc:postgresql://{postgres_host}:{postgres_port}/{postgres_db}?sslmode=require"

    postgres_properties = {
        "user": postgres_user,
        "password": postgres_password,
        "driver": "org.postgresql.Driver"
    }

    try:
        # =========================
        # LEER DESDE RAW.CRISIS
        # =========================
        df_raw = (
            spark.read
            .jdbc(
                url=postgres_url,
                table="raw.crisis",
                properties=postgres_properties
            )
        )

        print("Datos leídos desde raw.crisis:")
        df_raw.show()
        df_raw.printSchema()

        # =========================
        # TRANSFORMACIÓN SILVER
        # =========================
        df_silver = df_raw.select(
            col("year").cast("int").alias("year"),
            col("poverty_income_pct").cast(DecimalType(5, 2)).alias("poverty_income_pct"),
            col("extreme_poverty_pct").cast(DecimalType(5, 2)).alias("extreme_poverty_pct"),
            col("unemployment_rate").cast(DecimalType(5, 2)).alias("unemployment_rate"),
            col("inflation").cast(DecimalType(20, 2)).alias("inflation"),
            col("source_note").cast("string").alias("source_note")
        )

        df_silver = df_silver.dropna(subset=["year"])
        df_silver = df_silver.dropDuplicates(["year"])

        print("Datos transformados para silver.crisis:")
        df_silver.show()
        df_silver.printSchema()

        # =========================
        # TRUNCATE SILVER.CRISIS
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
        cur.execute("TRUNCATE TABLE silver.crisis;")
        conn.commit()
        cur.close()
        conn.close()

        print("Tabla silver.crisis vaciada correctamente.")

        # =========================
        # ESCRIBIR EN SILVER.CRISIS
        # =========================
        (
            df_silver.write
            .jdbc(
                url=postgres_url,
                table="silver.crisis",
                mode="append",
                properties=postgres_properties
            )
        )

        print("Datos cargados en silver.crisis correctamente.")

    except Exception as e:
        print(f"Error en el pipeline silver.crisis: {e}")
        raise
