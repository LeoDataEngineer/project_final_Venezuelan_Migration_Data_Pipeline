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

    # IMPORTANTE: agregar sslmode=require
    postgres_url = f"jdbc:postgresql://{postgres_host}:{postgres_port}/{postgres_db}?sslmode=require"

    postgres_properties = {
        "user": postgres_user,
        "password": postgres_password,
        "driver": "org.postgresql.Driver"
    }

    try:
        # =========================
        # LEER DESDE RAW.FREEDOM
        # =========================
        df_raw = (
            spark.read
            .jdbc(
                url=postgres_url,
                table="raw.freedom",
                properties=postgres_properties
            )
        )

        print("Datos leídos desde raw.freedom:")
        df_raw.show()
        df_raw.printSchema()

        # =========================
        # TRANSFORMACIÓN SILVER
        # =========================
        df_silver = df_raw.select(
            col("year").cast("int").alias("year"),
            col("freedom_score").cast("int").alias("freedom_score"),
            col("political_prisoners").cast("int").alias("political_prisoners"),
            col("civic_space_score").cast("int").alias("civic_space_score"),
            col("repression_level").cast("int").alias("repression_level")
        )

        df_silver = df_silver.dropna(subset=["year"])
        df_silver = df_silver.dropDuplicates(["year"])

        print("Datos transformados para silver.freedom:")
        df_silver.show()
        df_silver.printSchema()

        # =========================
        # TRUNCATE SILVER.FREEDOM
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
        cur.execute("TRUNCATE TABLE silver.freedom;")
        conn.commit()
        cur.close()
        conn.close()

        print("Tabla silver.freedom vaciada correctamente.")

        # =========================
        # ESCRIBIR EN SILVER.FREEDOM
        # =========================
        (
            df_silver.write
            .jdbc(
                url=postgres_url,
                table="silver.freedom",
                mode="append",
                properties=postgres_properties
            )
        )

        print("Datos cargados en silver.freedom correctamente.")

    except Exception as e:
        print(f"Error en el pipeline silver.freedom: {e}")
        raise