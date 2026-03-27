from prefect import flow, task
from pyspark.sql import SparkSession
import os
from src.sources import main as run_sources
from src.bronze import main as run_bronze
from src.silver_crisis import main as run_silver_crisis
from src.silver_freedom import main as run_silver_freedom
from src.silver_migration_flows import main as run_silver_migration_flows
from src.gold_load_dimension import main as run_gold_load_dimension
from src.load_gold_to_bigquery import main as run_load_gold_to_bigquery


def create_spark():
    os.environ["SPARK_LOCAL_DIRS"] = r"C:\spark-temp"

    spark = (
        SparkSession.builder
        .appName("venezuela-pipeline")
        .master("local[*]")
        .config("spark.jars.packages", "org.postgresql:postgresql:42.7.3")
        .config("spark.driver.extraJavaOptions", "-Djava.io.tmpdir=C:/spark-temp")
        .config("spark.executor.extraJavaOptions", "-Djava.io.tmpdir=C:/spark-temp")
        .getOrCreate()
    )
    return spark




@task
def sources():
    print("Cargando sources...")
    run_sources()

@task
def bronze():
    print("Construyendo bronze...")
    run_bronze()

@task
def silver_all():
    spark = None
    try:
        spark = create_spark()

        print("🚀 Ejecutando silver_crisis...")
        run_silver_crisis(spark)

        print("🚀 Ejecutando silver_freedom...")
        run_silver_freedom(spark)

        print("🚀 Ejecutando silver_migration_flows...")
        run_silver_migration_flows(spark)

        print("✅ Silver layer completada.")

    finally:
        if spark:
            spark.stop()
            print(" Spark detenido correctamente.")

@task
def gold_load_dimension():
    print("Construyendo gold_load_dimension...")    
    run_gold_load_dimension() 

@task
def load_gold_to_bigquery():
    print("Cargando gold a BigQuery...")
    run_load_gold_to_bigquery()    
    
@flow
def venezuela_pipeline():
    sources()
    bronze()
    silver_all()
    gold_load_dimension()
    run_load_gold_to_bigquery() 


if __name__ == "__main__":
    venezuela_pipeline()
# if __name__ == "__main__":
#     venezuela_pipeline.serve(
#         name="venezuela-pipeline-daily",
#         cron="0 9 * * 1"
#     )
    