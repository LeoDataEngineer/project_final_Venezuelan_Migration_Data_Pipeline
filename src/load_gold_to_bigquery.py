import os
from pathlib import Path
import pandas as pd
from sqlalchemy import create_engine
from dotenv import load_dotenv
from pandas_gbq import to_gbq

# ============================================================
# LOAD ENV
# ============================================================
env_path = Path(__file__).resolve().parent.parent / ".env"
load_dotenv(dotenv_path=env_path, override=True)

# PostgreSQL
DB_HOST = os.getenv("POSTGRES_HOST")
DB_PORT = os.getenv("POSTGRES_PORT")
DB_NAME = os.getenv("POSTGRES_DB")
DB_USER = os.getenv("POSTGRES_USER")
DB_PASSWORD = os.getenv("POSTGRES_PASSWORD")

# BigQuery
GCP_PROJECT_ID = os.getenv("GCP_PROJECT_ID")      
BQ_DATASET = os.getenv("BQ_DATASET")               # ej: project_data_talk_club
GOOGLE_APPLICATION_CREDENTIALS = os.getenv("GOOGLE_APPLICATION_CREDENTIALS")


# ============================================================
# POSTGRES ENGINE
# ============================================================
engine = create_engine(
    f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
)

# ============================================================
# TABLE CONFIG
# ============================================================
TABLE_CONFIG = {
    "dim_date": {
        "query": "SELECT * FROM gold.dim_date ORDER BY full_date;",
        "schema": [
            {"name": "date_key", "type": "INTEGER"},
            {"name": "full_date", "type": "DATE"},
            {"name": "year", "type": "INTEGER"},
            {"name": "month", "type": "INTEGER"},
            {"name": "month_name", "type": "STRING"},
            {"name": "quarter", "type": "INTEGER"},
            {"name": "is_year_start", "type": "BOOLEAN"},
            {"name": "is_year_end", "type": "BOOLEAN"},
        ],
    },
    "dim_destination_country": {
        "query": "SELECT * FROM gold.dim_destination_country ORDER BY destination_country_key;",
        "schema": [
            {"name": "destination_country_key", "type": "INTEGER"},
            {"name": "country_code", "type": "STRING"},
            {"name": "country_name", "type": "STRING"},
        ],
    },
    "fact_venezuelan_migration": {
        "query": "SELECT * FROM gold.fact_venezuelan_migration ORDER BY migration_key;",
        "schema": [
            {"name": "migration_key", "type": "INTEGER"},
            {"name": "date_key", "type": "INTEGER"},
            {"name": "destination_country_key", "type": "INTEGER"},
            {"name": "num_migrants", "type": "INTEGER"},
            {"name": "created_at", "type": "TIMESTAMP"},
        ],
    },
    "fact_venezuela_context_yearly": {
        "query": "SELECT * FROM gold.fact_venezuela_context_yearly ORDER BY year;",
        "schema": [
            {"name": "context_key", "type": "INTEGER"},
            {"name": "year", "type": "INTEGER"},
            {"name": "date_key", "type": "INTEGER"},
            {"name": "poverty_income_pct", "type": "NUMERIC"},
            {"name": "extreme_poverty_pct", "type": "NUMERIC"},
            {"name": "unemployment_rate", "type": "NUMERIC"},
            {"name": "inflation", "type": "NUMERIC"},
            {"name": "source_note", "type": "STRING"},
            {"name": "freedom_score", "type": "INTEGER"},
            {"name": "political_prisoners", "type": "INTEGER"},
            {"name": "civic_space_score", "type": "INTEGER"},
            {"name": "repression_level", "type": "INTEGER"},
            {"name": "created_at", "type": "TIMESTAMP"},
        ],
    },
}

# ============================================================
# HELPERS
# ============================================================
def validate_env():
    required_vars = {
        "POSTGRES_HOST": DB_HOST,
        "POSTGRES_PORT": DB_PORT,
        "POSTGRES_DB": DB_NAME,
        "POSTGRES_USER": DB_USER,
        "POSTGRES_PASSWORD": DB_PASSWORD,
        "GCP_PROJECT_ID": GCP_PROJECT_ID,
        "BQ_DATASET": BQ_DATASET,
        "GOOGLE_APPLICATION_CREDENTIALS": GOOGLE_APPLICATION_CREDENTIALS,
    }

    missing = [k for k, v in required_vars.items() if not v]
    if missing:
        raise ValueError(f"❌ Missing environment variables in .env: {', '.join(missing)}")


def extract_table(query: str, table_name: str) -> pd.DataFrame:
    print(f"📥 Extracting gold.{table_name} from Postgres...")
    df = pd.read_sql(query, engine)
    print(f"   -> {len(df)} rows extracted")
    return df


def clean_dataframe(df: pd.DataFrame, table_name: str) -> pd.DataFrame:
    df = df.copy()

    # Fechas
    if "created_at" in df.columns:
        df["created_at"] = pd.to_datetime(df["created_at"], errors="coerce")

    if table_name == "dim_date" and "full_date" in df.columns:
        df["full_date"] = pd.to_datetime(df["full_date"], errors="coerce").dt.date

    # Booleanos
    for col in ["is_year_start", "is_year_end"]:
        if col in df.columns:
            df[col] = df[col].astype("boolean")

    # Enteros (permitiendo nulls)
    int_columns = [
        "date_key",
        "year",
        "month",
        "quarter",
        "destination_country_key",
        "migration_key",
        "num_migrants",
        "context_key",
        "freedom_score",
        "political_prisoners",
        "civic_space_score",
        "repression_level",
    ]
    for col in int_columns:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").astype("Int64")

    # Decimales/porcentajes: convertir a float y redondear
    numeric_columns = [
        "poverty_income_pct",
        "extreme_poverty_pct",
        "unemployment_rate",
        "inflation",
    ]
    for col in numeric_columns:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").round(2)
            df[col] = df[col].apply(lambda x: str(x) if pd.notnull(x) else None)

    return df


def load_to_bigquery(df: pd.DataFrame, table_name: str, table_schema: list):
    destination_table = f"{BQ_DATASET}.{table_name}"

    print(f"☁️ Loading to BigQuery: {destination_table}...")

    to_gbq(
        dataframe=df,
        destination_table=destination_table,
        project_id=GCP_PROJECT_ID,
        if_exists="replace",     # reemplaza la tabla en cada corrida
        table_schema=table_schema
    )

    print(f"✅ Loaded {len(df)} rows into {destination_table}")


# ============================================================
# MAIN
# ============================================================
def main():
    print("🚀 Starting Postgres -> BigQuery load...")
    validate_env()

    for table_name, config in TABLE_CONFIG.items():
        df = extract_table(config["query"], table_name)
        df = clean_dataframe(df, table_name)
        load_to_bigquery(df, table_name, config["schema"])

    print("\n🎉 All gold tables loaded successfully to BigQuery!")


if __name__ == "__main__":
    main()