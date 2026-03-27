import pandas as pd
from sqlalchemy import create_engine, text
from dotenv import load_dotenv
from pathlib import Path
import os

# ============================================================
# LOAD ENV
# ============================================================
env_path = Path(__file__).resolve().parent.parent / ".env"
load_dotenv(dotenv_path=env_path, override=True)

DB_HOST = os.getenv("POSTGRES_HOST")
DB_PORT = os.getenv("POSTGRES_PORT")
DB_NAME = os.getenv("POSTGRES_DB")
DB_USER = os.getenv("POSTGRES_USER")
DB_PASSWORD = os.getenv("POSTGRES_PASSWORD")

# ============================================================
# POSTGRES ENGINE
# ============================================================
engine = create_engine(
    f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
)

# ============================================================
# SQL - CREATE SCHEMA / TABLES
# ============================================================
CREATE_GOLD_SCHEMA_SQL = """
CREATE SCHEMA IF NOT EXISTS gold;
"""

CREATE_TABLES_SQL = """
CREATE TABLE IF NOT EXISTS gold.dim_date (
    date_key INT PRIMARY KEY,
    full_date DATE NOT NULL UNIQUE,
    year INT NOT NULL,
    month INT NOT NULL,
    month_name VARCHAR(20),
    quarter INT NOT NULL,
    is_year_start BOOLEAN,
    is_year_end BOOLEAN
);

CREATE TABLE IF NOT EXISTS gold.dim_destination_country (
    destination_country_key SERIAL PRIMARY KEY,
    country_code VARCHAR(3) NOT NULL UNIQUE,
    country_name TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS gold.fact_venezuelan_migration (
    migration_key BIGSERIAL PRIMARY KEY,
    date_key INT NOT NULL,
    destination_country_key INT NOT NULL,
    num_migrants INT NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT fk_fact_migration_date
        FOREIGN KEY (date_key) REFERENCES gold.dim_date(date_key),
    CONSTRAINT fk_fact_migration_destination
        FOREIGN KEY (destination_country_key) REFERENCES gold.dim_destination_country(destination_country_key)
);

CREATE TABLE IF NOT EXISTS gold.fact_venezuela_context_yearly (
    context_key BIGSERIAL PRIMARY KEY,
    year INT NOT NULL UNIQUE,
    date_key INT NOT NULL,
    poverty_income_pct NUMERIC(5,2),
    extreme_poverty_pct NUMERIC(5,2),
    unemployment_rate NUMERIC(5,2),
    inflation NUMERIC(20,2),
    source_note TEXT,
    freedom_score INT,
    political_prisoners INT,
    civic_space_score INT,
    repression_level INT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT fk_context_date
        FOREIGN KEY (date_key) REFERENCES gold.dim_date(date_key)
);
"""

TRUNCATE_GOLD_SQL = """
TRUNCATE TABLE gold.fact_venezuela_context_yearly RESTART IDENTITY CASCADE;
TRUNCATE TABLE gold.fact_venezuelan_migration RESTART IDENTITY CASCADE;
TRUNCATE TABLE gold.dim_destination_country RESTART IDENTITY CASCADE;
TRUNCATE TABLE gold.dim_date RESTART IDENTITY CASCADE;
"""

# ============================================================
# VALIDATE ENV
# ============================================================
def validate_env():
    required_vars = {
        "POSTGRES_HOST": DB_HOST,
        "POSTGRES_PORT": DB_PORT,
        "POSTGRES_DB": DB_NAME,
        "POSTGRES_USER": DB_USER,
        "POSTGRES_PASSWORD": DB_PASSWORD,
    }

    missing = [k for k, v in required_vars.items() if not v]
    if missing:
        raise ValueError(f"❌ Missing environment variables in .env: {', '.join(missing)}")

# ============================================================
# EXTRACT - SILVER
# ============================================================
def extract_silver_data(engine):
    migration_query = """
    SELECT
        country_to,
        country_to_name,
        migration_month,
        num_migrants,
        year
    FROM silver.migration_flows
    ORDER BY migration_month;
    """

    crisis_query = """
    SELECT
        year,
        poverty_income_pct,
        extreme_poverty_pct,
        unemployment_rate,
        inflation,
        source_note
    FROM silver.crisis
    ORDER BY year;
    """

    freedom_query = """
    SELECT
        year,
        freedom_score,
        political_prisoners,
        civic_space_score,
        repression_level
    FROM silver.freedom
    ORDER BY year;
    """

    print("📥 Extracting silver.migration_flows...")
    df_migration = pd.read_sql(migration_query, engine)
    print(f"   -> {len(df_migration)} rows")

    print("📥 Extracting silver.crisis...")
    df_crisis = pd.read_sql(crisis_query, engine)
    print(f"   -> {len(df_crisis)} rows")

    print("📥 Extracting silver.freedom...")
    df_freedom = pd.read_sql(freedom_query, engine)
    print(f"   -> {len(df_freedom)} rows")

    return df_migration, df_crisis, df_freedom

# ============================================================
# TRANSFORM - DIMENSIONS
# ============================================================
def build_dim_destination_country(df_migration: pd.DataFrame) -> pd.DataFrame:
    df_dim_country = (
        df_migration[["country_to", "country_to_name"]]
        .dropna(subset=["country_to"])
        .drop_duplicates()
        .rename(columns={
            "country_to": "country_code",
            "country_to_name": "country_name"
        })
        .sort_values("country_code")
        .reset_index(drop=True)
    )

    return df_dim_country


def build_dim_date(
    df_migration: pd.DataFrame,
    df_crisis: pd.DataFrame,
    df_freedom: pd.DataFrame
) -> pd.DataFrame:
    # Fechas mensuales desde migration_flows
    monthly_dates = pd.DataFrame({
        "full_date": pd.to_datetime(df_migration["migration_month"], errors="coerce").dropna().unique()
    })

    # Fechas anuales (YYYY-01-01) desde crisis y freedom
    yearly_values = pd.concat([
        df_crisis[["year"]],
        df_freedom[["year"]]
    ]).drop_duplicates().dropna()

    yearly_dates = pd.DataFrame({
        "full_date": pd.to_datetime(
            yearly_values["year"].astype(int).astype(str) + "-01-01",
            errors="coerce"
        )
    }).dropna()

    # Unir y deduplicar
    df_dim_date = pd.concat([monthly_dates, yearly_dates], ignore_index=True).drop_duplicates()
    df_dim_date["full_date"] = pd.to_datetime(df_dim_date["full_date"], errors="coerce")
    df_dim_date = df_dim_date.dropna(subset=["full_date"]).sort_values("full_date").reset_index(drop=True)

    # Derivar columnas
    df_dim_date["date_key"] = df_dim_date["full_date"].dt.strftime("%Y%m%d").astype(int)
    df_dim_date["year"] = df_dim_date["full_date"].dt.year.astype(int)
    df_dim_date["month"] = df_dim_date["full_date"].dt.month.astype(int)
    df_dim_date["month_name"] = df_dim_date["full_date"].dt.strftime("%B")
    df_dim_date["quarter"] = df_dim_date["full_date"].dt.quarter.astype(int)
    df_dim_date["is_year_start"] = df_dim_date["full_date"].dt.month.eq(1)
    df_dim_date["is_year_end"] = df_dim_date["full_date"].dt.month.eq(12)

    df_dim_date = df_dim_date[
        [
            "date_key",
            "full_date",
            "year",
            "month",
            "month_name",
            "quarter",
            "is_year_start",
            "is_year_end",
        ]
    ].copy()

    # Convertir full_date a date puro para Postgres
    df_dim_date["full_date"] = df_dim_date["full_date"].dt.date

    return df_dim_date

# ============================================================
# LOAD - DIMENSIONS
# ============================================================
def load_dimensions(engine, df_dim_date: pd.DataFrame, df_dim_country: pd.DataFrame):
    print("💾 Loading gold.dim_date...")
    df_dim_date.to_sql(
        "dim_date",
        engine,
        schema="gold",
        if_exists="append",
        index=False,
        method="multi",
    )
    print(f"   -> {len(df_dim_date)} rows loaded")

    print("💾 Loading gold.dim_destination_country...")
    df_dim_country.to_sql(
        "dim_destination_country",
        engine,
        schema="gold",
        if_exists="append",
        index=False,
        method="multi",
    )
    print(f"   -> {len(df_dim_country)} rows loaded")

# ============================================================
# TRANSFORM - FACTS
# ============================================================
def build_fact_venezuelan_migration(engine, df_migration: pd.DataFrame) -> pd.DataFrame:
    dim_country_query = """
    SELECT destination_country_key, country_code
    FROM gold.dim_destination_country;
    """
    df_dim_country = pd.read_sql(dim_country_query, engine)

    df_fact = df_migration.copy()
    df_fact["migration_month"] = pd.to_datetime(df_fact["migration_month"], errors="coerce")
    df_fact = df_fact.dropna(subset=["migration_month", "country_to"]).copy()

    df_fact["date_key"] = df_fact["migration_month"].dt.strftime("%Y%m%d").astype(int)

    df_fact = df_fact.merge(
        df_dim_country,
        left_on="country_to",
        right_on="country_code",
        how="inner"
    )

    df_fact["num_migrants"] = pd.to_numeric(df_fact["num_migrants"], errors="coerce").fillna(0).astype(int)

    df_fact = df_fact[
        [
            "date_key",
            "destination_country_key",
            "num_migrants"
        ]
    ].copy()

    return df_fact


def build_fact_venezuela_context_yearly(
    df_crisis: pd.DataFrame,
    df_freedom: pd.DataFrame
) -> pd.DataFrame:
    df_context = pd.merge(
        df_crisis,
        df_freedom,
        on="year",
        how="outer"
    )

    df_context["year"] = pd.to_numeric(df_context["year"], errors="coerce").astype("Int64")
    df_context = df_context.dropna(subset=["year"]).copy()
    df_context["year"] = df_context["year"].astype(int)

    # Date key = YYYY0101
    df_context["date_key"] = (df_context["year"] * 10000) + 101

    # Limpiar tipos numéricos
    numeric_cols = [
        "poverty_income_pct",
        "extreme_poverty_pct",
        "unemployment_rate",
        "inflation",
        "freedom_score",
        "political_prisoners",
        "civic_space_score",
        "repression_level",
    ]

    for col in numeric_cols:
        if col in df_context.columns:
            df_context[col] = pd.to_numeric(df_context[col], errors="coerce")

    df_context = df_context[
        [
            "year",
            "date_key",
            "poverty_income_pct",
            "extreme_poverty_pct",
            "unemployment_rate",
            "inflation",
            "source_note",
            "freedom_score",
            "political_prisoners",
            "civic_space_score",
            "repression_level",
        ]
    ].sort_values("year").reset_index(drop=True)

    return df_context

# ============================================================
# LOAD - FACTS
# ============================================================
def load_facts(
    engine,
    df_fact_migration: pd.DataFrame,
    df_fact_context: pd.DataFrame,
):
    print("💾 Loading gold.fact_venezuelan_migration...")
    df_fact_migration.to_sql(
        "fact_venezuelan_migration",
        engine,
        schema="gold",
        if_exists="append",
        index=False,
        method="multi",
    )
    print(f"   -> {len(df_fact_migration)} rows loaded")

    print("💾 Loading gold.fact_venezuela_context_yearly...")
    df_fact_context.to_sql(
        "fact_venezuela_context_yearly",
        engine,
        schema="gold",
        if_exists="append",
        index=False,
        method="multi",
    )
    print(f"   -> {len(df_fact_context)} rows loaded")

# ============================================================
# MAIN
# ============================================================
def main():
    print("🚀 Starting gold layer load...")
    validate_env()

    # 1) Crear schema y tablas
    print("🛠️ Creating gold schema and tables...")
    with engine.begin() as conn:
        conn.execute(text(CREATE_GOLD_SCHEMA_SQL))
        conn.execute(text(CREATE_TABLES_SQL))

    # 2) Limpiar gold (full reload)
    print("🧹 Truncating gold tables...")
    with engine.begin() as conn:
        conn.execute(text(TRUNCATE_GOLD_SQL))

    # 3) Extraer datos silver
    df_migration, df_crisis, df_freedom = extract_silver_data(engine)

    # 4) Construir dimensiones
    print("🧱 Building dimensions...")
    df_dim_date = build_dim_date(df_migration, df_crisis, df_freedom)
    df_dim_country = build_dim_destination_country(df_migration)

    # 5) Cargar dimensiones
    load_dimensions(engine, df_dim_date, df_dim_country)

    # 6) Construir facts
    print("📊 Building fact tables...")
    df_fact_migration = build_fact_venezuelan_migration(engine, df_migration)
    df_fact_context = build_fact_venezuela_context_yearly(df_crisis, df_freedom)

    # 7) Cargar facts
    load_facts(engine, df_fact_migration, df_fact_context)

    # 8) Summary
    print("\n✅ Gold layer loaded successfully!")

    print("\n--- Summary ---")
    print(f"dim_date rows: {len(df_dim_date)}")
    print(f"dim_destination_country rows: {len(df_dim_country)}")
    print(f"fact_venezuelan_migration rows: {len(df_fact_migration)}")
    print(f"fact_venezuela_context_yearly rows: {len(df_fact_context)}")


if __name__ == "__main__":
    main()