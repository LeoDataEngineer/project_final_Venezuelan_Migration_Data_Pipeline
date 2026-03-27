# 🇻🇪 Venezuelan Migration Data Pipeline (2019–2022)

An end-to-end batch data engineering project that analyzes **Venezuelan outbound migration between 2019 and 2022** and relates those migration flows to **Venezuela’s socio-economic conditions** (inflation, unemployment, poverty, and other contextual indicators).

This project implements a **Medallion Architecture (Bronze / Silver / Gold)** using **PostgreSQL**, **PySpark**, **Prefect**, **BigQuery**, and **Looker Studio** to build a reproducible analytics pipeline from raw CSV ingestion to dashboard-ready insights.

---

## 📌 Problem Statement

The Venezuelan migration crisis is not an isolated or sudden event. It is part of a **prolonged structural crisis** that began around **2015 and continues to the present**, affecting the country’s economic, social, and political stability.

During these years, Venezuela experienced sustained deterioration in living conditions, reflected in indicators such as:

- High inflation
- Rising poverty
- Unemployment
- Loss of purchasing power
- Declining social and institutional stability

As a result, millions of Venezuelans left the country in search of safety, stability, and better opportunities across Latin America and beyond.

Although the broader crisis spans from **2015 to the present**, this project focuses on the **2019–2022** period because that is the time window for which **comparable and consistent datasets** were available for both:

- **Outbound migration flows from Venezuela**
- **Internal socio-economic indicators**

## 📂 Data Sources

This project combines multiple public and research-based data sources to capture both the **external migration dynamics** and the **internal structural conditions** that shaped Venezuelan displacement.

### 1. Migration Data
- **Meta AI for Good Datasets**  
  Used as the primary source for **outbound migration flow estimates**, providing aggregated movement insights based on large-scale digital trace data.  
  🔗 https://ai.meta.com/ai-for-good/datasets/

### 2. Political and Institutional Context
- **Freedom House**  
  Used to incorporate indicators related to **freedom, civil liberties, and democratic deterioration**, helping contextualize the political environment behind forced migration.  
  🔗 https://freedomhouse.org/

- **Foro Penal**  
  Used as a reference for **political repression and human rights context**, particularly political prisoners and institutional pressure indicators in Venezuela.  
  🔗 https://foropenal.com/

### 3. Socio-Economic and Living Conditions
- **ENCOVI (Encuesta Nacional de Condiciones de Vida)**  
  Used as a key source for **poverty, living conditions, and household welfare indicators** in Venezuela.  
  🔗 https://www.proyectoencovi.com/

- **FocusEconomics**  
  Used to support **macroeconomic indicators** such as inflation trends and broader economic context relevant to migration pressures.  
  🔗 https://www.focus-economics.com/es/

### ❗ The problem this project solves

While migration data and socio-economic data exist, they are often:

- scattered across multiple sources,
- stored in different file formats,
- inconsistent in structure,
- and difficult to analyze together.

This fragmentation makes it difficult to answer key questions such as:

- Did migration increase during years of worsening economic conditions?
- Which countries received the largest number of Venezuelan migrants?
- Can we observe patterns between inflation, poverty, unemployment, and migration flows?

### ✅ Project solution

This project solves that problem by building a **reproducible batch data pipeline** that:

- ingests data from multiple external sources,
- stores raw data in a Bronze layer,
- cleans and standardizes data in a Silver layer,
- models the data into a Gold analytical layer using a **star schema**,
- publishes curated tables to **BigQuery**,
- and visualizes insights in **Looker Studio**.

---

## 🎯 Project Objective

The objective of this project is to create a unified analytical dataset that enables exploration of the relationship between:

- **Venezuelan outbound migration (2019–2022)**
- and **Venezuela’s socio-economic deterioration during the same period**

This project aims to answer questions such as:

- Which years saw the highest migration outflows?
- Which destination countries received the most migrants?
- Did migration increase alongside worsening inflation, poverty, or unemployment?
- What patterns can be observed within this critical phase of a broader national crisis?

---

## 🧠 Architecture Overview

This project follows a **Batch Data Pipeline** design using:

- **Medallion Architecture (Bronze / Silver / Gold)**
- **Dimensional Modeling (Kimball-style Star Schema)**
- **Workflow Orchestration Pattern**
- **Analytical Serving Layer Pattern**

### Architecture classification

- **Processing style:** Batch
- **Storage pattern:** Medallion Architecture
- **Modeling approach:** Star Schema / Dimensional Modeling
- **Orchestration:** Prefect
- **Serving layer:** BigQuery
- **BI layer:** Looker Studio

---

##    Architecture Diagram (Text Version)
                ┌──────────────────────────────┐
                │     External Data Sources    │
                │------------------------------│
                │ 1. Migration CSV via URL     │
                │ 2. Socio-economic CSV files  │
                │    (inflation, poverty, etc) │
                └──────────────┬───────────────┘
                               │
                               ▼
                ┌──────────────────────────────┐
                │        Ingestion Layer       │
                │     Python / Pandas / CSV    │
                └──────────────┬───────────────┘
                               │
                               ▼
                ┌──────────────────────────────┐
                │     Bronze Layer (Raw)       │
                │     PostgreSQL - raw schema  │
                └──────────────┬───────────────┘
                               │
                               ▼
                ┌──────────────────────────────┐
                │   Silver Layer (Cleaned)     │
                │   PySpark Transformations    │
                │ PostgreSQL - silver schema   │
                └──────────────┬───────────────┘
                               │
                               ▼
                ┌──────────────────────────────┐
                │   Gold Layer (Analytics)     │
                │ Star Schema / Fact + Dims    │
                │ PostgreSQL - gold schema     │
                └──────────────┬───────────────┘
                               │
                               ▼
                ┌──────────────────────────────┐
                │      Serving Layer           │
                │   BigQuery (Analytics DWH)   │
                └──────────────┬───────────────┘
                               │
                               ▼
                ┌──────────────────────────────┐
                │      BI / Visualization      │
                │       Looker Studio          │
                └──────────────────────────────┘

      Orchestration across all steps: Prefect


## 🧰 Tech Stack

### Core Technologies

- **Python** – ingestion scripts, utility logic, orchestration integration  
- **Pandas** – CSV loading and lightweight preprocessing  
- **PySpark** – data cleaning and transformations in Silver layer  
- **PostgreSQL** – Bronze, Silver, and Gold storage layers  
- **BigQuery** – analytical warehouse / serving layer  
- **Prefect** – pipeline orchestration and workflow management  
- **Looker Studio** – dashboarding and data visualization  
- **Terraform** – infrastructure provisioning (if used for GCP resources)  
- **GCP** – cloud environment for BigQuery  
- **Git / GitHub** – version control and documentation  
- **dotenv / environment variables** – configuration and secrets management  

### PostgreSQL database storage
```sql

CREATE DATABASE projectdatatalkclub;

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

-- data raw

CREATE TABLE raw.crisis (
    year INT PRIMARY KEY,
    poverty_income_pct NUMERIC(5,2),
    extreme_poverty_pct NUMERIC(5,2),
    unemployment_rate NUMERIC(5,2),
    inflation NUMERIC(20,2),
    source_note text,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE raw.freedom (
    year INT PRIMARY KEY,
    freedom_score INT,
    political_prisoners INT,
    civic_space_score INT,
    repression_level INT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE raw.migration_flows (
    id BIGSERIAL PRIMARY KEY,
    country_from VARCHAR(3),
    country_to VARCHAR(3),
    migration_month DATE,
    num_migrants INT,
    country_to_name TEXT,
    year INT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- data silver

CREATE TABLE silver.crisis (
    year INT PRIMARY KEY,
    poverty_income_pct NUMERIC(5,2),
    extreme_poverty_pct NUMERIC(5,2),
    unemployment_rate NUMERIC(5,2),
    inflation NUMERIC(20,2),
    source_note text,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE silver.freedom (
    year INT PRIMARY KEY,
    freedom_score INT,
    political_prisoners INT,
    civic_space_score INT,
    repression_level INT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE silver.migration_flows (
    id BIGSERIAL PRIMARY KEY,
    country_from VARCHAR(3),
    country_to VARCHAR(3),
    migration_month DATE,
    num_migrants INT,
    country_to_name TEXT,
    year INT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- data gold modelo dimensional
CREATE TABLE gold.dim_date (
    date_key INT PRIMARY KEY,              -- YYYYMMDD
    full_date DATE NOT NULL UNIQUE,
    year INT NOT NULL,
    month INT NOT NULL,
    month_name VARCHAR(20),
    quarter INT NOT NULL,
    is_year_start BOOLEAN,
    is_year_end BOOLEAN
);

CREATE TABLE gold.dim_destination_country (
    destination_country_key SERIAL PRIMARY KEY,
    country_code VARCHAR(3) NOT NULL UNIQUE,
    country_name TEXT NOT NULL
);

CREATE TABLE gold.fact_venezuelan_migration (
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

CREATE TABLE gold.fact_venezuela_context_yearly (
    context_key BIGSERIAL PRIMARY KEY,
    year INT NOT NULL UNIQUE,
    date_key INT NOT NULL,  -- 1 de enero de cada año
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
```

## ▶️ How to Run

> This project uses **uv** for dependency and environment management.

### 1. Clone the repository

```bash
git clone https://github.com/your-username/venezuelan-migration-data-pipeline.git
cd venezuelan-migration-data-pipeline
```
### 2. Create and sync the environment
```bash
uv venv
uv sync
```

### 3. Configure environment variables
Create a .env :
```bash
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DB=your_db
POSTGRES_USER=your_user
POSTGRES_PASSWORD=your_password

GCP_PROJECT_ID=your_project_id
BIGQUERY_DATASET=your_dataset
GOOGLE_APPLICATION_CREDENTIALS=path/to/credentials.json
```
### 4. Set the Terraform environment variable
Navigate to the Terraform directory

Before running Terraform commands, make sure you are inside the `terrademo` folder:

```bash
cd terrademo
```
Before running Terraform, set the `GOOGLE_APPLICATION_CREDENTIALS` environment variable in your terminal so Terraform can authenticate with GCP.

**Windows (PowerShell):**

```powershell
$env:GOOGLE_APPLICATION_CREDENTIALS="path/to/credentials.json"
```

Initialize Terraform
```bash
terraform init
```
Review the execution plan
```bash
terraform plan
```
Create the BigQuery dataset
```bash
terraform apply
```
Remove the infrastructure
```bash
terraform destroy
```

### 5. Run the Prefect flow
```bash
uv run python prefect_flow.py
```
## Explore the Dashboard

[Click here to view the interactive dashboard](https://lookerstudio.google.com/u/0/reporting/e431e44d-dae3-41f2-a8c8-de0df2f09dea/page/p_mozpwe051d)