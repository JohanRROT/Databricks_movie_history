# Movie History Data Pipeline · Azure Data Factory + Databricks + Delta Lake

A production-grade data engineering pipeline that combines Azure Data Factory for orchestration with Azure Databricks for computation, transforming raw movie data into a curated analytics layer — from ingesting heterogeneous CSV and JSON files to delivering ranked financial insights across genres, production companies, and countries.

---

## The Business Problem

The global film industry generates billions of data points annually across studios, distributors, and streaming platforms, yet the underlying data often lives in isolated, heterogeneous files: budget figures in CSVs, cast relationships in nested JSON, production metadata spread across folders. Without a unified, reliable data layer, answering straightforward questions like *"Which genres yielded the highest return on investment in the last decade?"* or *"Which production companies consistently overperform their budgets?"* requires ad-hoc queries on inconsistent, unversioned data — error-prone and impossible to audit.

This project solves that by building a fully automated, idempotent batch pipeline that takes raw movie data and turns it into a partitioned, ACID-compliant analytics foundation ready for BI tools and further ML enrichment.

---

## Pipeline Architecture

The pipeline combines two Azure services with clearly separated responsibilities: **Azure Data Factory** handles scheduling, dependency management, and failure notification; **Azure Databricks** executes all computation. Data flows through three progressively refined layers following the **Medallion Architecture**.

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                         AZURE DATA FACTORY                                  │
│                                                                             │
│  tg_proccess_movie_history (Weekly trigger)                                 │
│            │                                                                │
│            ▼                                                                │
│  pl_proccess_movie_history (Main orchestrator)                              │
│       │                          │                                          │
│       ▼ (sequential)             ▼ (on ingestion success)                  │
│  pl_inges_movie_history    pl_transformation_movie_history                  │
│  ├─ GetMetadata check      ├─ GetMetadata check                             │
│  ├─ 13 notebooks           └─ 4 notebooks (parallel)                       │
│  │  (partially parallel)                                                    │
│  └─ email alert on miss                                                     │
└─────────────────────────────────────────────────────────────────────────────┘
                          │
                          ▼ (Databricks Notebook activities)
┌─────────────────────────────────────────────────────────────────────────────┐
│                    AZURE DATA LAKE STORAGE GEN2                             │
│                                                                             │
│  ┌──────────────┐        ┌──────────────┐        ┌──────────────────────┐  │
│  │    BRONZE    │        │    SILVER    │        │        GOLD          │  │
│  │  Raw Files   │───────▶│  Cleansed    │───────▶│  Analytics-Ready     │  │
│  │ CSV · JSON   │        │ Delta Tables │        │   Delta Tables       │  │
│  └──────────────┘        └──────────────┘        └──────────────────────┘  │
│   12 source files         12 tables               5 tables                 │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Orchestration (Azure Data Factory)

The pipeline is scheduled and governed by three ADF pipelines and one trigger, all living in the `adf-movie-history` repository.

**Trigger: `tg_proccess_movie_history`**
A weekly schedule trigger that fires every Monday at 14:40 UTC, passing `p_file_date` and `p_environment` to the main orchestrator.

**`pl_proccess_movie_history` — Main Orchestrator**
The entry point. Calls the ingestion pipeline and, only on success, calls the transformation pipeline. This sequential dependency (`ingestion → transformation`) is the central guard: if any data fails to land in Silver, Gold never runs with incomplete data.

```
Execute Ingestion
    └─▶ Execute Transformation   [depends on: Ingestion Succeeded]
```

**`pl_inges_movie_history_data` — Ingestion Pipeline**
Before touching Databricks, a `GetMetadata` activity checks that the Bronze folder exists for the given `p_file_date`. If not found, an email alert notebook fires. If found, 13 Databricks notebook activities execute with a partially parallel dependency chain — independent notebooks run concurrently while those requiring upstream data wait:

```
[Parallel group A]                [Parallel group B]           [Parallel group C]      [Parallel group D]
Ingest Movie File                 Ingest Language File         Ingest Movie Cast File  Ingest Genre File
        │                                 │                              │                      │
        ▼                                 ▼                              ▼                      ▼
Ingest Language Role File    Ingest Production Company     Ingest Movie Company     Ingest Country File
        │                                 │                              │                      │
        ▼                                 ▼                              ▼                      ▼
Ingest Movie Language File   Ingest Production Country     Ingest Movie Genre File  Ingest Person File
```

**`pl_transformation_movie_history_data` — Transformation Pipeline**
Same `GetMetadata` guard as ingestion. Once confirmed, all four Gold-layer transformation notebooks run **in parallel** — they read from independent Silver tables and write to independent Gold tables, so there are no cross-dependencies to serialize.

### Data Layers (Azure Databricks)

**Bronze — Raw Landing Zone**

Twelve source datasets land here untouched: flat CSV files (`movies`, `languages`, `genres`, `productions_companies`) and nested JSON files (`persons`, `movies_cast`, `movies_genres`, `productions_countries`, and more). No transformations, no assumptions — only what the source provides.

**Silver — Cleansed & Standardised**

Each ingestion notebook reads its source with an explicit `StructType` schema definition, applies light transformations (column renaming from `camelCase` to `snake_case`, struct flattening for nested JSON like `personName.forename + personName.surname`), adds metadata columns (`ingestion_date`, `file_date`, `environment`), and writes to a partitioned Delta table via a **merge (upsert) operation**.

| Silver Table | Source Format | Key Transformation |
|---|---|---|
| `movies` | CSV | Column rename + date casting |
| `languages` | CSV | Column rename |
| `genre` | CSV | Column rename |
| `country` | JSON (single-line) | Column rename |
| `person` | JSON (nested struct) | Flatten `forename + surname` → `name` |
| `movies_genres` | JSON | Bridge table normalisation |
| `movies_casts` | JSON (multiline) | Bridge table, drop unused columns |
| `languages_roles` | JSON (multiline) | Column rename |
| `productions_companies` | CSV folder | Folder-based ingestion |
| `movies_companies` | CSV folder | Bridge table |
| `movies_languages` | JSON folder | Bridge table |
| `productions_countries` | JSON folder | Bridge table |

**Gold — Analytics-Ready**

Four transformation notebooks (run in parallel by ADF) join and aggregate the silver tables to produce business-facing datasets:

| Gold Table | Description | Time Filter |
|---|---|---|
| `result_movie_genre_language` | Movie details enriched with genre and language | ≥ 2000 |
| `result_country_prod_company` | Financial metrics per country and production company | ≥ 2010 |
| `result_group_movie_genre` | Budget & revenue aggregated by year and genre + dense rank | ≥ 2015 |
| `result_group_movie_country` | Budget & revenue aggregated by year and country + dense rank | ≥ 2015 |

All Gold tables are Delta-formatted, partitioned by `created_date`, and written via the same upsert pattern — making every pipeline run fully idempotent.

---

## Tech Stack

| Category | Technology |
|---|---|
| Cloud Platform | Microsoft Azure |
| Pipeline Orchestration | Azure Data Factory |
| Compute | Azure Databricks |
| Storage | Azure Data Lake Storage Gen2 |
| Table Format | Delta Lake (ACID transactions, time travel) |
| Processing Engine | Apache Spark (PySpark DataFrame API + Spark SQL) |
| Authentication | Managed Service Identity (ADF → Databricks) + Service Principal (Databricks → ADLS) |
| Secret Management | Databricks Secret Scopes (`dbutils.secrets`) |
| Source Formats | CSV, JSON (flat, nested, multiline, folder-partitioned) |

---

## Key Technical Decisions

### 1 · ADF as the Orchestration Layer, Databricks as the Execution Layer

The separation of concerns between ADF and Databricks is intentional. ADF handles the *when* and *whether* — scheduling, dependency chains, folder existence checks, and failure notifications — without containing any business logic. Databricks handles the *how* — schema definitions, transformations, and merges. This means the pipeline logic can be tested and versioned independently of the scheduling configuration.

### 2 · Pre-execution Data Validation via GetMetadata

Both the ingestion and transformation pipelines start with a `GetMetadata` activity that checks whether the Bronze folder for the target `p_file_date` exists before spinning up a Databricks cluster. If the folder is missing, an email notification fires and the pipeline stops cleanly — no wasted compute, no partial writes to Silver.

### 3 · Idempotent Merge Over Overwrite

Every write to Silver and Gold uses a `MERGE` (upsert) operation, not a simple overwrite. The merge condition combines the natural business key with `file_date`, so re-running the pipeline for a given date updates existing records rather than duplicating or wiping them. This makes the pipeline safe to retry after ADF activity failures and supports backfills without side effects.

```python
def merge_delta_lake(input_df, db_name, table_name, merge_condition, partition_column):
    if spark.catalog.tableExists(f"{db_name}.{table_name}"):
        deltaTable = DeltaTable.forName(spark, f'{db_name}.{table_name}')
        deltaTable.alias('tgt') \
            .merge(input_df.alias('src'), merge_condition) \
            .whenMatchedUpdateAll() \
            .whenNotMatchedInsertAll() \
            .execute()
    else:
        input_df.write.mode("overwrite") \
            .partitionBy(partition_column) \
            .format("delta") \
            .saveAsTable(f"{db_name}.{table_name}")
```

### 4 · `file_date` as the Incremental Load Key

Rather than relying on watermarks or CDC, every record carries a `file_date` parameter injected at ingestion time by ADF (`@formatDateTime(pipeline().parameters.p_file_date, 'yyyy-MM-dd')`). This means a single day's data can be reprocessed independently — the merge updates only that partition without affecting the rest of the history.

### 5 · Explicit Schema Definitions

All twelve ingestion notebooks define their input schema with `StructType` before reading, avoiding the cost and unpredictability of schema inference on large files and ensuring the pipeline fails fast with a clear error if the source changes shape.

### 6 · Shared Functions Module

A `includes/common_functions` notebook centralises all reusable logic — `add_ingestion_date()`, `merge_delta_lake()` — and is injected into every pipeline notebook via `%run`. This keeps transformation notebooks focused on business logic and prevents copy-pasted boilerplate.

### 7 · Window Functions for Competitive Rankings

Gold-layer aggregation notebooks use `dense_rank()` over a window partitioned by `year_release_date` and ordered by `total_budget` / `total_revenue` descending. This produces gap-free rankings that expose top-performing genres or countries in any given year without requiring post-processing in BI tools.

### 8 · Delta Lake as the Single Table Format

All Silver and Gold tables are Delta, not plain Parquet. This enables ACID transactions, time travel for point-in-time debugging (`VERSION AS OF`, `TIMESTAMP AS OF`), schema evolution, and `VACUUM` for storage cost management — properties critical for a production pipeline where reliability and auditability matter.

---

## How to Run the Project

### Prerequisites

- Azure Data Factory instance (linked to the `adf-movie-history` repository)
- Azure Databricks workspace (Standard or Premium tier)
- Azure Data Lake Storage Gen2 account with three containers: `bronze`, `silver`, `gold`
- Databricks Managed Service Identity granted **Storage Blob Data Contributor** on the ADLS account
- Databricks secret scope configured with the following keys:

| Secret Key | Description |
|---|---|
| `peliculas-history-key` | Storage account access key |
| `mavie-history-service-principal` | Service principal client secret |
| `tenan-id` | Azure tenant ID |
| `clien-id` | Service principal client ID |
| `smtp-sender` | Sender email address for failure alerts |
| `smtp-app-password` | SMTP app password for the sender account |

> **Note:** No credential is ever hardcoded in the notebooks — every secret is resolved at runtime via `dbutils.secrets.get()`.

### Step 1 — Infrastructure Setup (run once)

```
set-up/08. mount_adls_container_for_proyect   ← Mount ADLS containers to DBFS
bronze/01.create_bronze_tables                ← Register bronze external tables
Utils/01.preparate_for_incremental_load       ← Create movie_silver and movie_gold schemas
```

### Step 2 — Upload Source Data

Upload the raw CSV and JSON files to the `bronze` container in ADLS Gen2, organised by date folder matching the `p_file_date` parameter.

### Step 3 — Trigger via Azure Data Factory

The pipeline runs automatically every Monday at 14:40 UTC via `tg_proccess_movie_history`. To run manually, trigger `pl_proccess_movie_history` from the ADF UI with:

```
p_file_date   = "2024-12-30"   (target date to process)
p_environment = "Production"   (used as metadata tag on all records)
```

ADF will execute ingestion (13 notebooks, partially parallel) and, on success, transformation (4 notebooks, fully parallel) — approximately 30–60 minutes end to end depending on cluster warm-up.

### Step 4 — Query the Analytics Layer

```sql
-- Top genres by total revenue in a given year
SELECT year_release_date, genre_name, total_revenue, dense_rank
FROM movie_gold.result_group_movie_genre
WHERE year_release_date = 2023
ORDER BY dense_rank ASC;

-- Production companies by return on investment
SELECT company_name,
       SUM(budget)                                      AS total_budget,
       SUM(revenue)                                     AS total_revenue,
       ROUND(SUM(revenue) / NULLIF(SUM(budget), 0), 2)  AS roi
FROM movie_gold.result_country_prod_company
GROUP BY company_name
ORDER BY roi DESC
LIMIT 15;
```

### Incremental Reprocessing

To reprocess a specific date, trigger `pl_proccess_movie_history` manually with the target `p_file_date`. The merge logic handles deduplication automatically — only the affected partition is rewritten across all Silver and Gold tables.

---

## Results

The pipeline delivers five curated Gold tables covering the following analytical domains:

**Genre performance over time** — `result_group_movie_genre` ranks total budget and revenue by year and genre using `dense_rank`, making it straightforward to answer which categories the industry invested in and which actually earned their returns.

**Country-level financial analysis** — `result_group_movie_country` aggregates production spend and box office revenue by country from 2015 onwards, where data completeness is highest, exposing geographic investment patterns across the global film market.

**Production company profitability** — `result_country_prod_company` links each film to its studio and production country from 2010, enabling budget-to-revenue comparisons that surface consistent over- and under-performers across independent and major studio productions.

**Enriched movie catalogue** — `result_movie_genre_language` provides a fully joined fact-like table linking each film to its spoken languages and genres, filtered to post-2000 releases and sorted by recency — a clean asset for content-based filtering or recommendation features.

Every table is partitioned, ACID-compliant, and queryable directly from Databricks SQL or any Spark-compatible BI connector.

---

## Repository Structure

This project spans two repositories. The orchestration configuration (ADF pipelines, triggers, linked services) is maintained separately at **[JohanRROT/adf-movie-history](https://github.com/JohanRROT/adf-movie-history)**.

```
adf-movie-history/              ← Orchestration (Azure Data Factory)
├── pipeline/
│   ├── pl_proccess_movie_history.json          # Main orchestrator
│   ├── pl_inges_movie_history_data.json        # 13-notebook ingestion pipeline
│   └── pl_transformation_movie_history_data.json  # 4-notebook parallel transformation
├── trigger/
│   └── tg_proccess_movie_history.json          # Weekly schedule trigger
├── linkedService/
│   ├── LS_Databricks.json                      # Databricks connection (MSI auth)
│   └── ls_movie_history_adls.json              # ADLS Gen2 connection
└── dataset/
    └── ds_movie_history_bonze.json             # Bronze layer dataset (parameterised)

Databricks_movie_history/       ← Computation (Azure Databricks)
└── notebooks/
    ├── includes/               # Shared config + reusable PySpark functions (common_functions)
    ├── Ingestion/              # 12 ingestion notebooks (Bronze → Silver)
    ├── bronze/                 # Bronze table DDL (create_bronze_tables)
    ├── transformation/         # Gold-layer transformation notebooks (Silver → Gold)
    ├── analysis/               # SQL analytics on the Gold layer (country, production company)
    ├── set-up/                 # Infrastructure setup (mounts, schemas, ADLS auth)
    └── Utils/                  # Schema reset and email alerting utilities
```

---

## License

Released under the [MIT License](LICENSE).

---

## Author

**Johan Rodriguez** · Data Engineer  
[LinkedIn](https://linkedin.com/in/) · [GitHub](https://github.com/JohanRROT)
