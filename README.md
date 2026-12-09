<img width="1681" height="711" alt="image" src="https://github.com/user-attachments/assets/6c0c7732-46d9-47fa-96b1-f6f2ff124208" /># CareSync: Azure Data Factory Orchestration

The **Azure Data Factory (ADF)** repository for the **CareSync Health Network** data engineering project. It holds the pipelines, datasets and linked services that orchestrate data from two source systems through a **medallion architecture** (Landing → Bronze → Silver → Gold), running the Databricks transformation notebooks and logging every run to a metadata database.

The design is **metadata-driven**: which tables to load, how to load them (full or incremental), and which watermark to use all come from control tables in Azure SQL Database, not from hard-coded pipeline logic. Adding a new table is a configuration change, not a pipeline change.

> The Databricks notebooks that these pipelines call live in the companion repo [`caresync-adb-repo`](https://github.com/jaydeep-1998/caresync-adb-repo).

---

## Architecture

```
  Neon PostgreSQL ──┐                                        ┌──────────────────────────┐
                    ├─► ADF Copy ─► ADLS Gen2 (landing) ─►   │  Azure Databricks        │
  ADLS CSV files ───┘   (parquet / binary)                   │  landing → bronze → silver│
                                                             │  silver → gold (3 tables)│
        ▲                                                    └────────────┬─────────────┘
        │  config, watermark, audit log                                   │
        └──────────────── Azure SQL Database (ctrl schema) ◄──────────────┘

<img width="1681" height="711" alt="Screenshot 2026-12-09 081246" src="https://github.com/user-attachments/assets/b6c9baf1-5070-4a5e-bb28-1233fe25f5da" />
<img width="1802" height="758" alt="Screenshot 2026-12-09 081132" src="https://github.com/user-attachments/assets/bd3587a0-5aa2-460d-9233-c5f99c650585" />

```

---

## Pipelines

| Pipeline | Role |
|----------|------|
| `PL_Master` | Top-level entry point. Runs the two source-to-silver loads in parallel, then silver-to-gold once both have completed |
| `PL_SOURCE_TO_SILVER_MAIN` | Reads the list of active tables for one source system and processes each table in parallel, with audit logging |
| `PL_SOURCE_TO_SILVER_INNER` | Processes a single table: ingests from the source to landing, then runs Databricks landing → bronze → silver and updates the watermark |
| `PL_SILVER_TO_GOLD` | Reads the list of active gold tables and runs one Databricks notebook per table, with audit logging |
| `test` | Scratch pipeline used to test a PostgreSQL → ADLS parquet copy |

### `PL_Master`

```
 source to silver postgres  ─┐
                             ├─► silver to gold
 source to silver adls csv  ─┘
```

- Calls `PL_SOURCE_TO_SILVER_MAIN` twice, with `source_system = neon_postgres` and `source_system = adls_csv`.
- Passes `@pipeline().RunId` as `adf_run_id` to every child pipeline so that all audit rows for one run share a run ID.
- `silver to gold` waits for both source loads to *complete*, then runs `PL_SILVER_TO_GOLD`.

### `PL_SOURCE_TO_SILVER_MAIN`

1. **Lookup** `ctrl.table_config` for tables where `IS_ACTIVE = 1` and `source_system` matches the parameter.
2. **ForEach** table (parallel):
   - Insert an `in_progress` row into `ctrl.audit_log`.
   - Execute `PL_SOURCE_TO_SILVER_INNER` for that `table_id`.
   - On failure, mark the audit row `Failed` and fail the pipeline.

### `PL_SOURCE_TO_SILVER_INNER`

1. **Read table details** from `ctrl.table_config` (source table or path, bronze and silver table names, load type, merge keys, watermark column, file format) and **set a start timestamp** that is used as the landing folder name and batch ID.
2. **Check load type**: for anything other than `FULL`, read the table's last `watermark_value` from `ctrl.watermark`.
3. **Switch on source system** to copy into `landing/<source_system>/<table>/<timestamp>/`:
   - `neon_postgres`: a **Copy** activity runs `SELECT * FROM Public.<table>`. For incremental loads it appends `WHERE <watermark_column> > '<watermark>'`. The output is written as **Snappy-compressed parquet**.
   - `adls_csv`: a **Copy** activity (binary) takes only files modified after the stored watermark from the `source` container and writes them to `landing`.
4. **Databricks notebook `landing_to_bronze`** (parameters: landing timestamp, source system, bronze table name, file format).
5. **Databricks notebook `bronze_to_silver`** (parameters: landing timestamp, silver table name, merge keys, load type).
6. **Update audit log** to `success`, with `records_written` taken from the notebook's returned row count.
7. For incremental loads only, **update the watermark** in `ctrl.watermark` after a successful silver load.

### `PL_SILVER_TO_GOLD`

1. **Lookup** active rows in `ctrl.table_config` where `stage = 'SILVER_TO_GOLD'`.
2. **ForEach** gold table (parallel): log `in_progress`, run the Databricks notebook `Gold/NB_<gold_table_name>`, then log `success` with the record count, or `Failed` on error.

---

## Control Framework (Azure SQL Database, `ctrl` schema)

| Table | Purpose |
|-------|---------|
| `ctrl.table_config` | One row per table or load: source system, source table or path, bronze and silver table names, load type (`FULL` / `APPEND` / `MERGE`), merge keys, watermark column, file format, stage, and an `IS_ACTIVE` flag |
| `ctrl.watermark` | Last successful load time per table, used for incremental extraction |
| `ctrl.audit_log` | One row per run, table and stage with status (`in_progress`, `success`, `Failed`), start and end times, and records written |

---

## Datasets and Linked Services

**Linked services**

| Name | Type | Used for |
|------|------|----------|
| `LS_PostgreSQL` | PostgreSQL (Neon) | Source database |
| `LS_ADLS` | Azure Data Lake Storage Gen2 | `source`, `landing` and other containers |
| `LS_AzureDatabricks1` | Azure Databricks | Running the notebooks |
| `LS_AzureSqlDatabase1` | Azure SQL Database | Control, watermark and audit tables |

**Datasets**

| Name | Type | Notes |
|------|------|-------|
| `PostgreSqlTable1` | PostgreSQL table | Source dataset |
| `DS_ADLS_Parquet` | Parquet (Snappy) | Parameterized by `container` and `folder` |
| `ds_csv_binary` | Binary | Parameterized by `container` and `folder`, used to move CSV files as-is |
| `AzureSqlTable1` | Azure SQL table | Control database dataset |

---

## Repository Structure

```
├── pipeline/
│   ├── PL_Master.json
│   ├── PL_SOURCE_TO_SILVER_MAIN.json
│   ├── PL_SOURCE_TO_SILVER_INNER.json
│   ├── PL_SILVER_TO_GOLD.json
│   └── test.json
├── dataset/
│   ├── AzureSqlTable1.json
│   ├── DS_ADLS_Parquet.json
│   ├── PostgreSqlTable1.json
│   └── ds_csv_binary.json
├── linkedService/
│   ├── LS_ADLS.json
│   ├── LS_AzureDatabricks1.json
│   ├── LS_AzureSqlDatabase1.json
│   └── LS_PostgreSQL.json
└── publish_config.json        # ADF publish branch: adf_publish
```

The `main` branch is the ADF collaboration branch. Publishing generates ARM templates on the `adf_publish` branch for deployment.

---

## Design Highlights

- **Metadata-driven**: the framework scales by adding rows to `ctrl.table_config`, with no pipeline changes.
- **Reusable pipelines**: one inner pipeline handles every table, source system and load type.
- **Full and incremental loads**: watermark-based extraction for PostgreSQL, and modified-time filtering for CSV files.
- **Parallel execution**: tables are processed in parallel inside a `ForEach`, and both source systems run side by side.
- **Auditability**: every table and stage is logged with status, timing and record counts, tied together by the ADF run ID.
- **Failure handling**: failures are written to the audit log and surfaced as pipeline failures.
- **Clean separation**: ADF handles orchestration and data movement, and Databricks handles the transformations.

---

## Tech Stack

Azure Data Factory · Azure Data Lake Storage Gen2 · Azure Databricks · Azure SQL Database · Neon PostgreSQL · Parquet · GitHub (ADF Git integration)

---

## Author

**Jaydeep** ([@jaydeep-1998](https://github.com/jaydeep-1998))
