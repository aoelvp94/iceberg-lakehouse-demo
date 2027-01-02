# Iceberg Lakehouse Demo · Airflow, Prefect, and Kestra

End-to-end lakehouse pipeline:

**landing (JSONL/Parquet on RustFS) → transfer operator → Apache Iceberg → dbt (bronze · silver · gold) on DuckDB and Postgres → dashboards**

Business logic is the same on every branch; only the orchestrator and BI tool change:

| Branch | Orchestrator | dbt | BI |
|---|---|---|---|
| `main` | **Airflow 3.4** (Astro CLI) | Cosmos (`DbtTaskGroup`) | **Superset** |
| `prefect` | **Prefect 3** | `prefect-dbt` (`PrefectDbtRunner`) | **Streamlit** |
| `kestra` | **Kestra** | `io.kestra.plugin.dbt.cli.DbtCLI` | **Metabase** |

Everything is driven with `just` (`just` alone lists recipes).

> Compare how each orchestrator wires ingest and dbt (with screenshots), and how to run one stack or all three: [Orchestrators guide](docs/orchestrators.md).

---

## Architecture

```mermaid
flowchart LR
    gen["scripts/generate_data.py<br/>(fake source system)"] -->|batch=000N| landing[(RustFS<br/>s3://landing/shop)]
    landing -->|LandingToIcebergOperator| raw[(Iceberg raw.*<br/>s3://warehouse + SQL catalog in Postgres)]
    raw -->|dbt-duckdb Iceberg plugin| duck[(DuckDB<br/>bronze · silver · gold)]
    raw -->|IcebergToPostgresOperator| pgraw[(Postgres raw.*)]
    pgraw --> pg[(Postgres<br/>bronze · silver · gold)]
    duck --> bi[Superset]
    pg --> bi
```

* **Transfer operator** (`include/operators/transfers.py`): `LandingToIcebergOperator` follows Airflow provider naming (`<Source>To<Dest>Operator`). Core logic lives in `include/lakehouse/` (pyarrow + fsspec + pyiceberg, no pandas) so Prefect and Kestra call the same code.
* **Iceberg**: pyiceberg SQL catalog in Postgres; data and metadata in RustFS. Each batch is a snapshot (property `lakehouse.batch-id`) for idempotency and time travel by batch.
* **Two engines, one dbt project** (`include/dbt/shop`, targets `duckdb` and `postgres`):
  * DuckDB reads Iceberg **directly** → lakehouse style.
  * Postgres cannot read Iceberg → the current snapshot is **copied** into schema `raw` → classic warehouse style.

### Medallion

| Layer | Role | Models |
|---|---|---|
| **bronze** | Dedup: latest version of each business key (by `updated_at`, tie-break `_ingested_at`). Deletes stay flagged with `is_deleted`. | `bronze_customers`, `bronze_products`, `bronze_orders`, `bronze_order_items` |
| **silver** | ERD entities with tested FKs. PII masked for deleted customers. | `dim_customers`, `dim_products`, `fct_orders`, `fct_order_items` |
| **gold** | Aggregates for dashboards. | `gold_daily_revenue`, `gold_customer_lifetime_value`, `gold_product_performance`, `gold_revenue_by_country_tier`, `gold_order_status_funnel` |

```mermaid
erDiagram
    dim_customers ||--o{ fct_orders : places
    fct_orders ||--|{ fct_order_items : contains
    dim_products ||--o{ fct_order_items : "sold as"
```

---

## Requirements

* Docker, [Astro CLI](https://www.astronomer.io/docs/astro/cli/install-cli), [uv](https://docs.astral.sh/uv/), [just](https://just.systems)
* ~6 GB free RAM for Docker

## Quickstart

```bash
just demo
```

That one command creates `.env`, starts Airflow, RustFS, Postgres, Superset, Jupyter, and Streamlit, loads the first batch, builds the Superset dashboards, and checks every layer. To go step by step:

```bash
just up           # start the stack
just demo-initial # write the initial batch, trigger ingest, build Superset dashboards
just check        # ✔ / ✘ per system and data layer
```

`lakehouse_ingest` updates asset `iceberg_raw`, which triggers `lakehouse_dbt_duckdb` and `lakehouse_dbt_postgres`.

| Service | URL | User |
|---|---|---|
| Airflow | http://localhost:8080 | — |
| RustFS | http://localhost:9001/rustfs/console/ | lakehouse / lakehouse123 |
| Superset | http://localhost:8088 | admin / admin |
| Postgres (warehouse) | localhost:5433 | lakehouse / lakehouse |
| Jupyter | http://localhost:8888 | no token |
| Streamlit | http://localhost:8501 (also inside Airflow) | — |

---

## Demo walkthrough

Each demo writes a fixed-id batch and triggers ingest. After each one, check Airflow, Iceberg, and the dashboards.

| # | Command | What happens | How to inspect |
|---|---|---|---|
| 1 | `just demo-initial` | First batch: 200 customers, 40 products, 1000 orders. Iceberg tables are created. | `just tables` · `just snapshots customers` |
| 2 | `just demo-updates` | Updates (emails, countries, order statuses, prices), 3 GDPR deletes, and 5 exact duplicate rows. `raw` grows; `bronze` stays one row per key. | `just dedup-check` · `just history customers "customer_id = 7"` · `just time-travel customers` |
| 3 | `just demo-schema-evolution` | Source switches to Parquet: `loyalty_tier` appears on customers and `quantity` widens `int` → `long`. Iceberg evolves the schema without rewriting data. | `just schema-history customers` · `just schema order_items` · gold `gold_revenue_by_country_tier` stops saying `unknown` |
| 4 | `just demo-late-arriving` | **Older** events arrive after newer ones. Bronze must ignore them because it orders by `updated_at`. | Singular test `assert_bronze_dedup_keeps_latest` green · `gold_order_status_funnel` unchanged |
| 5 | `just demo-idempotency` | Re-running an already loaded batch writes nothing (snapshot property). | Task log: `batches_skipped=['0001']` · `just snapshots` with no new snapshot |
| 6 | `just nuke && just up && just demo-upsert` | Same batches 1 and 2 with `table.upsert()` (merge by PK) instead of append, on a clean stack. Compare: history in raw vs current state only. | `just snapshots orders` (`overwrite`/`delete` ops) |

`just demo-all` runs 1→4 with pauses.

### Discussion points

* **Append + bronze dedup vs upsert in raw.** Append keeps history (audit, time travel, reprocess); upsert simplifies bronze but drops intermediate events.
* **Schema contracts.** The operator accepts new columns and safe promotions (`int→long`, `float→double`). An incompatible change (e.g. `customer_id` to string) **fails on purpose** (see `test_incompatible_type_change_fails_loudly`).
* **Downstream schema evolution.** Models are plain SQL. `bronze_customers` always exposes `loyalty_tier` (`null` until the column arrives, via a visible `{% if %}`), and `dim_customers` fills `'unknown'`, so silver and gold work before and after the change.
* **DuckDB vs Postgres.** Same models, same numbers (`just compare`), two ways to consume Iceberg.

---

## Tests

| Command | What it covers |
|---|---|
| `just test` | Ingest logic without Docker (SQLite catalog + local files): initial load, idempotency, history + time travel, new column, `int→long`, upsert, incompatible change. |
| `just test-dags` | DAG integrity inside the Astro image. |
| `just test-dbt` | dbt unit test (`gold_daily_revenue`) + data tests (unique, not_null, relationships, accepted_values, dedup) on both engines. |

## Superset

On startup, read-only connections **Warehouse Postgres** and **Warehouse DuckDB** already exist. `just demo-initial` (or `just superset-setup`) creates dashboards **Shop · Executive** and **Shop · Operations** on `gold.*`. See [`docs/superset.md`](docs/superset.md).

> DuckDB allows a single writer: if Superset hits a lock while dbt is running, wait for the DAG and refresh.

## Streamlit dashboard inside Airflow (plugin)

`plugins/lakehouse_dashboard.py` is an Airflow 3 plugin that adds an external view: **Lakehouse dashboard** in the sidebar embeds Streamlit `dashboard/app.py` (iframe), which reads gold tables from DuckDB or Postgres (sidebar toggle). `just dashboard` opens http://localhost:8080/plugin/lakehouse-dashboard.

* The plugin has no business logic: it only tells Airflow the app `href` and embed `url_route`. Airflow loads plugins at startup; after edits, `just up`.
* `dashboard/` is mounted into the container: editing `app.py` hot-reloads.

## Jupyter

`notebooks/explore_lakehouse.ipynb` (`just notebook`): `jupysql` against Postgres and DuckDB, RustFS files via `s3fs` + `pyarrow`, DuckDB reading RustFS with `httpfs`, and Iceberg time travel with `pyiceberg`. `just notebook-check` executes the notebook end to end.

## Layout

```
├── dags/                      # Airflow: ingest + dbt DuckDB + dbt Postgres
├── include/
│   ├── lakehouse/             # shared logic (orchestrator-free)
│   ├── operators/transfers.py # LandingToIcebergOperator, IcebergToPostgresOperator
│   ├── dbt/shop/              # dbt project (bronze/silver/gold, 2 targets)
│   └── data/                  # warehouse.duckdb (gitignored)
├── plugins/                   # Airflow plugin: embedded Streamlit dashboard
├── dashboard/                 # Streamlit app over gold (DuckDB / Postgres)
├── notebooks/                 # Jupyter: jupysql, RustFS, pyiceberg
├── scripts/                   # data generator, Iceberg inspector, Superset setup
├── infra/                     # Postgres/RustFS init, Superset and Jupyter images
├── tests/                     # pytest (ingest) + DAG integrity
├── docker-compose.override.yml
└── justfile
```

## Versions

Astro Runtime 3.4-2 (Airflow 3.4.1) · astronomer-cosmos ≥ 1.15 · pyiceberg ≥ 0.11.1 · dbt-core 1.x + dbt-duckdb + dbt-postgres · DuckDB ≥ 1.5.4 · Postgres 18.

> dbt Fusion (v2) is not used here yet: Cosmos and the dbt-duckdb Iceberg plugin run on dbt Core.
