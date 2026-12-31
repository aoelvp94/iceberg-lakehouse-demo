# Iceberg Lakehouse Demo · branch `prefect`

End-to-end lakehouse pipeline:

**landing (JSONL/Parquet on RustFS) → transfer operator → Apache Iceberg → dbt (bronze · silver · gold) on DuckDB and Postgres → dashboards**

Business logic is the same on every branch; only the orchestrator and BI tool change:

| Branch | Orchestrator | dbt | BI |
|---|---|---|---|
| `main` | **Airflow 3.3** (Astro CLI) | Cosmos (`DbtTaskGroup`) | **Superset** |
| `prefect` ← **you are here** | **Prefect 3** | `prefect-dbt` (`PrefectDbtRunner`) | **Streamlit** |
| `kestra` | **Kestra** | `io.kestra.plugin.dbt.cli.DbtCLI` | **Metabase** |

Everything is driven with `just` (`just` alone lists recipes).

> Compare the three orchestrators (or run them together): [Orchestrators guide](docs/orchestrators.md).

---

## Architecture

```mermaid
flowchart LR
    gen["scripts/generate_data.py<br/>(fake source system)"] -->|batch=000N| landing[(RustFS<br/>s3://landing/shop)]
    landing -->|task landing_to_iceberg| raw[(Iceberg raw.*<br/>s3://warehouse + SQL catalog in Postgres)]
    raw -->|dbt-duckdb Iceberg plugin| duck[(DuckDB<br/>bronze · silver · gold)]
    raw -->|task iceberg_to_pg| pgraw[(Postgres raw.*)]
    pgraw --> pg[(Postgres<br/>bronze · silver · gold)]
    duck --> bi[Streamlit]
    pg --> bi
```

* **Transfer**: on `main` this is Airflow's `LandingToIcebergOperator`; here it is the `landing_to_iceberg` task (`flows/lakehouse.py`). Both call the same function, `include/lakehouse/ingest.py` (pyarrow + fsspec + pyiceberg, no pandas).
* **Prefect flow**: `lakehouse-pipeline` → ingest tasks mapped per entity (in parallel) → subflow `dbt-duckdb` → subflow `dbt-postgres` (Iceberg→Postgres copies + dbt). `PrefectDbtRunner` turns each dbt node into a task, similar to Cosmos on Airflow.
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

* Docker, [uv](https://docs.astral.sh/uv/), [just](https://just.systems)
* ~6 GB free RAM for Docker

## Quickstart

> **If you previously ran the MinIO version:** switching the service to RustFS does not copy objects from
> the old volume. The Postgres catalog may still point at files RustFS does not have yet.
> To keep history, copy the S3 objects and verify the catalog before another load.
> To replay demos from scratch, back up your data and use `just nuke && just up`:
> `just nuke` deletes local stack data. You can also use another Compose project with
> `COMPOSE_PROJECT_NAME` in `.env` and keep a copy of `include/data/warehouse.duckdb` aside.

```bash
just up           # Prefect server + runner + RustFS + Postgres + Streamlit + Jupyter
just check        # ✔ / ✘ per system and data layer
just demo-initial # write the initial batch and run the deployment (waits until done)
```

| Service | URL | User |
|---|---|---|
| Prefect | http://localhost:4200 | — |
| Streamlit | http://localhost:8501 | — |
| RustFS | http://localhost:9001/rustfs/console/ | lakehouse / lakehouse123 |
| Postgres (warehouse) | localhost:5433 | lakehouse / lakehouse |
| Jupyter | http://localhost:8888 | no token |

> **Running Airflow (`main`) at the same time?** `just side-by-side` remaps this stack to 1xxxx ports (Prefect :14200, Streamlit :18501, RustFS :19001/rustfs/console/, Postgres :15433, Jupyter :18888); `just default-ports` restores the defaults. See the [orchestrators guide](docs/orchestrators.md).

---

## Demo walkthrough

Each demo writes a fixed-id batch and triggers ingest. After each one, check Prefect (flow runs + `ingest-summary` artifact), Iceberg, and Streamlit.

| # | Command | What happens | How to inspect |
|---|---|---|---|
| 1 | `just demo-initial` | First batch: 200 customers, 40 products, 1000 orders. Iceberg tables are created. | `just tables` · `just snapshots customers` |
| 2 | `just demo-updates` | Updates (emails, countries, order statuses, prices), 3 GDPR deletes, and 5 exact duplicate rows. `raw` grows; `bronze` stays one row per key. | `just dedup-check` · `just history customers "customer_id = 7"` · `just time-travel customers` |
| 3 | `just demo-schema-evolution` | Source switches to Parquet: `loyalty_tier` appears on customers and `quantity` widens `int` → `long`. Iceberg evolves the schema without rewriting data. | `just schema-history customers` · `just schema order_items` · gold `gold_revenue_by_country_tier` stops saying `unknown` |
| 4 | `just demo-late-arriving` | **Older** events arrive after newer ones. Bronze must ignore them because it orders by `updated_at`. | Singular test `assert_bronze_dedup_keeps_latest` green · `gold_order_status_funnel` unchanged |
| 5 | `just demo-idempotency` | Re-running an already loaded batch writes nothing (snapshot property). | Artifact `ingest-summary`: `batches_skipped=['0001']` · `just snapshots` with no new snapshot |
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
| `just test-dbt` | dbt unit test (`gold_daily_revenue`) + data tests (unique, not_null, relationships, accepted_values, dedup) on both engines. |

## Streamlit

`dashboard/app.py` (`just dashboard`): KPIs, daily revenue, status funnel, revenue by tier and country, top customers and products. `dashboard/` is mounted into the container: editing `app.py` hot-reloads. The sidebar switches between **DuckDB** and **Postgres**: same gold models, two engines. Queries return Arrow tables (no pandas in our code).

> DuckDB allows a single writer: if Streamlit shows a lock error while dbt runs, wait for the flow and press `R`.

## Jupyter

`notebooks/explore_lakehouse.ipynb` (`just notebook`): `jupysql` against Postgres and DuckDB, RustFS files via `s3fs` + `pyarrow`, DuckDB reading RustFS with `httpfs`, and Iceberg time travel with `pyiceberg`. `just notebook-check` executes the notebook end to end.

## Airflow vs Prefect

| | Airflow (`main`) | Prefect (this branch) |
|---|---|---|
| Unit | Declared DAG, parsed by the scheduler | Decorated Python functions (`@flow`, `@task`) |
| Fan-out per entity | dynamic task mapping (`.partial().expand()`) | `task.map(...)` |
| Chain dbt after ingest | Assets (data-aware scheduling) across DAGs | subflows inside the same flow |
| dbt | Cosmos: 1 task per model + tests | `PrefectDbtRunner`: 1 task per node |
| Reuse | custom operator (`LandingToIcebergOperator`) | task wrapping the same function |

## Layout

```
├── flows/                     # Prefect: flow + runner Dockerfile
├── dashboard/                 # Streamlit
├── notebooks/                 # Jupyter: jupysql, RustFS, pyiceberg
├── include/
│   ├── lakehouse/             # shared logic (orchestrator-free)
│   ├── dbt/shop/              # dbt project (bronze/silver/gold, 2 targets)
│   └── data/                  # warehouse.duckdb (gitignored)
├── scripts/                   # data generator + Iceberg inspector (uv)
├── infra/                     # Postgres/RustFS init, Jupyter image
├── tests/                     # pytest (ingest)
├── docker-compose.yml
└── justfile
```

## Versions

Prefect 3 · prefect-dbt ≥ 0.7 · Streamlit · pyiceberg ≥ 0.11.1 · dbt-core 1.x + dbt-duckdb + dbt-postgres · DuckDB ≥ 1.5.4 · Postgres 18.

> dbt Fusion (v2) is not used here yet: `prefect-dbt` and the dbt-duckdb Iceberg plugin run on dbt Core.
