# Iceberg Lakehouse Demo · branch `kestra`

End-to-end lakehouse pipeline:

**landing (JSONL/Parquet on RustFS) → transfer operator → Apache Iceberg → dbt (bronze · silver · gold) on DuckDB and Postgres → dashboards**

Business logic is the same on every branch; only the orchestrator and BI tool change:

| Branch | Orchestrator | dbt | BI |
|---|---|---|---|
| `main` | **Airflow 3.3** (Astro CLI) | Cosmos (`DbtTaskGroup`) | **Superset** |
| `prefect` | **Prefect 3** | `prefect-dbt` (`PrefectDbtRunner`) | **Streamlit** |
| `kestra` ← **you are here** | **Kestra** | `io.kestra.plugin.dbt.cli.DbtCLI` | **Metabase** |

Everything is driven with `just` (`just` alone lists recipes).

> Compare the three orchestrators (or run them together): [Orchestrators guide](docs/orchestrators.md).

---

## Architecture

```mermaid
flowchart LR
    gen["scripts/generate_data.py<br/>(fake source system)"] -->|batch=000N| landing[(RustFS<br/>s3://landing/shop)]
    landing -->|flow lakehouse_ingest| raw[(Iceberg raw.*<br/>s3://warehouse + SQL catalog in Postgres)]
    raw -->|dbt-duckdb Iceberg plugin| duck[(DuckDB<br/>bronze · silver · gold)]
    raw -->|cli to-postgres| pgraw[(Postgres raw.*)]
    pgraw --> pg[(Postgres<br/>bronze · silver · gold)]
    duck -.->|optional driver| bi[Metabase]
    pg --> bi
```

* **Transfer**: on `main` this is Airflow's `LandingToIcebergOperator`; here it is a command, `python -m include.lakehouse.cli ingest --entity …`, calling the same function (`include/lakehouse/ingest.py`, pyarrow + fsspec + pyiceberg, no pandas).
* **Kestra flows** (`flows/*.yml`, namespace `demo.lakehouse`), synced from the folder:
  * `lakehouse_ingest`: `prepare_catalog` (create the catalog once) and a `Loop` over the four entities in parallel.
  * `lakehouse_dbt_duckdb` and `lakehouse_dbt_postgres`: start via a **Flow trigger** when ingest ends in `SUCCESS` (Airflow Assets equivalent).
* Each task runs in a `lakehouse-runner:local` container (Docker task runner) with the repo mounted at `/app`: Kestra orchestrates; the code stays the same.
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

* Docker, [uv](https://docs.astral.sh/uv/), [just](https://just.systems), curl
* ~6 GB free RAM for Docker

## Quickstart

> **If you previously ran the MinIO version:** switching the service to RustFS does not copy objects from
> the old volume. The Postgres catalog may still point at files RustFS does not have yet.
> To keep history, copy the S3 objects and verify the catalog before another load.
> To replay demos from scratch, back up your data and use `just nuke && just up`:
> `just nuke` deletes local stack data. You can also use another Compose project with
> `COMPOSE_PROJECT_NAME` in `.env` and keep a copy of `include/data/warehouse.duckdb` aside.

```bash
just up             # Kestra + RustFS + Postgres + Metabase + Jupyter (+ task image)
just check          # ✔ / ✘ per system and data layer
just demo-initial   # initial batch → lakehouse_ingest → both dbt flows → Metabase dashboards
```

`just ingest` (and every `just demo-*`) runs `lakehouse_ingest` and **also waits** for the two dbt flows fired by its Flow trigger (`scripts/kestra_run.py`).

| Service | URL | User |
|---|---|---|
| Kestra | http://localhost:8080 | admin@kestra.io / Admin1234 |
| Metabase | http://localhost:3000 | admin@example.com / Lakehouse2026! |
| RustFS | http://localhost:9001/rustfs/console/ | lakehouse / lakehouse123 |
| Postgres (warehouse) | localhost:5433 | lakehouse / lakehouse |
| Jupyter | http://localhost:8888 | no token |

> **Running Airflow (`main`) or Prefect at the same time?** `just side-by-side` remaps this stack to 2xxxx ports (Kestra :28080, Metabase :23000, RustFS :29001/rustfs/console/, Postgres :25433, Jupyter :28888); `just default-ports` restores the defaults.

---

## Demo walkthrough

Each demo writes a fixed-id batch and triggers ingest. After each one, check Kestra (Executions → Gantt / Logs), Iceberg, and Metabase.

| # | Command | What happens | How to inspect |
|---|---|---|---|
| 1 | `just demo-initial` | First batch: 200 customers, 40 products, 1000 orders. Iceberg tables are created. | `just tables` · `just snapshots customers` |
| 2 | `just demo-updates` | Updates (emails, countries, order statuses, prices), 3 GDPR deletes, and 5 exact duplicate rows. `raw` grows; `bronze` stays one row per key. | `just dedup-check` · `just history customers "customer_id = 7"` · `just time-travel customers` |
| 3 | `just demo-schema-evolution` | Source switches to Parquet: `loyalty_tier` appears on customers and `quantity` widens `int` → `long`. Iceberg evolves the schema without rewriting data. | `just schema-history customers` · `just schema order_items` · gold `gold_revenue_by_country_tier` stops saying `unknown` |
| 4 | `just demo-late-arriving` | **Older** events arrive after newer ones. Bronze must ignore them because it orders by `updated_at`. | Singular test `assert_bronze_dedup_keeps_latest` green · `gold_order_status_funnel` unchanged |
| 5 | `just demo-idempotency` | Re-running an already loaded batch writes nothing (snapshot property). | `landing_to_iceberg` outputs: `batches_skipped` includes `0001` · `just snapshots` with no new snapshot |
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

## Metabase

`just metabase-setup` (run by `just demo-initial`) creates the admin user, the **Warehouse Postgres** connection, and the same two dashboards as Superset on `main`, with native SQL over `gold` (idempotent: safe to re-run):

* **Shop · Executive**: revenue, orders, average order value, active customers; daily revenue; revenue by country × loyalty tier; top 10 customers.
* **Shop · Operations**: orders by status; revenue by category; units per day; product performance.

To compare with DuckDB: `just metabase-duckdb-driver` downloads the MotherDuck community driver and `just metabase-setup` adds **Warehouse DuckDB** (read-only). Optional: Metabase does not ship DuckDB by default.

## Jupyter

`notebooks/explore_lakehouse.ipynb` (`just notebook`): `jupysql` against Postgres and DuckDB, RustFS files via `s3fs` + `pyarrow`, DuckDB reading RustFS with `httpfs`, and Iceberg time travel with `pyiceberg`. `just notebook-check` executes the notebook end to end.

## Airflow vs Kestra

| | Airflow (`main`) | Kestra (this branch) |
|---|---|---|
| Definition | Python (DAGs) | Declarative YAML |
| Business code | custom operator in the Airflow process | commands in containers (Docker task runner) |
| Fan-out per entity | dynamic task mapping (`.partial().expand()`) | `Loop` + `concurrencyLimit` |
| Chain dbt | Assets | Flow trigger with `dependsOn` |
| dbt | Cosmos: 1 task per model | `DbtCLI`: one `dbt build` (per-model logs in the UI) |
| DuckDB concurrency | `max_active_tasks=1` | `concurrency.limit: 1` |

## Layout

```
├── flows/                     # Kestra: ingest, dbt DuckDB, dbt Postgres (YAML)
├── runner/                    # image used by each Kestra task
├── include/
│   ├── lakehouse/             # shared logic (+ cli.py for command-style orchestrators)
│   ├── dbt/shop/              # dbt project (bronze/silver/gold, 2 targets)
│   └── data/                  # warehouse.duckdb (gitignored)
├── scripts/                   # generator, Iceberg inspector, Metabase setup, kestra_run (uv)
├── notebooks/                 # Jupyter: jupysql, RustFS, pyiceberg
├── infra/                     # Postgres/RustFS init, Metabase plugins, Jupyter image
├── tests/                     # pytest (ingest)
├── docker-compose.yml
└── justfile
```

## Versions

Kestra 2.0 · dbt plugin `DbtCLI` · Metabase v0.65 · pyiceberg ≥ 0.11.1 · dbt-core 1.x + dbt-duckdb + dbt-postgres · DuckDB ≥ 1.5.4 · Postgres 18.

> The Kestra image is ~11 GB (all plugins): run `just up` once on a good connection. Kestra and Metabase use `JAVA_OPTS=-Xmx1g` so they fit on a laptop alongside other stacks.

> **Kestra 2.0:** flows use `io.kestra.plugin.core.flow.Loop` (formerly `ForEach`, with `{{ item.value }}`) and Flow triggers with `dependsOn` (formerly `preconditions`). There is no flow-level `pluginDefaults`, so each task declares its `containerImage` and `taskRunner`. `just up` publishes flows via the API (`just deploy`); after editing a flow, `just deploy`.

> dbt Fusion (v2) is not used here yet: the dbt-duckdb Iceberg plugin runs on dbt Core.
