# Three orchestrators, one architecture

The lakehouse is the same on every branch. What changes is **who orchestrates** (and which BI tool you use to inspect results):

| Branch | Orchestrator | How dbt runs | Chain dbt after ingest | BI |
|---|---|---|---|---|
| `main` | **Airflow 3.3** (Astro CLI) | **Cosmos**: one task per model + its tests | **Assets**: `lakehouse_ingest` updates `iceberg_raw` and that triggers both dbt DAGs | **Superset** (+ Streamlit as an Airflow plugin) |
| `prefect` | **Prefect 3** | **prefect-dbt** (`PrefectDbtRunner`): one task per dbt node | **Subflows** inside the same flow | **Streamlit** |
| `kestra` | **Kestra** | **DbtCLI**: one task that runs `dbt build` in a container | **Flow triggers**: dbt flows listen for ingest `SUCCESS` | **Metabase** |

What **does not** change (so numbers must match across all three):

* `include/lakehouse/`: landing → Iceberg ingest (pyarrow + fsspec + pyiceberg) and Iceberg → Postgres copy.
  All three orchestrators call **the same functions**.
* `include/dbt/shop/`: the same dbt project (bronze → silver → gold) with DuckDB and Postgres targets.
* `scripts/generate_data.py`: the same four scenarios (`initial`, `updates`, `schema-evolution`, `late-arriving`).
* The same dashboards: **Shop · Executive** and **Shop · Operations** (Superset on `main`, Metabase on `kestra`)
  and the same Streamlit app (`main` and `prefect`).

```mermaid
flowchart LR
    gen[generate_data.py] --> landing[(RustFS landing)]
    landing -->|parallel ingest, 1 per entity| raw[(Iceberg raw.*)]
    raw -->|dbt-duckdb reads Iceberg| duck[(DuckDB bronze/silver/gold)]
    raw -->|copy| pgraw[(Postgres raw.*)] --> pg[(Postgres bronze/silver/gold)]
    duck --> bi[Dashboards]
    pg --> bi
    subgraph orq [Orchestrator: Airflow · Prefect · Kestra]
      direction LR
      i[ingest] --> d1[dbt DuckDB]
      i --> d2[copy + dbt Postgres]
    end
```

---

## Option A: run one stack

Simplest path. Each branch has its own Compose project, volumes, and data, so you can switch without losing state.

```bash
git switch main      # or: prefect | kestra
just up
just check           # everything ✔
just demo-initial
```

To switch orchestrators:

```bash
just down
git switch prefect   # or kestra / main
just up
```

| | `main` (Airflow) | `prefect` | `kestra` |
|---|---|---|---|
| Orchestrator | http://localhost:8080 | http://localhost:4200 | http://localhost:8080 (admin@kestra.io / Admin1234) |
| BI | Superset http://localhost:8088 (admin / admin) | Streamlit http://localhost:8501 | Metabase http://localhost:3000 (admin@example.com / Lakehouse2026!) |
| RustFS | http://localhost:9001/rustfs/console/ | http://localhost:9001/rustfs/console/ | http://localhost:9001/rustfs/console/ |
| Postgres | localhost:5433 | localhost:5433 | localhost:5433 |
| Jupyter | http://localhost:8888 | http://localhost:8888 | http://localhost:8888 |

---

## Option B: all three side by side

Useful for comparing stacks live. Each branch lives in its own folder via
[`git worktree`](https://git-scm.com/docs/git-worktree); `prefect` / `kestra` shift ports with
`just side-by-side` so they do not collide with `main`.

```bash
# in the repo (main branch): Airflow on default ports
just up

# sibling folders for the other branches (git worktree) with ports already remapped
just worktrees

cd ../lakehouse-prefect && just up     # ports 1xxxx
cd ../lakehouse-kestra  && just up     # ports 2xxxx
```

`just worktrees` is equivalent to `git worktree add ../lakehouse-prefect prefect` (and the same for `kestra`) plus
`just side-by-side` in each folder. Then in each folder: `just demo-initial` (and the other demos). `just check` and `just urls`
show that stack's ports.

| | `main` (Airflow) | `prefect` (1xxxx) | `kestra` (2xxxx) |
|---|---|---|---|
| Orchestrator | http://localhost:8080 | http://localhost:14200 | http://localhost:28080 |
| BI | http://localhost:8088 (Superset) · http://localhost:8501 (Streamlit) | http://localhost:18501 (Streamlit) | http://localhost:23000 (Metabase) |
| RustFS console | http://localhost:9001/rustfs/console/ | http://localhost:19001/rustfs/console/ | http://localhost:29001/rustfs/console/ |
| Postgres | localhost:5433 | localhost:15433 | localhost:25433 |
| Jupyter | http://localhost:8888 | http://localhost:18888 | http://localhost:28888 |

> **Memory.** With 8 GB for Docker you can run **two** stacks at once (verified: Airflow + Prefect and
> Airflow + Kestra). For all three, raise Docker Desktop memory to 12 GB or `just down` the stack you
> are not looking at. Kestra and Metabase run with `JAVA_OPTS=-Xmx1g` so they do not consume all RAM.
>
> **Downloads.** The first `just up` pulls large images: Kestra ~11 GB (all plugins),
> Metabase ~2 GB, Jupyter ~3 GB. Do it once on a good connection.
>
> `just default-ports` restores standard ports on `prefect` / `kestra`.

---

## Airflow (`main`)

**Ingest.** `LandingToIcebergOperator` with dynamic task mapping (`.partial().expand(entity=...)`): one
instance per entity at runtime. `prepare_catalog` runs first so parallel loads do not race creating the catalog.

![DAGs in Airflow](img/airflow-dags.jpg)

![lakehouse_ingest: prepare_catalog → landing_to_iceberg (mapped) → summarize](img/airflow-ingest-graph.jpg)

**dbt.** Cosmos reads the dbt project and builds a task group per model, with its `run` and `test`.
Cross-model tests (relationships) land in separate tasks after both parents.

![lakehouse_dbt_postgres with Cosmos task groups expanded](img/airflow-dbt-postgres-graph.jpg)

![lakehouse_dbt_duckdb: same project, other target](img/airflow-dbt-duckdb-graph.jpg)

**BI.** Superset with preloaded dashboards (`just superset-setup`) and Streamlit embedded in Airflow
via a plugin (`plugins/lakehouse_dashboard.py`).

![Streamlit inside Airflow (plugin)](img/airflow-plugin-streamlit.jpg)

---

## Prefect (`prefect`)

**Ingest.** A Python `@flow`: `prepare_iceberg_catalog`, then `landing_to_iceberg.map(...)` (one
task per entity, in parallel). Results land in the `ingest-summary` artifact.

**dbt.** Two subflows, `dbt-duckdb` and `dbt-postgres` (the latter first copies Iceberg → Postgres with
`iceberg_to_pg.map(...)`). `PrefectDbtRunner` turns each model and test into a task.

![lakehouse-pipeline: ingest tasks and both dbt subflows](img/prefect-pipeline-run.jpg)

**BI.** The same Streamlit app (`dashboard/app.py`), with a DuckDB / Postgres selector.

![Streamlit on the prefect branch](img/prefect-streamlit.jpg)

---

## Kestra (`kestra`)

**Ingest.** YAML flows (`flows/*.yml`, namespace `demo.lakehouse`). `lakehouse_ingest` runs
`prepare_catalog`, then a `Loop` over the four entities in parallel. Each task runs in a container
(`lakehouse-runner:local`, Docker task runner) with the repo mounted and executes
`python -m include.lakehouse.cli ...` — the same functions Airflow and Prefect use.

**dbt.** `lakehouse_dbt_duckdb` and `lakehouse_dbt_postgres` use a **Flow trigger** (`dependsOn` the
`SUCCESS` of `lakehouse_ingest`); Kestra shows that link under *Dependencies*. dbt runs via
`DbtCLI` (one `dbt build` per flow); per-model detail is in the logs.

**BI.** Metabase with the same two dashboards as Superset (`just metabase-setup`, run by `just demo-initial`).

> **Kestra 2.0.** Flows use `Loop` (formerly `ForEach`) and Flow triggers with `dependsOn` (formerly
> `preconditions`). `just up` publishes flows via the API; after editing one, `just deploy`.

---

## Do the numbers match? (checklist)

After the four demos (`initial`, `updates`, `schema-evolution`, `late-arriving`) on any
orchestrator, you should see exactly this:

| Where | Expected |
|---|---|
| `just compare` (funnel, DuckDB and Postgres) | placed 700 · paid 150 · shipped 101 · delivered 99 |
| Dashboard KPIs | Revenue ≈ 2.85M · Orders 1,050 · AOV 2,712.48 · Active customers 200 |
| `just dedup-check` | raw 438 · bronze 200 |
| `just schema-history order_items` | `quantity` int → long |
| `just test-dbt` | green on both engines |

If one orchestrator diverges, the problem is **not** the SQL or the ingest (same files): check what ran and in what order.

## Discussion points

* **dbt granularity.** Cosmos and prefect-dbt expose each model as a task (retries and logs per model). DbtCLI runs a full `dbt build` in one task: simpler, but a single model failure retries everything.
* **How chaining works.** Assets (Airflow) and Flow triggers (Kestra) decouple producers and consumers; Prefect subflows keep them in one code path. What if another team later needs to react to "Iceberg updated"?
* **Code vs config.** Python DAGs/flows (Airflow, Prefect) vs declarative YAML (Kestra).
* **Where code runs.** Airflow worker, Prefect runner, or a container per task (Kestra Docker task runner).
