# Superset dashboards (5 minutes)

1. Open http://localhost:8088 (admin / admin).
2. **Datasets → + Dataset**: database `Warehouse Postgres`, schema `gold`, and add:
   `gold_daily_revenue`, `gold_order_status_funnel`, `gold_revenue_by_country_tier`, `gold_product_performance`.
   Repeat with `Warehouse DuckDB` if you want to compare engines.
3. Suggested charts:

| Chart | Dataset | Config |
|---|---|---|
| Line chart "Daily revenue" | `gold_daily_revenue` | X: `order_date` · Metric: `SUM(revenue)` |
| Big number "Average order value" | `gold_daily_revenue` | `AVG(avg_order_value)` |
| Bar chart "Status funnel" | `gold_order_status_funnel` | X: `status` · Metric: `SUM(orders)` |
| Pivot "Country × tier" | `gold_revenue_by_country_tier` | Rows: `country` · Columns: `loyalty_tier` · `SUM(revenue)` |
| Table "Top products" | `gold_product_performance` | sort by `revenue` desc, limit 10 |

4. Combine them into a **Shop · Lakehouse** dashboard.

## What to watch after each demo

* `demo-updates`: the funnel moves from `placed` toward `paid/shipped/delivered`.
* `demo-schema-evolution`: the pivot goes from a single `unknown` column to `bronze/silver/gold/platinum`.
* `demo-late-arriving`: **nothing** changes. That is the point.

## Connections (created by `infra/superset/bootstrap.sh`)

* Postgres: `postgresql+psycopg2://lakehouse:lakehouse@warehouse-postgres:5432/warehouse`
* DuckDB: `duckdb:////data/warehouse.duckdb?access_mode=READ_ONLY`

## Preloaded dashboards (`just superset-setup`)

`scripts/superset_setup.py` uses only the Superset REST API (no extra deps) and is idempotent:
it creates one dataset per `gold.*` table on **Warehouse Postgres**, the charts, and two dashboards.
`just demo-initial` runs it after waiting for dbt.

* **Shop · Executive**: http://localhost:8088/superset/dashboard/shop-executive/
  revenue, orders, average order value, and active customers; daily revenue; revenue by country and
  `loyalty_tier`; top 10 customers by lifetime value.
* **Shop · Operations**: http://localhost:8088/superset/dashboard/shop-operations/
  orders by status; revenue by category; units per day; product performance.

After `just demo-schema-evolution`, run `just superset-setup` again so datasets refresh and
`loyalty_tier` shows real values.
