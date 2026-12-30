# Lakehouse Data Quality (`dbt-trino`)

Post-write relational, financial, and reconciliation assertions running via **Trino** directly against Spark-materialized **Iceberg** tables (`silver`, `gold`, and `ops`).

## Why `sources` (not dbt `models`)?
Spark owns materialization into Iceberg (`src/pipelines/silver_pipeline.py`, `src/pipelines/gold_pipeline.py`). Declaring those tables as dbt `sources` preserves lineage in `target/manifest.json` without duplicating or overwriting Spark's Iceberg tables.

## Prerequisites
1. Create the failure storage schema in Trino (once):
   ```sql
   CREATE SCHEMA IF NOT EXISTS iceberg.dq_failures;
   ```
2. Install `dbt-trino` in an isolated virtualenv (recommended so dbt dependencies never conflict with Airflow/PySpark):
   ```bash
   python3 -m venv .venv-dbt
   source .venv-dbt/bin/activate
   pip install "dbt-core>=1.8.0,<1.10.0" "dbt-trino>=1.8.0,<1.10.0"
   ```
3. Install dbt packages and verify Trino connectivity:
   ```bash
   cd dbt_project
   dbt deps --profiles-dir .
   dbt debug --profiles-dir . --target dev
   ```

## Common Commands
- **Run full test suite (all layers + full-table FK audit):**
  ```bash
  dbt test --profiles-dir . --target dev
  ```
- **Run date-windowed DAG/CI gates (partition-pruned):**
  ```bash
  dbt test --profiles-dir . --target docker \
    --select tag:dag_gate \
    --vars '{"start_date": "2026-05-01", "end_date": "2026-05-13"}'
  ```
- **Run by layer or concern:**
  ```bash
  dbt test --profiles-dir . --select source:silver
  dbt test --profiles-dir . --select source:gold
  dbt test --profiles-dir . --select tag:reconciliation
  dbt test --profiles-dir . --select tag:financial
  dbt source freshness --profiles-dir .
  ```
- **Custom tolerance override:**
  ```bash
  dbt test --profiles-dir . --select tag:reconciliation \
    --vars '{"amount_tolerance": 0.05, "count_tolerance": 0}'
  ```

## Inspecting Failures
Every failing test writes offending keys/rows as a table in `iceberg.dq_failures` (configured via `+store_failures: true`, `+store_failures_as: table`, and `macros/generate_schema_name.sql`).

```sql
SHOW TABLES FROM iceberg.dq_failures;
SELECT * FROM iceberg.dq_failures.assert_gold_vs_silver_by_country;
SELECT * FROM iceberg.dq_failures.assert_silver_orders_customer_integrity;
```

## Severity Policy
- **`error` (blocking CI/DAG gate):** PK/composite key uniqueness, non-null keys, FK integrity, financial bounds, Silver↔Gold reconciliation (`ABS(gold_val - silver_val) <= tol`).
- **`warn` (non-blocking alert):** Soft operational signals such as duplicate `customer_id`/`order_id` events, optional `promo_code` values, post-evolution `tier` nulls, 0-item orders, and new DLQ rows in `iceberg.ops.quarantine_dlq`.
