# Retail Sales ETL | Azure Databricks and Azure Functions

A portfolio implementation for Genpact Data Engineer 4A. An HTTP-triggered Azure Function submits a configured Databricks job. PySpark validates synthetic order and product CSVs, writes accepted records, rejects and daily sales to Parquet, then checks the written tables using Spark SQL.

## What to demo

- **Ingestion and mapping** — Join orders to a product catalog and transform raw fields into typed records.
- **Data quality** — Reject missing and duplicate order IDs, malformed dates, invalid quantities or prices, and unknown products.
- **Reconciliation** — The local sample produced 11 input rows, 4 accepted and 7 rejected. Accepted and reported revenue both totaled INR 8,693.00.
- **Run monitoring** — A successful run has a `run.json` with counts, rejection reasons and runtime. Failed batches produce a failure record. For a Unity Catalog volume, read a run only after `run.json` is present, parses successfully and shows `status: succeeded`.
- **Trigger retries** — Using the same batch identifier on the same job sends the same idempotency token. A 202 response acknowledges submission. Check the job run separately for completion.

## Start here

1. Run the [local PySpark demo](docs/local-pyspark.md).
2. Follow the [Azure deployment walkthrough](docs/azure-deployment.md) when you have an Azure subscription and a Unity Catalog-enabled Azure Databricks workspace.
3. Review the [mapping](docs/mapping.md), [operations runbook](docs/runbook.md) and [verified local baseline run](docs/sample-run.json).

## Verification

The baseline PySpark pipeline previously passed both integration tests. For this Azure edition, the Databricks request and retry token were verified with mock HTTP tests, and the Python sources compiled. Cloud infrastructure, Functions host startup and Azure Databricks execution have yet to be verified.
