# Retail Sales ETL with PySpark

This portfolio pipeline turns synthetic order and product CSVs into validated Parquet tables and a daily revenue report. It quarantines bad rows, reconciles the written results with Spark SQL, and publishes a run only after all checks pass.

## Run in VS Code on Windows

Install Python 3.12 and Java 21, and point `JAVA_HOME` to your JDK. Open the extracted `retail-spark-azure` folder in VS Code. In PowerShell, run each command in order.

```powershell
java -version
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe pipeline.py
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```

If Windows cannot start a local Spark connection, try setting `$env:SPARK_LOCAL_IP = '127.0.0.1'` in that PowerShell window. The project uses local Spark and has no cloud credentials or external data sources.

## Follow the demo

1. Open `data/orders.csv`. Order O105 has a negative price and O107 appears twice.
2. Run the pipeline and open `runs/<run-id>/run.json`. O105 contributes to `INVALID_PRICE`. Both O107 rows contribute to `DUPLICATE_ORDER_ID`.
3. Verify that 11 input rows split into 4 accepted rows and 7 rejects. Accepted detail and the daily report both total **INR 8,693.00**.
4. Inspect the query in `sql/reconcile.sql`. It checks input conservation, accepted-to-report counts and exact decimal revenue totals. See the [runbook](runbook.md) for inspecting Parquet and replaying a batch.

## Output tables

| Path | Grain | Contents |
|---|---|---|
| `accepted/` | One row per accepted order | Parsed date, quantity, price, category and decimal revenue |
| `rejected/` | One row per rejected source row | Trimmed source fields and first rejection reason |
| `daily_sales/` | One row per date and category | Order count and revenue |
| `run.json` | One per successful run | Counts, rule failures, revenue reconciliation and runtime |

See [source-to-target mapping](mapping.md) for rules and duplicate handling. This is a local batch simulation with synthetic data. It does not claim Databricks execution, external scheduling, or production-scale throughput. The GitHub Actions configuration runs the integration tests on push and pull requests after the repository is published.
