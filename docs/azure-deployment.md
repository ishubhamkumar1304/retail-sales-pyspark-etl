# Deploy the Azure demo

Use an Azure subscription and an Azure Databricks workspace with Unity Catalog and volume-capable compute. Cloud resources may incur charges. Use fictional input files.

## 1. Configure Azure Databricks

1. Create or select a Unity Catalog volume. Give the job identity read access to inputs and write access to its output location.
2. Upload `data/orders.csv` and `data/products.csv` to the volume's `input` directory.
3. Connect the project as a Git-backed source for a Lakeflow Job. Add a Python script task targeting `databricks_job.py`. Keep `pipeline.py` and `sql/reconcile.sql` in the same repository layout.
4. Use compatible workspace compute with PySpark and volume support. Use the workspace's PySpark instead of installing the local pinned PySpark on the cluster.
5. Use the following script parameters as an array and replace the example volume names.

```json
["--orders", "/Volumes/demo/retail/etl/input/orders.csv",
 "--products", "/Volumes/demo/retail/etl/input/products.csv",
 "--output", "/Volumes/demo/retail/etl/runs"]
```

6. Run it once from Databricks. Open its output and check the exact row count and revenue in `run.json`. Note the job ID. The original sample's expected revenue is INR 8,693.00.

## 2. Configure the Azure Function

Deploy from the `azure_function/` directory into a Python Azure Functions app. Set `DATABRICKS_HOST`, `DATABRICKS_JOB_ID` and `DATABRICKS_TOKEN` in application settings. For this demo use a Databricks token for an identity that can run only the intended job where practical. Keep credentials out of Git and logs. The HTTP route requires a function key.

## 3. Submit and verify

Set your deployed function URL and key in your local terminal, then invoke it:

```powershell
Invoke-RestMethod -Method Post -Uri "$env:RETAIL_FUNCTION_URL/api/retail-etl" `
  -Headers @{"x-functions-key" = $env:RETAIL_FUNCTION_KEY} `
  -ContentType "application/json" -Body '{"batch_id":"demo-orders-001"}'
```

A successful request returns a Databricks run ID. Use **Runs** in Databricks to verify job completion and inspect the resulting volume outputs. Repeat the request with the same batch ID to check idempotency. Use a fresh batch ID for a new job run. The batch ID identifies the trigger request. Inputs and output paths stay configured in the job.
