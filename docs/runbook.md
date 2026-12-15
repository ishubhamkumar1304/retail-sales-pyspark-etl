# Operational runbook

## Verify a run

The CLI prints the published run path. Open its `run.json` and check all three balance fields. A rejected row is a tracked business data exception. A failed reconciliation blocks publication.

To query Parquet from the project folder, run `python` with the project environment and use the printed path:

```python
from pyspark.sql import SparkSession
spark = SparkSession.builder.master("local[2]").getOrCreate()
spark.read.parquet(r"runs/<run-id>/rejected").show(truncate=False)
spark.read.parquet(r"runs/<run-id>/daily_sales").show(truncate=False)
spark.stop()
```

## Recover and replay

- **Input/header failure** — Verify both file paths, CSV format and column order against the mapping.
- **Catalog failure** — Resolve missing category values and duplicate product IDs in the source.
- **Balance failure** — Read the error summary from `<run-id>.failed.json` and investigate before retrying.
- **Row-level rejects** — Review the original order values and fix the source. For duplicates, confirm which row owns the identifier before removing or correcting records.

Run the same command again with the corrected batch. A new run directory is created, so prior successful outputs remain available. Point downstream analysis to the desired run rather than unioning reruns. Failed runs leave a failure report. An interrupted process can leave a hidden partial folder, which may be removed after confirming the process has exited.
