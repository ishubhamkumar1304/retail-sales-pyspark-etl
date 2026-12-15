"""Submit one preconfigured Databricks job per caller-provided batch identifier."""
import json
import re
from hashlib import sha256
from urllib.request import Request, urlopen

HOST = re.compile(r"https://[a-z0-9-]+\.azuredatabricks\.net/?", re.I)
BATCH = re.compile(r"[A-Za-z0-9_-]{1,64}")


def submit(batch_id, host, token, job_id, opener=urlopen):
    if not isinstance(batch_id, str) or not BATCH.fullmatch(batch_id):
        raise ValueError("batch_id must contain 1–64 letters, digits, underscores or hyphens")
    if not HOST.fullmatch(host) or not token or not job_id.isdecimal() or int(job_id) <= 0:
        raise RuntimeError("Invalid Databricks configuration")
    key = sha256(f"{job_id}:{batch_id}".encode()).hexdigest()
    request = Request(host.rstrip("/") + "/api/2.2/jobs/run-now",
                      data=json.dumps({"job_id": int(job_id), "idempotency_token": key}).encode(),
                      headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"})
    with opener(request, timeout=10) as response:
        run_id = json.load(response)["run_id"]
    if type(run_id) is not int or run_id <= 0:
        raise RuntimeError("Databricks returned an invalid run ID")
    return {"batch_id": batch_id, "run_id": run_id, "status": "submitted"}
