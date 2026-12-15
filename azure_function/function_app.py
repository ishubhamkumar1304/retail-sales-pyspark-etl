import json
import logging
import os

import azure.functions as func

from trigger import BATCH, submit

app = func.FunctionApp(http_auth_level=func.AuthLevel.FUNCTION)


def response(payload, status):
    return func.HttpResponse(json.dumps(payload), status_code=status, mimetype="application/json")


@app.route(route="retail-etl", methods=["POST"])
def retail_etl(req: func.HttpRequest) -> func.HttpResponse:
    try:
        body = req.get_json()
    except ValueError:
        return response({"error": "Send a JSON object containing batch_id."}, 400)
    batch_id = body.get("batch_id") if isinstance(body, dict) else None
    if not isinstance(batch_id, str) or not BATCH.fullmatch(batch_id):
        return response({"error": "batch_id must contain 1–64 letters, digits, underscores or hyphens."}, 400)
    try:
        result = submit(batch_id, os.environ["DATABRICKS_HOST"], os.environ["DATABRICKS_TOKEN"],
                        os.environ["DATABRICKS_JOB_ID"])
    except (KeyError, OSError, ValueError, RuntimeError, TypeError) as error:
        logging.warning("Databricks submission failed (%s)", type(error).__name__)
        return response({"error": "Job submission could not be confirmed. Check configuration or retry with the same batch_id."}, 502)
    logging.info("Submitted Databricks run %s", result["run_id"])
    return response(result, 202)
