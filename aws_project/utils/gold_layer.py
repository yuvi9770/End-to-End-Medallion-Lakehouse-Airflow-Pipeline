import os

from databricks.sdk import WorkspaceClient
from dotenv import load_dotenv

load_dotenv()

class GoldLayer:
    def __init__(self):
        pass

    def trigger_databricks_job(self, job_id: int, run_date: str):

        databricks_pat = os.getenv("Databricks_PAT")
        databricks_host = os.getenv("Databricks_HOST")

        client = WorkspaceClient(
            host=databricks_host,
            token=databricks_pat
        )

        # trigger the databricks job
        run = client.jobs.run_now(
            job_id=job_id,
            notebook_params={
                "run_date": run_date
            }
        )

        return f"trigger databricks job id : {run.run_id}"