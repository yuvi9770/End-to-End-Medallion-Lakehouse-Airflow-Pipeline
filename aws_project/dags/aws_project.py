import os
import sys

sys.path.append(os.path.join(os.path.dirname(__file__), '..'))
from datetime import datetime, timedelta

from airflow.sdk import dag, task
from dotenv import load_dotenv
from utils.bronze_layer import BronzeLayer
from utils.gold_layer import GoldLayer
from utils.silver_layer import SilverLayer

load_dotenv()

@dag(
    schedule='@daily',
    is_paused_upon_creation=False,
)
def aws_project():

    @task.python(retries=3, retry_delay=timedelta(seconds=5))
    def extract_load():
        urls = [
            "https://raw.githubusercontent.com/anshlambagit/ApacheAirflow/refs/heads/main/airports.csv",
            "https://raw.githubusercontent.com/anshlambagit/ApacheAirflow/refs/heads/main/bookings.csv",
            "https://raw.githubusercontent.com/anshlambagit/ApacheAirflow/refs/heads/main/passengers.csv"
        ]
        
        currentdate = datetime.now().strftime("%Y-%m-%d")

        obj = BronzeLayer()

        for url in urls:
            fetched_data = obj.ingest_data_api(url)
            object_key = f"bronze/{currentdate}/{url.split('/')[-1]}"
            bucket_name = os.environ.get("bucket_name")
            obj.put_data_s3(bucket_name, object_key, fetched_data)

        return currentdate

    # trigger glue and store in delta format
    @task.python(retries=3, retry_delay=timedelta(seconds=5))
    def transform_load_s3(ti):
        last_load_date = ti.xcom_pull(task_ids='extract_load', key='return_value')

        obj = SilverLayer()
        job_run_id = obj.trigger_spark_job("silver_layer", last_load_date)
        print(f"Glue job started with JobRunId: {job_run_id}")

    # trigger glue and store in parquet format
    @task.python(retries=3, retry_delay=timedelta(seconds=5))
    def transform_load_s3_parquet(ti):
        last_load_date = ti.xcom_pull(task_ids='extract_load', key='return_value')

        obj = SilverLayer()
        job_run_id = obj.trigger_spark_job("silver_layer_athena", last_load_date)
        print(f"Glue job started with JobRunId: {job_run_id}")


    # trigger the glue crawler
    @task.python(retries=3, retry_delay=timedelta(seconds=5))
    def trigger_crawler():
        obj = SilverLayer()
        crawler_resp = obj.trigger_crawler("crawler_silver")
        print(crawler_resp)


    # triger databricks
    @task.python(retries=3, retry_delay=timedelta(seconds=5))
    def trigger_databricks(ti):
        last_load_date = ti.xcom_pull(task_ids='extract_load', key='return_value')

        obj = GoldLayer()
        resp = obj.trigger_databricks_job(
            job_id=386350421171420,
            run_date=last_load_date
        )

        return resp


    extract_load() >> [transform_load_s3(), transform_load_s3_parquet()] >> trigger_crawler() >> trigger_databricks()

aws_project_dag = aws_project()