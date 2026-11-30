import os
import time

import boto3
from dotenv import load_dotenv

load_dotenv()


class SilverLayer:

    def __init__(self):
        self.glue_client = boto3.client(
            "glue",
            aws_access_key_id=os.environ.get("aws_access_key_id"),
            aws_secret_access_key=os.environ.get("aws_secret_access_key"),
            region_name=os.environ.get("region_name")
        )

    def trigger_spark_job(self, job_name, job_parameter):

        # Start Glue job
        response = self.glue_client.start_job_run(
            JobName=job_name,
            Arguments={
                '--load_date': job_parameter
            }
        )

        job_run_id = response['JobRunId']

        print(f"Glue job started. Run ID: {job_run_id}")

        # Polling mechanism
        while True:

            response = self.glue_client.get_job_run(
                JobName=job_name,
                RunId=job_run_id
            )

            job_run = response['JobRun']
            status = job_run['JobRunState']

            print(f"Current Glue job status: {status}")

            if status == 'SUCCEEDED':
                print("Glue job completed successfully!")
                break

            elif status in ['FAILED', 'STOPPED', 'TIMEOUT', 'ERROR', 'EXPIRED']:
                raise Exception(  # noqa: TRY002
                    f"Glue job failed! Status: {status}, "
                    f"Error: {job_run.get('ErrorMessage', 'Unknown error')}"
                )

            time.sleep(30)

        return job_run_id


    def trigger_crawler(self, crawler_name):

        # Start crawler
        self.glue_client.start_crawler(
            Name=crawler_name
        )

        print(f"Crawler started: {crawler_name}")

        # Polling mechanism
        while True:

            response = self.glue_client.get_crawler(
                Name=crawler_name
            )

            crawler = response['Crawler']
            state = crawler['State']

            print(f"Current crawler state: {state}")

            if state == 'READY':

                crawl_status = crawler.get(
                    'LastCrawl', {}
                ).get('Status')

                if crawl_status == 'SUCCEEDED':
                    print("Crawler completed successfully!")
                    break

                else:
                    raise Exception(  # noqa: TRY002
                        f"Crawler failed! Status: {crawl_status}"
                    )

            time.sleep(30)

        return f"Crawler {crawler_name} completed successfully!"