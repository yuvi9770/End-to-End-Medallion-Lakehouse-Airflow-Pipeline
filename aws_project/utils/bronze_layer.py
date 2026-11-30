import os
from io import StringIO

import boto3
import pandas as pd
import requests
from dotenv import load_dotenv

load_dotenv()

class BronzeLayer:

    def __init__(self):
        pass

    def ingest_data_api(self, url):
        response = requests.get(url)

        if response.status_code == 200:
            data = response.text
            df = pd.read_csv(StringIO(data))

            # convert the DataFrame to csv in memory
            csv_buffer = StringIO()
            df.to_csv(csv_buffer, index=False)

            # print the content
            # print(csv_buffer.getvalue())
            
            return csv_buffer.getvalue()
        else:
            print(f"Failed to fetch data from API. Status code: {response.status_code}")


    def put_data_s3(self, bucket_name, object_key, data):
        aws_access_key_id = os.environ.get("aws_access_key_id")
        aws_secret_access_key = os.environ.get("aws_secret_access_key")
        region_name = os.environ.get("region_name")

        s3_client = boto3.client(
            "s3",
            aws_access_key_id=aws_access_key_id,
            aws_secret_access_key=aws_secret_access_key,
            region_name=region_name
        )

        s3_client.put_object(
            Bucket=bucket_name,
            Key=object_key,
            Body=data
        )

        return f"Data successfully uploaded to s3://{bucket_name}/{object_key}"