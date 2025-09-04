import logging
import azure.functions as func
import json
import os
from azure.storage.blob import BlobClient
from datetime import datetime

def main(msg: func.QueueMessage):
    failed_batch = json.loads(msg.get_body().decode("utf-8"))
    logging.error(f"Poison batch received with {len(failed_batch)} rows")

    # Save to Blob Storage for review
    conn_str = os.environ["AzureWebJobsStorage"]
    blob_name = f"failed-batches/{datetime.utcnow().strftime('%Y%m%d%H%M%S')}.json"
    blob_client = BlobClient.from_connection_string(conn_str, container_name="failed-batches", blob_name=blob_name)
    blob_client.upload_blob(json.dumps(failed_batch), overwrite=True)

    logging.info(f"Poison batch written to blob: {blob_name}")
