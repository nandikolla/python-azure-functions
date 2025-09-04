import logging
import azure.functions as func
from azure.storage.queue import QueueClient
import csv
import io
import os
import json

def main(myblob: func.InputStream):
    logging.info(f"Processing blob: {myblob.name}, Size: {myblob.length} bytes")

    conn_str = os.environ["AzureWebJobsStorage"]
    queue_client = QueueClient.from_connection_string(conn_str, "csv-batches")
    queue_client.create_queue()

    batch_size = int(os.getenv("BATCH_SIZE", "1000"))

    content = myblob.read().decode("utf-8")
    reader = csv.DictReader(io.StringIO(content))

    batch = []
    for row in reader:
        batch.append(row)
        if len(batch) >= batch_size:
            queue_client.send_message(json.dumps(batch))
            logging.info(f"Queued batch of {len(batch)} rows")
            batch = []

    if batch:
        queue_client.send_message(json.dumps(batch))
        logging.info(f"Queued final batch of {len(batch)} rows")
