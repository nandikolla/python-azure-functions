import logging
import azure.functions as func
import requests
import os
import json
import time
from azure.data.tables import TableClient, TableEntity

# --------------------------
# Module-level initialization
# --------------------------
conn_str = os.environ["AzureWebJobsStorage"]
table_client = TableClient.from_connection_string(conn_str, "ProcessedRows")
# Table should be created once during deployment or cold start; avoid per-batch creation
# table_client.create_table_if_not_exists()  <-- removed

api_url = os.environ["TARGET_API_URL"]
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "3"))
RETRY_DELAY = int(os.getenv("RETRY_DELAY", "5"))

# --------------------------
# Function entry point
# --------------------------
def main(msg: func.QueueMessage):
    batch = json.loads(msg.get_body().decode("utf-8"))
    logging.info(f"Processing batch of {len(batch)} rows")

    # Deduplicate rows
    new_rows = deduplicate_rows(batch)

    if not new_rows:
        logging.info("All rows already processed. Skipping batch.")
        return

    # Attempt bulk POST
    try:
        response = requests.post(api_url, json=new_rows, timeout=30)
        if response.status_code == 200:
            mark_rows_processed(new_rows)
            logging.info(f"Bulk batch of {len(new_rows)} rows processed successfully")
            return
        else:
            logging.warning(f"Bulk POST failed: {response.status_code}, falling back to row-level retry")
    except Exception as ex:
        logging.warning(f"Bulk POST exception: {ex}, falling back to row-level retry")

    # Row-level retry
    for row in new_rows:
        row_id = row.get("Id")
        success = False
        for attempt in range(1, MAX_RETRIES + 1):
            try:
                response = requests.post(api_url, json=row, timeout=10)
                if response.status_code == 200:
                    mark_rows_processed([row])
                    success = True
                    break
                else:
                    logging.warning(f"Row {row_id} failed: {response.status_code} attempt {attempt}")
            except Exception as ex:
                logging.warning(f"Row {row_id} exception attempt {attempt}: {ex}")
            time.sleep(RETRY_DELAY * attempt)

        if not success:
            logging.error(f"Row {row_id} permanently failed after {MAX_RETRIES} retries")
            # Azure Functions will move failed message to poison queue automatically
#---------------------------------------------------
#We fetch all existing processed IDs for the current batch in one query.
#One query per batch, instead of N queries for N rows.
#Much lower latency and fewer storage transactions.
# Scales better for 1000+ rows per batch.
#Then filter locally instead of hitting Table Storage for each row.  
#---------------------------------------------------    
def deduplicate_rows(batch):
    """Remove already processed rows using a batch query to Table Storage"""
    if not batch:
        return []

    row_ids = [row.get("Id") for row in batch]

    # Build OData filter string (RowKey eq 'id1' or RowKey eq 'id2' ...)
    filter_query = " or ".join([f"RowKey eq '{rid}'" for rid in row_ids])

    existing_ids = set()
    try:
        entities = table_client.query_entities(
            query_filter=filter_query,
            select=["RowKey"]
        )
        existing_ids = {entity["RowKey"] for entity in entities}
    except Exception as ex:
        logging.warning(f"Deduplication query failed, fallback to no dedup: {ex}")
        existing_ids = set()

    # Filter out already processed rows
    new_rows = [row for row in batch if row.get("Id") not in existing_ids]
    logging.info(f"Deduplication removed {len(batch) - len(new_rows)} rows out of {len(batch)}")
    return new_rows


# --------------------------
# Helper to mark rows as processed
# --------------------------
def mark_rows_processed(rows):
    for row in rows:
        row_id = row.get("Id")
        entity = TableEntity(partition_key="csv", row_key=row_id)
        entity["ProcessedAt"] = str(os.times())
        table_client.create_entity(entity)
