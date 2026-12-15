import json
import os
import time
from typing import List, Dict, Any, Optional

import boto3
from botocore.exceptions import ClientError

# ---------------------------------------------------------------------------
# Placeholders — replace these
# ---------------------------------------------------------------------------
S3_BUCKET = "english-dictionaries"
S3_KEY = "words_alpha.txt"          # txt file with one key per line
DYNAMO_TABLE = "merriam-webster-etymologies"
SSM_PARAM_NAME = "/etymanalyze/load-progress"   # stores batch index

# How many BatchGetItem calls (batches of 100 keys) to process per day.
# Tune this to respect your external rate limit.
BATCHES_PER_RUN = int(os.environ.get("BATCHES_PER_RUN", "2"))

# Primary key attribute names — adjust to match your table schema
PARTITION_KEY_NAME = "pk"
SORT_KEY_NAME = None   # set to None if your table has no sort key

BATCH_SIZE = 100       # DynamoDB BatchGetItem hard limit
MAX_RETRIES = 5        # retries for UnprocessedKeys / throttling
# ---------------------------------------------------------------------------

s3 = boto3.client("s3")
dynamodb = boto3.resource("dynamodb")
ssm = boto3.client("ssm")
table = dynamodb.Table(DYNAMO_TABLE)


def load_keys_from_s3() -> List[Dict[str, Any]]:
    """Download the txt file and parse it into key dicts."""
    obj = s3.get_object(Bucket=S3_BUCKET, Key=S3_KEY)
    body = obj["Body"].read().decode("utf-8")

    keys = []
    for line in body.splitlines():
        line = line.strip()
        if not line:
            continue
        keys.append({PARTITION_KEY_NAME: line})
    return keys


def get_last_batch_index() -> int:
    """Read the saved progress from SSM. Returns 0 if not set."""
    try:
        resp = ssm.get_parameter(Name=SSM_PARAM_NAME)
        return int(resp["Parameter"]["Value"])
    except ssm.exceptions.ParameterNotFound:
        return 0


def save_last_batch_index(index: int) -> None:
    """Persist progress to SSM."""
    ssm.put_parameter(
        Name=SSM_PARAM_NAME,
        Value=str(index),
        Type="String",
        Overwrite=True,
    )


def filter_fn(item: Dict[str, Any]) -> bool:
    """
    Implement your filter here.
    Return True to keep the item (i.e. send its key to SQS), False to drop it.
    """
    raise NotImplementedError("Implement your filter here")


def send_to_sqs(item: Dict[str, Any]) -> None:
    """
    Placeholder: send the item's key (or whatever you need) to SQS.
    """
    raise NotImplementedError("Implement SQS send here")


def batch_get_with_retry(keys: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    Call BatchGetItem, handling UnprocessedKeys with exponential backoff.
    Returns the list of retrieved items (items that don't exist are simply absent).
    """
    request_items = {
        DYNAMO_TABLE: {
            "Keys": keys,
            "ConsistentRead": False,
        }
    }
    collected: List[Dict[str, Any]] = []

    for attempt in range(MAX_RETRIES):
        resp = dynamodb.batch_get_item(RequestItems=request_items)
        collected.extend(resp.get("Responses", {}).get(DYNAMO_TABLE, []))

        unprocessed = resp.get("UnprocessedKeys", {})
        if not unprocessed or not unprocessed.get(DYNAMO_TABLE, {}).get("Keys"):
            return collected

        # Retry the unprocessed keys after backoff
        request_items = unprocessed
        time.sleep(2 ** attempt)

    raise RuntimeError(
        f"BatchGetItem still had unprocessed keys after {MAX_RETRIES} retries"
    )


def lambda_handler(event, context):
    keys = load_keys_from_s3()
    total_keys = len(keys)
    total_batches = (total_keys + BATCH_SIZE - 1) // BATCH_SIZE

    start_batch = get_last_batch_index()
    if start_batch >= total_batches:
        print(f"All {total_batches} batches already processed. Nothing to do.")
        return {"status": "complete"}

    end_batch = min(start_batch + BATCHES_PER_RUN, total_batches)
    print(
        f"Processing batches {start_batch}..{end_batch - 1} "
        f"of {total_batches} (keys {start_batch * BATCH_SIZE}.."
        f"{end_batch * BATCH_SIZE - 1})"
    )

    processed = 0
    for batch_idx in range(start_batch, end_batch):
        start = batch_idx * BATCH_SIZE
        end = min(start + BATCH_SIZE, total_keys)
        batch_keys = keys[start:end]

        items = batch_get_with_retry(batch_keys)
        for item in items:
            if filter_fn(item):
                send_to_sqs(item)
                processed += 1

        # Save progress after each successful batch so a mid-run failure
        # doesn't force us to redo completed batches.
        save_last_batch_index(batch_idx + 1)

    return {
        "status": "ok",
        "batches_processed": end_batch - start_batch,
        "items_matched": processed,
        "next_batch_index": end_batch,
        "total_batches": total_batches,
    }