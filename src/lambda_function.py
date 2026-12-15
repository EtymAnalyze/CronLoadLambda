import json
import os
import time
from typing import List, Dict, Any

import boto3


# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
S3_BUCKET = "english-dictionaries"
S3_KEY = "words_alpha.txt"          # txt file with one key per line
DYNAMO_TABLE = "merriam-webster-etymologies"
SSM_PARAM_NAME = "/etymanalyze/load-progress"   # stores batch index

SQS_QUEUE_URL = "https://sqs.us-west-2.amazonaws.com/994969863268/FetchEtymologyQueue"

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
    try:
        resp = ssm.get_parameter(Name=SSM_PARAM_NAME)
        return int(resp["Parameter"]["Value"])
    except ssm.exceptions.ParameterNotFound:
        return 0


def save_last_batch_index(index: int) -> None:
    ssm.put_parameter(
        Name=SSM_PARAM_NAME,
        Value=str(index),
        Type="String",
        Overwrite=True,
    )


def batch_get_with_retry(keys: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """BatchGetItem with retry on UnprocessedKeys. Returns found items only."""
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

        request_items = unprocessed
        time.sleep(2 ** attempt)

    raise RuntimeError(
        f"BatchGetItem still had unprocessed keys after {MAX_RETRIES} retries"
    )


def key_tuple(item: Dict[str, Any]) -> tuple:
    """Extract a comparable tuple of the primary key from an item."""
    if SORT_KEY_NAME:
        return (item[PARTITION_KEY_NAME], item[SORT_KEY_NAME])
    return (item[PARTITION_KEY_NAME],)


def send_missing_keys_to_sqs(missing_keys: List[Dict[str, Any]]) -> None:
    """Send missing keys to SQS in batches of 10 (SQS hard limit)."""
    sqs = boto3.client("sqs", region_name="us-west-2")
    for i in range(0, len(missing_keys), 10):
        chunk = missing_keys[i : i + 10]
        entries = [
            {
                "Id": str(idx),
                "MessageBody": json.dumps(k),
            }
            for idx, k in enumerate(chunk)
        ]
        sqs.send_message_batch(QueueUrl=SQS_QUEUE_URL, Entries=entries)


def lambda_handler(event, context):
    keys = load_keys_from_s3()
    total_keys = len(keys)
    print(f"Loaded {total_keys} keys")
    total_batches = (total_keys + BATCH_SIZE - 1) // BATCH_SIZE

    start_batch = get_last_batch_index()
    print(f"Starting batch processing from index {start_batch} of {total_batches} total batches.")
    if start_batch >= total_batches:
        print(f"All {total_batches} batches already processed. Nothing to do.")
        return {"status": "complete"}

    end_batch = min(start_batch + BATCHES_PER_RUN, total_batches)
    print(
        f"Processing batches {start_batch}..{end_batch - 1} "
        f"of {total_batches}"
    )

    total_missing = 0
    for batch_idx in range(start_batch, end_batch):
        start = batch_idx * BATCH_SIZE
        end = min(start + BATCH_SIZE, total_keys)
        batch_keys = keys[start:end]

        found_items = batch_get_with_retry(batch_keys)
        found_set: Set[tuple] = {key_tuple(it) for it in found_items}

        missing = [k for k in batch_keys if key_tuple(k) not in found_set]

        if missing:
            send_missing_keys_to_sqs(missing)
            total_missing += len(missing)

        # Advance checkpoint only after the batch fully succeeded
        save_last_batch_index(batch_idx + 1)

    return {
        "status": "ok",
        "batches_processed": end_batch - start_batch,
        "missing_keys_sent": total_missing,
        "next_batch_index": end_batch,
        "total_batches": total_batches,
    }