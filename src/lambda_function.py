import json
import os
import time
from typing import List, Dict, Any, Set

import boto3


# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
S3_BUCKET = "english-dictionaries"
S3_KEY = "words_alpha.txt"          # txt file with one key per line
DYNAMO_TABLE = "merriam-webster-etymologies"
SSM_PARAM_NAME = "/etymanalyze/load-progress"   # stores batch index

SQS_QUEUE_URL = "https://sqs.us-west-2.amazonaws.com/994969863268/FetchEtymologyQueue"

# Primary key attribute names — adjust to match your table schema
PARTITION_KEY_NAME = "word"
SORT_KEY_NAME = None   # set to None if your table has no sort key

BATCH_SIZE = 100       # DynamoDB BatchGetItem hard limit
MAX_RETRIES = 5        # retries for UnprocessedKeys / throttling
# ---------------------------------------------------------------------------

s3 = boto3.client("s3")
dynamodb = boto3.resource("dynamodb")
ssm = boto3.client("ssm")
table = dynamodb.Table(DYNAMO_TABLE)


def load_keys_from_s3(last_line_read: int) -> List[Dict[str, Any]]:
    """Download the txt file and parse it into a key list."""
    obj = s3.get_object(Bucket=S3_BUCKET, Key=S3_KEY)
    body = obj["Body"].read().decode("utf-8")

    by_line = body.splitlines()

    keys = []

    # skip lines before last_line_read
    # then load the next BATCH_SIZE lines

    end = min(last_line_read + BATCH_SIZE, len(by_line))

    for idx in range(last_line_read, end):
        word = by_line[idx].strip()
        if not word:
            continue
        keys.append({PARTITION_KEY_NAME: word})
    return keys

def get_last_line_index() -> int:
    try:
        resp = ssm.get_parameter(Name=SSM_PARAM_NAME)
        return int(resp["Parameter"]["Value"])
    except ssm.exceptions.ParameterNotFound:
        return 0


def save_last_line_index(index: int) -> None:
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
                "MessageBody": k[PARTITION_KEY_NAME],
            }
            for idx, k in enumerate(chunk)
        ]
        sqs.send_message_batch(QueueUrl=SQS_QUEUE_URL, Entries=entries)


def lambda_handler(event, context):
    # SSM now stores the line index, not the batch index
    start_line = get_last_line_index()

    print(f"Starting load from line index: {start_line}")

    keys = load_keys_from_s3(start_line)
    print(f"Loaded {len(keys)} keys starting at line {start_line}")

    if not keys:
        print("No more keys to process. Done.")
        return {"status": "complete"}

    found_items = batch_get_with_retry(keys)
    found_set: Set[tuple] = {key_tuple(it) for it in found_items}

    missing = [k for k in keys if key_tuple(k) not in found_set]
    if missing:
        send_missing_keys_to_sqs(missing)

    # Advance checkpoint by the number of lines consumed.
    # Use len(keys) only if there are no blank lines; otherwise track line count.
    next_line = start_line + BATCH_SIZE
    save_last_line_index(next_line)

    return {
        "status": "ok",
        "keys_loaded": len(keys),
        "missing_keys_sent": len(missing),
        "next_line_index": next_line,
    }