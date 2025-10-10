import os
import json
import logging
from typing import List, Dict, Any

import boto3
import requests
from requests_aws4auth import AWS4Auth


logger = logging.getLogger()
logger.setLevel(logging.INFO)


AWS_REGION             = os.getenv("AWS_REGION", "us-west-2")

QUEUE_URL              = os.getenv("QUEUE_URL")  
SQS_MAX_MESSAGES       = int(os.getenv("SQS_MAX_MESSAGES", "10"))
SQS_WAIT_SECONDS       = int(os.getenv("SQS_WAIT_SECONDS", "10"))
SQS_VISIBILITY_TIMEOUT = int(os.getenv("SQS_VISIBILITY_TIMEOUT", "45"))


ES_HOST                = os.getenv("ES_HOST")             
ES_INDEX               = os.getenv("ES_INDEX", "restaurants")
ES_CUISINE_FIELD       = os.getenv("ES_CUISINE_FIELD", "Cuisine")   
ES_ID_FIELD            = os.getenv("ES_ID_FIELD", "RestaurantID")     
ES_SERVICE             = os.getenv("ES_SERVICE", "es")               
ES_AUTH_MODE           = os.getenv("ES_AUTH_MODE", "iam").lower()    
ES_USERNAME            = os.getenv("ES_USERNAME")                     
ES_PASSWORD            = os.getenv("ES_PASSWORD")

DDB_TABLE              = os.getenv("DDB_TABLE", "yelp-restaurants")
DDB_PK                 = os.getenv("DDB_PK", "RestaurantID")          

SES_FROM               = os.getenv("SES_FROM")                        
SES_REPLY_TO           = os.getenv("SES_REPLY_TO", "")                 

NUM_RECOMMENDATIONS    = int(os.getenv("NUM_RECOMMENDATIONS", "3"))


_session = boto3.Session(region_name=AWS_REGION)
sqs = _session.client("sqs")
ddb = _session.client("dynamodb")
ses = _session.client("sesv2")  

_creds = _session.get_credentials()
_awsauth = AWS4Auth(
    _creds.access_key,
    _creds.secret_key,
    AWS_REGION,
    ES_SERVICE,
    session_token=_creds.token
)


def _require_config() -> List[str]:
    missing = []
    for k, v in {
        "QUEUE_URL": QUEUE_URL,
        "ES_HOST": ES_HOST,
        "ES_INDEX": ES_INDEX,
        "SES_FROM": SES_FROM,
    }.items():
        if not v:
            missing.append(k)
    return missing

def _ok(msg: str) -> Dict[str, Any]:
    return {"statusCode": 200, "body": msg}

def _err(msg: str) -> Dict[str, Any]:
    return {"statusCode": 500, "body": msg}

def _receive_batch() -> List[Dict[str, Any]]:
    """Receive up to SQS_MAX_MESSAGES once (no infinite loop). Includes ApproximateReceiveCount for logging."""
    resp = sqs.receive_message(
        QueueUrl=QUEUE_URL,
        MaxNumberOfMessages=SQS_MAX_MESSAGES,
        WaitTimeSeconds=SQS_WAIT_SECONDS,
        VisibilityTimeout=SQS_VISIBILITY_TIMEOUT,
        AttributeNames=["ApproximateReceiveCount"],
    )
    return resp.get("Messages", [])

def _delete_message(receipt_handle: str) -> None:
    sqs.delete_message(QueueUrl=QUEUE_URL, ReceiptHandle=receipt_handle)

def _es_headers() -> Dict[str, str]:
    return {"Content-Type": "application/json"}

def _es_auth():
    if ES_AUTH_MODE == "basic" and ES_USERNAME and ES_PASSWORD:
        return (ES_USERNAME, ES_PASSWORD) 
    return _awsauth  

def _search_random_ids(es_search_url: str, cuisine: str, size: int) -> List[str]:
    """
    Query OpenSearch for random docs of a given cuisine using function_score + random_score.
    Tries keyword/term/match to handle different mappings.
    """
    query = {
        "size": max(size, 1),
        "query": {
            "function_score": {
                "query": {
                    "bool": {
                        "should": [
                            {"term": {f"{ES_CUISINE_FIELD}.keyword": cuisine}},
                            {"term": {ES_CUISINE_FIELD: cuisine}},
                            {"match": {ES_CUISINE_FIELD: cuisine}}
                        ],
                        "minimum_should_match": 1
                    }
                },
                "random_score": {},
                "boost_mode": "replace"
            }
        },
        "_source": [ES_ID_FIELD, ES_CUISINE_FIELD]
    }

    r = requests.post(
        es_search_url,
        auth=_es_auth(),
        headers=_es_headers(),
        data=json.dumps(query),
        timeout=10
    )
    if r.status_code != 200:
        raise RuntimeError(f"OpenSearch query failed: {r.status_code} {r.text}")

    hits = (r.json().get("hits", {}) or {}).get("hits", []) or []
    ids: List[str] = []
    for h in hits[:size]:
        src = h.get("_source", {}) or {}
        rid = src.get(ES_ID_FIELD)
        if rid is not None:
            ids.append(str(rid))
    return ids

def _get_ddb_items(ids: List[str]) -> List[Dict[str, Any]]:
    """Fetch items by String PK from DynamoDB (low-level client for compatibility)."""
    out: List[Dict[str, Any]] = []
    for rid in ids:
        resp = ddb.get_item(
            TableName=DDB_TABLE,
            Key={DDB_PK: {"S": str(rid)}}
        )
        if "Item" in resp:
            out.append(resp["Item"])
    return out

def _email_text(payload: Dict[str, Any], infos: List[Dict[str, Any]]) -> str:
    cuisine  = payload.get("cuisine", "?")
    num_ppl  = payload.get("num_ppl", "?")
    date     = payload.get("date", "?")
    time     = payload.get("time", "?")

    lines = [
        "Hello!",
        f"Here are {NUM_RECOMMENDATIONS} {cuisine} restaurant suggestion(s) for {num_ppl} people, {date} at {time}:",
        ""
    ]
    for i, item in enumerate(infos, 1):
        name = (item.get("name") or {}).get("S", "(unknown)")
        addr = (item.get("address") or {}).get("S", "-")
        rating = (item.get("rating") or {}).get("N", "")
        lines.append(f"{i}. {name} — {addr}{' • Rating: ' + rating if rating else ''}")
    lines.append("\nBon appétit!\n— Dining Concierge")
    return "\n".join(lines)

def _send_email(to_addr: str, subject: str, text_body: str) -> None:
    kwargs = {
        "FromEmailAddress": SES_FROM,
        "Destination": {"ToAddresses": [to_addr]},
        "Content": {
            "Simple": {
                "Subject": {"Data": subject, "Charset": "UTF-8"},
                "Body": {"Text": {"Data": text_body, "Charset": "UTF-8"}}
            }
        }
    }
    if SES_REPLY_TO:
        kwargs["ReplyToAddresses"] = [SES_REPLY_TO]

    ses.send_email(**kwargs)


def lambda_handler(event, context):
    missing = _require_config()
    if missing:
        msg = f"Missing required env/config: {', '.join(missing)}"
        logger.error(msg)
        return _err(msg)

    es_search_url = f"{ES_HOST.rstrip('/')}/{ES_INDEX}/_search"

    messages = _receive_batch()
    if not messages:
        logger.info("No messages found.")
        return _ok("No messages found.")

    processed = 0

    for m in messages:
        receipt_handle = m.get("ReceiptHandle")
        receipt_count  = (m.get("Attributes") or {}).get("ApproximateReceiveCount", "1")
        body_raw       = m.get("Body", "{}")

        try:
            payload = json.loads(body_raw)
            if isinstance(payload, dict) and "Message" in payload and isinstance(payload["Message"], str):
                payload = json.loads(payload["Message"])

            email   = (payload.get("email") or "").strip()
            cuisine = (payload.get("cuisine") or "").strip()
            if not email or not cuisine:
                raise ValueError("Missing required fields: 'email' or 'cuisine'")

            ids = _search_random_ids(es_search_url, cuisine, NUM_RECOMMENDATIONS)
            if not ids:
                raise RuntimeError(f"No restaurants found for cuisine='{cuisine}'")

            infos = _get_ddb_items(ids)
            if not infos:
                raise RuntimeError(f"DynamoDB returned no items for IDs={ids}")

            text = _email_text(payload, infos)
            _send_email(email, f"Restaurant Recommendation – {cuisine}", text)

            if receipt_handle:
                _delete_message(receipt_handle)
            processed += 1

            logger.info(
                "✔ Sent suggestions to %s for %s | receiveCount=%s | ids=%s",
                email, cuisine, receipt_count, ids
            )

        except Exception as e:
            logger.error(
                "Error processing SQS message: %s | requestId=%s | receiveCount=%s | body=%s",
                str(e), getattr(context, "aws_request_id", "n/a"), receipt_count, body_raw,
                exc_info=True
            )

    return _ok(f"Processed {processed}/{len(messages)} message(s).")

