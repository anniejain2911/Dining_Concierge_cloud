import boto3
import requests
import json
from requests.auth import HTTPBasicAuth


REGION = "us-west-2"
DYNAMO_TABLE = "yelp-restaurants"

OPENSEARCH_ENDPOINT = "https://search-dining-demo-hk57slc4jjjxutqpgprdeo6qh4.aos.us-west-2.on.aws"
INDEX_NAME = "restaurants"

USERNAME = "annjain"  
PASSWORD = "Onerepublic@2911"  


dynamodb = boto3.resource("dynamodb", region_name=REGION)
table = dynamodb.Table(DYNAMO_TABLE)



def scan_dynamodb():
    """Scan the entire DynamoDB table and yield items."""
    response = table.scan()
    data = response["Items"]

    while "LastEvaluatedKey" in response:
        response = table.scan(ExclusiveStartKey=response["LastEvaluatedKey"])
        data.extend(response["Items"])

    return data


def upload_to_opensearch(items):
    """Upload items (RestaurantID + Cuisine) to OpenSearch."""
    bulk_data = ""
    for item in items:
        if "business_id" not in item or "cuisine" not in item:
            continue

        bulk_data += json.dumps({"index": {"_index": INDEX_NAME}}) + "\n"
        bulk_data += json.dumps({
            "RestaurantID": item["business_id"],
            "Cuisine": item["cuisine"]
        }) + "\n"

    url = f"{OPENSEARCH_ENDPOINT}/_bulk"
    headers = {"Content-Type": "application/json"}

    response = requests.post(
        url,
        auth=HTTPBasicAuth(USERNAME, PASSWORD),
        headers=headers,
        data=bulk_data
    )

    if response.status_code in (200, 201):
        print("✅ Bulk upload completed successfully!")
    else:
        print(f"⚠️ Upload failed: {response.status_code} → {response.text}")



if __name__ == "__main__":
    print("📦 Scanning DynamoDB table...")
    items = scan_dynamodb()
    print(f"✅ Retrieved {len(items)} items from DynamoDB")

    print("🚀 Uploading to OpenSearch...")
    upload_to_opensearch(items)

