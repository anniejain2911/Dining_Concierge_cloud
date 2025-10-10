import boto3
import json
import requests
from requests_aws4auth import AWS4Auth

region = 'us-west-2'
service = 'es'  
dynamodb_table = 'yelp-restaurants'
opensearch_endpoint = 'https://search-dining-demo-hk57slc4jjjxutqpgprdeo6qh4.aos.us-west-2.on.aws/_bulk'  # Replace this with your domain endpoint

session = boto3.Session()
credentials = session.get_credentials()
aws_auth = AWS4Auth(credentials.access_key, credentials.secret_key, region, service, session_token=credentials.token)

dynamodb = boto3.resource('dynamodb', region_name=region)
table = dynamodb.Table(dynamodb_table)

response = table.scan()
data = response['Items']

bulk_data = ""
for item in data:
    doc = {
        "RestaurantID": item['business_id'],
        "Cuisine": item['cuisine']
    }
    action = {"index": {"_index": "restaurants"}}
    bulk_data += json.dumps(action) + "\n" + json.dumps(doc) + "\n"

headers = {"Content-Type": "application/x-ndjson"}

response = requests.post(opensearch_endpoint, auth=aws_auth, headers=headers, data=bulk_data)

print("Status Code:", response.status_code)
print("Response:", response.text)

