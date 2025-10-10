import requests
import boto3
import time
from decimal import Decimal


API_KEY = ""
ENDPOINT = "https://api.yelp.com/v3/businesses/search"
HEADERS = {"Authorization": f"Bearer {API_KEY}"}


CUISINES = ["Chinese", "Italian", "Mexican", "Indian", "Japanese"]


dynamodb = boto3.resource("dynamodb", region_name="us-west-2")
table = dynamodb.Table("yelp-restaurants")



def store_restaurants(businesses, cuisine):
    for biz in businesses:
        try:
            item = {
                "business_id": biz.get("id"),  
                "name": biz.get("name"),
                "address": ", ".join(biz["location"].get("display_address", [])),
                "coordinates": {
                    "latitude": Decimal(str(biz["coordinates"]["latitude"])) if "coordinates" in biz else Decimal("0"),
                    "longitude": Decimal(str(biz["coordinates"]["longitude"])) if "coordinates" in biz else Decimal("0"),
                },
                "number_of_reviews": biz.get("review_count", 0),
                "rating": Decimal(str(biz.get("rating", 0))),
                "zip_code": biz["location"].get("zip_code", "00000"),
                "cuisine": cuisine,
                "insertedAtTimestamp": str(int(time.time()))
            }

          
            if not item["business_id"]:
                print(f"⚠️ Skipping: missing business_id for {biz.get('name')}")
                continue

            table.put_item(Item=item)
            print(f"✅ Stored: {item['name']} ({cuisine})")

        except Exception as e:
            print(f"⚠️ Error storing {biz.get('name', 'Unknown')}: {e}")



def fetch_and_store(cuisine):
    offset = 0
    limit = 50
    total_to_fetch = 200 

    while offset < total_to_fetch:
        params = {
            "term": f"{cuisine} restaurants",
            "location": "Manhattan, NY",
            "limit": limit,
            "offset": offset
        }

        r = requests.get(ENDPOINT, headers=HEADERS, params=params)
        if r.status_code != 200:
            print(f"⚠️ Yelp API error: {r.status_code} {r.text}")
            break

        data = r.json()
        businesses = data.get("businesses", [])

        if not businesses:
            print(f"⚠️ No more results for {cuisine}")
            break

        store_restaurants(businesses, cuisine)

        offset += limit
        time.sleep(1)  


if __name__ == "__main__":
    for c in CUISINES:
        print(f"\n🍽 Fetching {c} restaurants...")
        fetch_and_store(c)


