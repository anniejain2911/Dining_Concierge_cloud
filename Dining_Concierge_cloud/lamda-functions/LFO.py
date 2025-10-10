import json
import boto3


lex_client = boto3.client("lexv2-runtime")


BOT_ID = "KWAXFF6WQZ"
BOT_ALIAS_ID = "TSTALIASID"
LOCALE_ID = "en_US"

def lambda_handler(event, context):
    print("Incoming event:", event)

    try:
       
        body = json.loads(event.get("body", "{}"))

        if "message" in body:
            input_text = body["message"]
        elif "messages" in body and body["messages"]:
            input_text = body["messages"][0]["unstructured"]["text"]
        else:
            return {
                "statusCode": 400,
                "body": json.dumps({"error": "No message provided"})
            }

        response = lex_client.recognize_text(
            botId=BOT_ID,
            botAliasId=BOT_ALIAS_ID,
            localeId=LOCALE_ID,
            sessionId="user123",
            text=input_text
        )

        print("Lex response:", response)

        messages = response.get("messages", [])
        reply = messages[0]["content"] if messages else "Sorry, I didn’t get that."

        return {
            "statusCode": 200,
            "headers": {
                "Access-Control-Allow-Origin": "*",
                "Access-Control-Allow-Credentials": True,
                "Access-Control-Allow-Headers": "Content-Type",
                "Access-Control-Allow-Methods": "OPTIONS,POST,GET"
            },
            "body": json.dumps({
                "messages": [
                    {
                        "type": "unstructured",
                        "unstructured": {
                            "id": "1",
                            "text": reply,
                            "timestamp": "10-13-2023"
                        }
                    }
                ]
            })
        }

    except Exception as e:
        print("Error:", str(e))
        return {
            "statusCode": 500,
            "body": json.dumps({"error": str(e)})
        }