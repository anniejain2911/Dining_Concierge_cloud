import json, re
import boto3
from datetime import datetime, timedelta

sqs = boto3.client('sqs')
QUEUE_URL = 'https://sqs.us-west-2.amazonaws.com/481207240584/message-queue'

NYC_SYNONYMS = ["nyc", "new york", "new york city", "manhattan", "big apple", "ny"]
EMAIL_RE = re.compile(r"[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}", re.I)

def close(session_state, intent_name, message):
    return {
        "sessionState": {
            "dialogAction": {"type": "Close"},
            "intent": {"name": intent_name, "state": "Fulfilled"},
        },
        "messages": [{"contentType": "PlainText", "content": message}],
    }

def elicit_slot(session_state, intent_name, slots, slot_to_elicit, message):
    if slot_to_elicit not in slots:
        return close(session_state, intent_name, "Sorry, I couldn’t understand your request.")
    return {
        "sessionState": {
            "dialogAction": {"type": "ElicitSlot", "slotToElicit": slot_to_elicit},
            "intent": {"name": intent_name, "slots": slots, "state": "InProgress"},
        },
        "messages": [{"contentType": "PlainText", "content": message}],
    }

def slot_val(slots, name):
    s = slots.get(name)
    if not s or not s.get("value"):
        return None
    v = s["value"]
    if v.get("resolvedValues"):
        return v["resolvedValues"][0]
    if v.get("interpretedValue"):
        return v["interpretedValue"]
    return None

def _set_slot(slots, name, value):
    if name in slots and value is not None:
        slots[name] = {"value": {"interpretedValue": value}}

def normalize_date_word(value):
    if not value:
        return None
    today = datetime.today().date()
    w = value.strip().lower()
    if w == "today":    return str(today)
    if w == "tomorrow": return str(today + timedelta(days=1))
    return value


def parse_location(text):
    t = (text or "").lower()
    for k in NYC_SYNONYMS:
        if k in t: return "New York"
    return None

def parse_people(text):
    m = re.search(r"\b(?:for\s*)?(\d{1,2})\s*(?:people|persons|guests)?\b", text or "", re.I)
    if m: return m.group(1)
    words = {"one":1,"two":2,"three":3,"four":4,"five":5,"six":6,"seven":7,"eight":8,"nine":9,"ten":10}
    for w,n in words.items():
        if re.search(rf"\b{w}\b", text or "", re.I): return str(n)
    return None

def parse_time(text):
    t = (text or "").strip().lower()

    if t in ("noon", "12pm", "12 pm"):        return "12:00"
    if t in ("midnight", "12am", "12 am"):    return "00:00"
    m = re.search(r"\b(\d{1,2})(?::(\d{2}))?\s*(am|pm)?\b", t)
    if not m: return None
    hh = int(m.group(1)); mm = int(m.group(2) or 0); ap = (m.group(3) or "").lower()
    if ap == "pm" and hh < 12: hh += 12
    if ap == "am" and hh == 12: hh = 0
    return f"{hh:02d}:{mm:02d}"

def parse_email(text):
    m = EMAIL_RE.search(text or "")
    return m.group(0) if m else None

def valid_time(hhmm):
    if not hhmm or not re.fullmatch(r"\d{2}:\d{2}", hhmm): return False
    hh, mm = map(int, hhmm.split(":"))
    return 0 <= hh <= 23 and 0 <= mm <= 59

def lambda_handler(event, context):
    try:
        session_state = event["sessionState"]
        intent        = session_state["intent"]
        slots         = intent.get("slots", {})
        intent_name   = intent["name"]
        raw_text      = event.get("inputTranscript") or event.get("text") or ""

        if intent_name == "GreetingIntent":
            return close(session_state, intent_name, "Hi there, how can I help?")
        if intent_name == "ThankYouIntent":
            return close(session_state, intent_name, "You're welcome. Have a great day!")

        if intent_name == "DiningSuggestionsIntent":
            location    = slot_val(slots, "location")
            cuisine     = slot_val(slots, "cuisine")
            num_ppl     = slot_val(slots, "num_ppl")
            dining_date = slot_val(slots, "date")
            dining_time = slot_val(slots, "time")
            email       = slot_val(slots, "email")

            if not location:
                loc = parse_location(raw_text);  _set_slot(slots, "location", loc) if loc else None; location = location or loc
            if not num_ppl:
                ppl = parse_people(raw_text);    _set_slot(slots, "num_ppl", ppl) if ppl else None;   num_ppl = num_ppl or ppl
            if not dining_time or dining_time == "10:00": 
                tt = parse_time(raw_text);       _set_slot(slots, "time", tt) if tt else None;        dining_time = dining_time or tt
            if dining_date:
                dining_date = normalize_date_word(dining_date)
            if not email:
                em = parse_email(raw_text);      _set_slot(slots, "email", em) if em else None;       email = email or em

            if not location:
                return elicit_slot(session_state, intent_name, slots, "location",
                    "Great. What city or area are you looking to dine in?")
            if not cuisine:
                return elicit_slot(session_state, intent_name, slots, "cuisine",
                    f"Got it, {location}. What cuisine would you like to try?")
            if not num_ppl:
                return elicit_slot(session_state, intent_name, slots, "num_ppl",
                    "Ok, how many people are in your party?")
            if not dining_date:
                return elicit_slot(session_state, intent_name, slots, "date",
                    "A few more to go. What date?")
            if not dining_time or not valid_time(dining_time) or dining_time == "10:00":
                return elicit_slot(session_state, intent_name, slots, "time",
                    "What time? )")
            if not email or not EMAIL_RE.fullmatch(email.strip()):
                return elicit_slot(session_state, intent_name, slots, "email",
                    "Lastly, what email should I send the suggestions to?")

            resp = sqs.send_message(
                QueueUrl=QUEUE_URL,
                MessageBody=json.dumps({
                    "location": location,
                    "cuisine": cuisine,
                    "date": dining_date,
                    "time": dining_time,
                    "num_ppl": num_ppl,
                    "email": email,
                }),
            )
            print("SQS Response:", resp)
            return close(session_state, intent_name,
                f"You’re all set for {cuisine} in {location} on {dining_date} at {dining_time}. "
                "I’ll email you suggestions shortly!")

        return close(session_state, intent_name, "Sorry, I didn’t quite get that. Could you repeat?")

    except Exception as e:
        print("Lambda error:", str(e))
        return {
            "sessionState": {
                "dialogAction": {"type": "Close"},
                "intent": {"name": "FallbackIntent", "state": "Failed"},
            },
            "messages": [{"contentType": "PlainText", "content": f"Error: {str(e)}"}],
        }


