import hashlib
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import boto3
from dotenv import load_dotenv
from kafka import KafkaConsumer

sys.path.append(".")
from snowflake.connection import save_arrivals, save_disruptions

env_path = Path(__file__).resolve().parent.parent / '.env'
load_dotenv(dotenv_path=env_path)

BUCKET_NAME = os.environ["BUCKET_NAME"]
LONDON = ZoneInfo("Europe/London")

s3 = boto3.client(
    's3',
    endpoint_url=os.environ["S3_ENDPOINT_URL"],
    aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
    aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"]
)


def save_json(data, layer, category, file_name):
    key = f"data/{layer}/{category}/{file_name}"
    s3.put_object(Bucket=BUCKET_NAME, Key=key, Body=json.dumps(data, indent=2))


def to_london_time(timestamp):
    if not timestamp:
        return None
    return datetime.fromisoformat(timestamp).astimezone(LONDON).isoformat()


def transform_arrivals(data):
    arrivals = {}
    for arrival in data:
        arrivals[arrival["id"]] = {
            "id": arrival["id"],
            "line_id": arrival.get("lineId"),
            "vehicle_id": arrival.get("vehicleId"),
            "naptan_id": arrival.get("naptanId"),
            "station_name": arrival.get("stationName"),
            "direction": arrival.get("direction"),
            "expected_arrival": to_london_time(arrival.get("expectedArrival")),
            "destination_name": arrival.get("destinationName"),
            "platform_name": arrival.get("platformName"),
            "current_location": arrival.get("currentLocation"),
            "bearing": arrival.get("bearing"),
            "time_to_station": arrival.get("timeToStation"),
            "mode_name": arrival.get("modeName")
        }
    return list(arrivals.values())


def get_disruption_id(line_id, disruption):
    text = f"{line_id}|{disruption.get('type')}|{disruption.get('description')}"
    return hashlib.sha256(text.encode()).hexdigest()


def transform_disruptions(line_id, data):
    disruptions = {}
    for disruption in data:
        disruption_id = get_disruption_id(line_id, disruption)
        disruptions[disruption_id] = {
            "disruption_id": disruption_id,
            "line_id": line_id,
            "category": disruption.get("category"),
            "type": disruption.get("type"),
            "description": disruption.get("description"),
            "is_planned": disruption.get("category") == "PlannedWork",
            "affected_routes": [route.get("name") for route in disruption.get("affectedRoutes", [])],
            "affected_stops": [stop.get("naptanId") for stop in disruption.get("affectedStops", [])],
            "last_updated": to_london_time(disruption.get("lastUpdate"))
        }
    return list(disruptions.values())


def process_arrivals(naptan_id, data):
    file_name = f"snapshot_{datetime.now(timezone.utc):%Y%m%d_%H%M%S_%f}.json"
    save_json(data, "raw", "arrivals", file_name)
    arrivals = transform_arrivals(data)
    save_json(arrivals, "cleaned", "arrivals", file_name)
    save_arrivals(arrivals)
    print(f"{datetime.now():%H:%M:%S} Saved {len(arrivals)} arrivals for stop {naptan_id}")


def process_disruptions(line_id, data):
    file_name = f"snapshot_{line_id}_{datetime.now(timezone.utc):%Y%m%d_%H%M%S_%f}.json"
    save_json(data, "raw", "disruptions", file_name)
    disruptions = transform_disruptions(line_id, data)
    save_json(disruptions, "cleaned", "disruptions", file_name)
    save_disruptions(line_id, disruptions)
    print(f"{datetime.now():%H:%M:%S} Saved {len(disruptions)} disruptions for line {line_id}")


consumer = KafkaConsumer(
    "arrival",
    "disruption",
    bootstrap_servers='127.0.0.1:9092',
    group_id="tfl-consumer",
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    max_poll_records=20,
    key_deserializer=lambda k: k.decode('utf-8') if k else None,
    value_deserializer=lambda v: json.loads(v.decode('utf-8'))
)

last_disruptions = {}

for message in consumer:
    if message.topic == "arrival":
        process_arrivals(message.key, message.value)
    elif message.value != last_disruptions.get(message.key):
        process_disruptions(message.key, message.value)
        last_disruptions[message.key] = message.value
    else:
        print(f"{datetime.now():%H:%M:%S} No change in disruptions for line {message.key}")
    consumer.commit()
