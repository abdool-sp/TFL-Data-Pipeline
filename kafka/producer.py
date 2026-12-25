from kafka import KafkaProducer
import time, json
from datetime import datetime
import logging
import sys
from pathlib import Path

sys.path.append(".")
from ingestion.kafka_ingestion import get_arrivals, get_disruptions_for_line

topic1 = "arrival"
topic2 = "disruption"
POLL_INTERVAL_SECONDS = 30

path = Path(__file__).resolve().parent / "line_stop.json"
with open(path, "r") as f:
    line_json = json.load(f)

line_ids = []
naptan_idx = []
for key, values in line_json.items():
    for key, values in line_json[key].items():
        line_ids.append(key)
        naptan_idx.extend(values)

producer = KafkaProducer(
    bootstrap_servers = '127.0.0.1:9092',
    key_serializer=lambda k: k.encode('utf-8'),
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)



while True:
    arrival_count = 0
    disruption_count = 0
    for naptan_id in naptan_idx:
        data = get_arrivals(naptan_id)
        if data:
            producer.send(topic1, key=naptan_id, value=data)
            arrival_count += len(data)
    for line_id in line_ids:
        data = get_disruptions_for_line(line_id)
        if data is not None:
            producer.send(topic2, key=line_id, value=data)
            disruption_count += len(data)
    print(f"{datetime.now():%H:%M:%S} Sent {arrival_count} arrivals and {disruption_count} disruptions")
    time.sleep(POLL_INTERVAL_SECONDS)
