import os
from pathlib import Path
import json
import time
import pandas as pd
from kafka import KafkaProducer

ROOT = Path(__file__).resolve().parents[1]
FILE_PATH = os.getenv("DARWIN_CSV", str(ROOT / "data" / "darwin_next_stop_dataset_clean.csv"))

features = [
    "current_arr_delay_min",
    "current_dep_delay_min",
    "planned_travel_time_min",
    "hour_of_day",
    "current_tpl",
    "next_tpl",
    "update_origin"
]

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

df = pd.read_csv(FILE_PATH)

topic = "darwin-input"

print("Sending data to Kafka...")

Max_Rows = 5000

for i, row in df.iterrows():
    if i >= Max_Rows:
        break

    message = {col: row[col] for col in features}

    producer.send(topic, value=message)

    if i % 1000 == 0:
        print(f"Sent {i} messages")

    time.sleep(0.03)  # control speed

producer.flush()
producer.close()

print("Done.")