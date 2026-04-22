# ~/real-time-pipeline/producer/producer.py

from kafka import KafkaProducer
import json
import time
import random
from datetime import datetime

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

pages = ["home", "product", "cart", "checkout"]
locations = ["India", "USA", "UK"]
devices = ["mobile", "desktop", "tablet"]

def generate_event():
    return {
        "user_id": random.randint(1, 100),
        "page": random.choice(pages),
        "time_spent": random.randint(1, 300),  # seconds
        "location": random.choice(locations),
        "device": random.choice(devices),
        "timestamp": datetime.now().isoformat()
    }

while True:
    event = generate_event()
    producer.send("user_activity", event)
    print("Sent:", event)
    time.sleep(1)
