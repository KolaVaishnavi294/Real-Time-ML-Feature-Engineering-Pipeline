import time
import json
import random
import threading
from datetime import datetime, timedelta
from kafka import KafkaProducer
import os
from http.server import BaseHTTPRequestHandler, HTTPServer
import sys

KAFKA_BROKERS = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
SPEED_FACTOR = 60  # 1 real minute = 1 sim hour
START_TIME = datetime.utcnow()

# Print stdout immediately
sys.stdout.reconfigure(line_buffering=True)
print("Starting Data Producer...", flush=True)

# Try connecting to Kafka with retries
producer = None
for i in range(30):
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BROKERS.split(','),
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None
        )
        print("Connected to Kafka.")
        break
    except Exception as e:
        print(f"Waiting for Kafka... ({e})")
        time.sleep(2)

if not producer:
    print("Failed to connect to Kafka.")
    exit(1)

USERS = [f"user_{i}" for i in range(1, 101)]
CONTENT = [f"content_{i}" for i in range(1, 51)]
EventTypes = ['view', 'click', 'like', 'share']
Categories = ['sci-fi', 'comedy', 'drama', 'action', 'documentary']

def start_health_server():
    class HealthHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == '/health':
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b"OK")
            else:
                self.send_response(404)
                self.end_headers()
        def log_message(self, format, *args):
            pass # suppress logging
    
    server = HTTPServer(('0.0.0.0', 8080), HealthHandler)
    server.serve_forever()

threading.Thread(target=start_health_server, daemon=True).start()

def get_sim_time():
    elapsed_real = (datetime.utcnow() - START_TIME).total_seconds()
    return START_TIME + timedelta(seconds=elapsed_real * SPEED_FACTOR)

print("Publishing content metadata...")
for c in CONTENT:
    metadata = {
        "content_id": c,
        "category": random.choice(Categories),
        "creator_id": f"creator_{random.randint(1, 10)}",
        "publish_timestamp": (START_TIME - timedelta(days=random.randint(1, 30))).replace(microsecond=0).isoformat() + "Z"
    }
    producer.send('content-metadata', key=c, value=metadata)
producer.flush()

print("Simulating user events...")
while True:
    sim_now = get_sim_time()
    
    # 5% late events
    is_late = random.random() < 0.05
    if is_late:
        # timestamp between 35 and 90 seconds in the past
        delay_sec = random.randint(35, 90)
        event_time = sim_now - timedelta(seconds=delay_sec)
    else:
        event_time = sim_now

    event = {
        "user_id": random.choice(USERS),
        "content_id": random.choice(CONTENT),
        "event_type": random.choices(EventTypes, weights=[70, 20, 5, 5])[0],
        "dwell_time_ms": random.randint(1000, 60000),
        "timestamp": event_time.replace(microsecond=0).isoformat() + "Z"
    }
    producer.send('user-events', value=event)
    
    time.sleep(0.05) # ~20 msgs per real-second
