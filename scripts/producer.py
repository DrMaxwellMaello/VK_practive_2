import heapq
import json
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer

BOOTSTRAP = os.getenv("BOOTSTRAP", "redpanda:9092")
N = int(os.getenv("N_EVENTS", "5000"))
RATE = float(os.getenv("RATE", "50"))
TOPIC = "events"
DEVICES = [f"dev-{i:02d}" for i in range(1, 21)]
TYPES = ["temperature", "click", "telemetry"]

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    acks="all",
    retries=10,
    linger_ms=50,
    key_serializer=lambda k: k.encode(),
    value_serializer=lambda v: json.dumps(v).encode(),
)

def make_event():
    now = datetime.now(timezone.utc)
    r = random.random()
    if r < 0.80:
        delay = random.uniform(0, 5)
    elif r < 0.98:
        delay = random.uniform(60, 900)
    else:
        delay = random.uniform(2400, 7200)
    et = now - timedelta(seconds=delay)
    t = random.choice(TYPES)
    return {
        "event_id": str(uuid.uuid4()),
        "device_id": random.choice(DEVICES),
        "event_type": t,
        "value": 1.0 if t == "click" else round(random.gauss(22, 3), 2),
        "event_time": et.strftime("%Y-%m-%dT%H:%M:%SZ"),
    }

heap, seq, sent = [], 0, 0

def push(release_at, ev):
    global seq
    seq += 1
    heapq.heappush(heap, (release_at, seq, ev))

def flush(force=False):
    global sent
    now = time.time()
    while heap and (force or heap[0][0] <= now):
        _, _, ev = heapq.heappop(heap)
        producer.send(TOPIC, key=ev["device_id"], value=ev)
        sent += 1

for i in range(N):
    ev = make_event()
    now = time.time()
    push(now + random.uniform(0, 5), ev)
    if random.random() < 0.05:
        for _ in range(random.randint(1, 2)):
            push(now + random.uniform(1, 60), dict(ev))
    flush()
    time.sleep(1 / RATE)

time.sleep(1)
flush(force=True)
producer.flush()
print(f"DONE unique={N} total_sent={sent} duplicates={sent - N}", flush=True)
