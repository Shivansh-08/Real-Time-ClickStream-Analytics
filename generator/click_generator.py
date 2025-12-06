# generator/click_generator.py
import json
import random
import time
import uuid
from datetime import datetime
import argparse
from kafka import KafkaProducer
from kafka.errors import KafkaError
import os

EVENT_TYPES = ["page_view", "add_to_cart", "purchase", "search"]
PAGES = ["home", "category", "product", "cart", "checkout"]
PRODUCT_IDS = [f"prod_{i:03d}" for i in range(1, 51)]
USERS = [f"user_{i:04d}" for i in range(1, 501)]

def gen_event():
    user_id = random.choice(USERS)
    session_id = str(uuid.uuid4())
    event_type = random.choices(EVENT_TYPES, weights=[0.7, 0.15, 0.05, 0.1])[0]
    page = random.choice(PAGES)
    product_id = random.choice(PRODUCT_IDS) if page == "product" or event_type in ("add_to_cart", "purchase") else None
    price = round(random.uniform(5.0, 500.0), 2) if product_id else None
    timestamp = datetime.utcnow().isoformat() + "Z"

    return {
        "user_id": user_id,
        "session_id": session_id,
        "event_type": event_type,
        "page": page,
        "product_id": product_id,
        "price": price,
        "timestamp": timestamp
    }

def stream_events(kafka_bootstrap_servers, topic, rate=10, burst=1):
    """
    Publish clickstream events to Kafka topic.
    kafka_bootstrap_servers: Kafka broker address (e.g., "localhost:9092")
    topic: Kafka topic name (e.g., "clicks")
    rate: average events per second
    burst: number of events per send
    """
    print(f"[generator] Connecting to Kafka at {kafka_bootstrap_servers} ...")
    producer = None
    
    # Retry connection
    max_retries = 10
    retry_count = 0
    while producer is None and retry_count < max_retries:
        try:
            producer = KafkaProducer(
                bootstrap_servers=kafka_bootstrap_servers.split(','),
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                acks='all',  # Wait for all replicas
                retries=3
            )
            print(f"[generator] Connected to Kafka. Publishing to topic '{topic}'...")
        except Exception as e:
            retry_count += 1
            print(f"[generator] Kafka connection failed (attempt {retry_count}/{max_retries}), retrying in 2s: {e}")
            time.sleep(2)
    
    if producer is None:
        raise ConnectionError(f"Failed to connect to Kafka after {max_retries} attempts")
    
    try:
        event_count = 0
        while True:
            for _ in range(burst):
                ev = gen_event()
                try:
                    future = producer.send(topic, value=ev)
                    # Optional: wait for send confirmation (can be removed for higher throughput)
                    # future.get(timeout=1)
                    event_count += 1
                    if event_count % 100 == 0:
                        print(f"[generator] Published {event_count} events to {topic}")
                except KafkaError as e:
                    print(f"[generator] Error sending event: {e}")
            
            # Vary sleep to simulate burstiness
            sleep_time = max(0.01, random.expovariate(rate))
            time.sleep(sleep_time)
    except KeyboardInterrupt:
        print("[generator] Stopped by user.")
    finally:
        if producer:
            producer.flush()
            producer.close()
            print("[generator] Producer closed.")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Clickstream event generator (Kafka).")
    parser.add_argument(
        "--bootstrap-servers",
        default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        help="Kafka bootstrap servers (comma-separated)"
    )
    parser.add_argument(
        "--topic",
        default=os.environ.get("KAFKA_TOPIC", "clicks"),
        help="Kafka topic name"
    )
    parser.add_argument("--rate", type=float, default=5.0, help="Average events per second")
    parser.add_argument("--burst", type=int, default=1, help="Events sent per write")
    args = parser.parse_args()
    stream_events(args.bootstrap_servers, args.topic, rate=args.rate, burst=args.burst)
