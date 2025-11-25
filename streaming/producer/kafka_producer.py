import os
import time
import json
from kafka import KafkaProducer
from generator_utils import *

BATCH_SIZE=int(os.environ['BATCH_SIZE'])
KAFKA_TOPIC=os.environ['KAFKA_TOPIC']
KAFKA_BOOTSTRAP_SERVERS=os.environ['KAFKA_BOOTSTRAP_SERVERS']
STREAM_INTERVAL = int(os.environ['STREAM_INTERVAL'])

def json_serializer(obj):
    if isinstance(obj, datetime):
        return obj.isoformat()
    raise TypeError(f"Type {type(obj)} not serializable")

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v , default=json_serializer).encode('utf-8')
)

def produce_batch():
    batch_regions = [generate_region() for _ in range(BATCH_SIZE)]
    batch_nations = [generate_nation(batch_regions) for _ in range(BATCH_SIZE)]
    batch_customers = [generate_customer(batch_nations) for _ in range(BATCH_SIZE)]
    batch_accounts = [generate_account(batch_customers) for _ in range(BATCH_SIZE)]
    batch_cards = [generate_card(batch_accounts) for _ in range(BATCH_SIZE)]
    batch_merchants = [generate_merchant(batch_nations) for _ in range(BATCH_SIZE)]
    batch_transactions = [generate_transaction(batch_accounts, batch_merchants) for _ in range(BATCH_SIZE)]
    batch_disputes = [generate_dispute(batch_transactions) for _ in range(BATCH_SIZE)]
    batch_loans = [generate_loan(batch_customers) for _ in range(BATCH_SIZE)]
    batch_frauds = [generate_fraud(batch_transactions) for _ in range(BATCH_SIZE)]

    all_events = (
        batch_regions + batch_nations + batch_customers + batch_accounts +
        batch_cards + batch_merchants + batch_transactions + batch_disputes +
        batch_loans + batch_frauds
    )

    random.shuffle(all_events)
    
    for event in all_events:
        producer.send(KAFKA_TOPIC, event)
    producer.flush()
    print(f"Produced {len(all_events)} events to {KAFKA_TOPIC}")

if __name__ == "__main__":
    while True:
        produce_batch()
        time.sleep(STREAM_INTERVAL)
