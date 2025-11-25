import os
import json
import time
from kafka import KafkaConsumer
from db_inserter import insert_batch

KAFKA_TOPIC = os.environ['KAFKA_TOPIC']
KAFKA_BOOTSTRAP_SERVERS = os.environ['KAFKA_BOOTSTRAP_SERVERS']
BATCH_SIZE = int(os.environ['BATCH_SIZE'])
STREAM_INTERVAL = int(os.environ['STREAM_INTERVAL'])

consumer = KafkaConsumer(
    KAFKA_TOPIC,
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    auto_offset_reset='earliest',
    enable_auto_commit=False,  # manual commit for reliability
    group_id="transactions-consumer",
    max_poll_records=5000,
    fetch_max_bytes=104857600
)

batch_events = []
last_flush_time = time.time()
FLUSH_INTERVAL = 5  # seconds

print(f"Starting consumer on topic={KAFKA_TOPIC}, batch_size={BATCH_SIZE}, interval={STREAM_INTERVAL}s")

try:
    for message in consumer:
        try:
            event = message.value
            batch_events.append(event)
        except Exception as err:
            print("Malformed message skipped:", err)
            continue

        # Flush batch if full or timeout reached
        if len(batch_events) >= BATCH_SIZE or (time.time() - last_flush_time) > FLUSH_INTERVAL:
            try:
                inserted = insert_batch(batch_events)
                consumer.commit()  # commit offsets only after successful DB insert
                print(f"Inserted {inserted} events into Postgres (attempted {len(batch_events)})")
                batch_events = []
                last_flush_time = time.time()
            except Exception as db_err:
                print("Error inserting batch:", db_err)
                # optionally retry instead of losing data

except KeyboardInterrupt:
    print("Consumer interrupted by user, exiting...")

finally:
    if batch_events:
        try:
            inserted = insert_batch(batch_events)
            consumer.commit()
            print(f"Inserted remaining {inserted} events before shutdown")
        except Exception as db_err:
            print("Error inserting remaining batch:", db_err)
    consumer.close()
