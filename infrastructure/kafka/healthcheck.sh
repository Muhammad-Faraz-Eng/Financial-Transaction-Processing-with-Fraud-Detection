#!/bin/bash

HOST="kafka"
PORT=9092

# Check if port is open
timeout 3 bash -c "</dev/tcp/$HOST/$PORT" \
  && echo "Kafka is UP" && exit 0

echo "Kafka is DOWN"
exit 1
