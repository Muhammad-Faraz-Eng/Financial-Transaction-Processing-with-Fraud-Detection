FROM python:3.10-slim

WORKDIR /app

COPY . /app

RUN pip install --upgrade pip
RUN pip install --no-cache-dir kafka-python

CMD [ "python", "kafka_producer.py" ]
