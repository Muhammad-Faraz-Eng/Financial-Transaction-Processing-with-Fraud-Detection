FROM python:3.10-slim

WORKDIR /app

RUN apt-get update && apt-get install -y gcc libpq-dev && rm -rf /var/lib/apt/lists/*

RUN pip install --upgrade pip
RUN pip  install --no-cache-dir kafka-python psycopg2-binary

COPY . /app

CMD [ "python","kafka_consumer.py" ]