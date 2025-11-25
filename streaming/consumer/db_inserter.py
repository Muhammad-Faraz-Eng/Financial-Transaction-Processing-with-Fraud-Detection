import os
import uuid
import json
import psycopg2
from psycopg2.extras import execute_values

POSTGRES_HOST=os.environ['POSTGRES_HOST']
POSTGRES_DB=os.environ['POSTGRES_DB']
POSTGRES_USER=os.environ['POSTGRES_USER']
POSTGRES_PASS=os.environ['POSTGRES_PASSWORD']
POSTGRES_PORT=int(os.environ['POSTGRES_PORT'])
TARGET_TABLE=os.environ['TARGET_TABLE']


def conn_db():
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=int(POSTGRES_PORT),
        user=POSTGRES_USER,
        database=POSTGRES_DB,
        password=POSTGRES_PASS
    )

def insert_batch(events):
    if not events:
        return 0

    conn = None
    cursor= None

    try:
        conn = conn_db()
        cursor= conn.cursor()
        sql = f"""
            INSERT INTO {TARGET_TABLE} (event_id, event_type, data, ingestion_time, source, batch_id)
            VALUES %s
        """
        rows=[]
        for e in events:
            event_id = (
                e.get('metadata',{}).get('event_id')
                or str(uuid.uuid4())
            )

            event_type = e.get('table_name') or None
            data = e.get('record') or None
            ingestion_time = e.get('metadata' ,{}).get('created_at') or None
            source = e.get('metadata' ,{}).get('source') or None
            batch_id = e.get('metadata' , {}).get('batch_id') or None

            rows.append((
                event_id,
                event_type,
                json.dumps(data),
                ingestion_time,
                source,
                batch_id
            ))

        execute_values(cursor, sql , rows)
        conn.commit()
        return len(rows)
    except Exception as ex:
        # Log full exception; rollback to keep DB consistent
        print("Error inserting batch:", ex)
        if conn:
            conn.rollback()
        return 0
    finally:
        if cursor:
            cursor.close()
        if conn:
            conn.close()