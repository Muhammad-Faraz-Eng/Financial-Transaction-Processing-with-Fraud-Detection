# generator_utils.py
import uuid
from datetime import datetime, timedelta
import random

# Helpers
def generate_uuid():
    return str(uuid.uuid4())

def generate_timestamp(start_year=1980, end_year=2025):
    start = datetime(start_year, 1, 1)
    end = datetime(end_year, 12, 31)
    delta = end - start
    random_seconds = random.randint(0 , int(delta.total_seconds()))
    return start + timedelta(seconds=random_seconds)

def maybe_null(value, prob_null=0.2):
    return None if random.random() < prob_null else value

def maybe_wrong_type(value, wrong_type_prob=0.5):
    if random.random() < wrong_type_prob:
        return str(value)
    else:
        return value

# Table generators
def generate_region():
    region_id = generate_uuid()
    region_name=maybe_null(f"Region-{random.randint(1,100)}")
    region_desc = f"Description {random.randint(1000,9999)}"
    bad_data_flag = random.choice([True, False, None])
    return {
        "table_name":'region',
        'record':{
            'region_id': region_id,
            'region_name':region_name,
            'region_desc':region_desc,
            'bad_data_flag':bad_data_flag
        },
        'metadata':{
            'batch_id': generate_uuid(),
            'created_at':datetime.utcnow().isoformat(),
            'source':'kafka-producer'
        }
    }

def generate_nation(regions):
    region_id = random.choice([r['record']['region_id'] for r in regions] + [None])
    bad_data_flag = random.choice([True, False, None])

    return {
        "table_name": "nation",
        "record": {
            "nation_id": generate_uuid(),
            "nation_name": maybe_null(f"Nation-{random.randint(1,100)}"),
            "region_id": region_id,
            "extra_attributes": {"attr": random.randint(1, 100)},
            'bad_data_flag':bad_data_flag
        },
        "metadata": {
            "batch_id": generate_uuid(),
            "created_at": datetime.utcnow().isoformat(),
            "source": "kafka_producer"
        }
    }

def generate_customer(nations):
    nation_id = random.choice([n["record"]["nation_id"] for n in nations] + [None])
    bad_data_flag = random.choice([True, False, None])

    return {
        "table_name": "customer",
        "record": {
            "customer_id": generate_uuid(),
            "customer_name": maybe_null(f"Customer-{random.randint(1,1000)}"),
            "customer_email": maybe_null(f"user{random.randint(1,1000)}@email.com"),
            "nation_id": nation_id,
            "phone": maybe_null(f"+1{random.randint(1000000000,9999999999)}"),
            'bad_data_flag':bad_data_flag
        },
        "metadata": {
            "batch_id": generate_uuid(),
            "created_at": datetime.utcnow().isoformat(),
            "source": "kafka_producer"
        }
    }


def generate_account(customers):
    customer_id = random.choice([c["record"]["customer_id"] for c in customers] + [None])
    bad_data_flag = random.choice([True, False, None])

    return {
        "table_name": "account",
        "record": {
            "account_id": generate_uuid(),
            "customer_id": customer_id,
            "card_type": random.choice(["VISA", "MASTERCARD", "AMEX", " " , "CREDITCARD"]),
            "card_limit": maybe_wrong_type(random.randint(1000,10000)),
            "expiry_date": generate_timestamp(),
            'bad_data_flag':bad_data_flag
        },
        "metadata": {
            "batch_id": generate_uuid(),
            "created_at": datetime.utcnow().isoformat(),
            "source": "kafka_producer"
        }
    }

def generate_card(accounts):
    account_id = random.choice([a["record"]["account_id"] for a in accounts] + [None])
    bad_data_flag = random.choice([True, False, None])

    return {
        "table_name": "card",
        "record": {
            "card_id": generate_uuid(),
            "account_id": account_id,
            "card_type": random.choice(["VISA", "MASTERCARD", "AMEX", " " , "CREDITCARD"]),
            "credit_limit": maybe_wrong_type(random.randint(1000,20000)),
            "expiry_date": generate_timestamp(),
            'bad_data_flag':bad_data_flag
        },
        "metadata": {
            "batch_id": generate_uuid(),
            "created_at": datetime.utcnow().isoformat(),
            "source": "kafka_producer"
        }
    }

def generate_merchant(nations):
    nation_id = random.choice([n["record"]["nation_id"] for n in nations] + [None])
    bad_data_flag = random.choice([True, False, None])

    return {
        "table_name": "merchant",
        "record": {
            "merchant_id": generate_uuid(),
            "merchant_name": f"Merchant-{random.randint(1,1000)}",
            "category": random.choice(["Retail", "Grocery", "Electronics", " "]),
            "nation_id": nation_id,
            'bad_data_flag':bad_data_flag

        },
        "metadata": {
            "batch_id": generate_uuid(),
            "created_at": datetime.utcnow().isoformat(),
            "source": "kafka_producer"
        }
    }

def generate_transaction(accounts, merchants):
    account_id = random.choice([a["record"]["account_id"] for a in accounts] + [None])
    merchant_id = random.choice([m["record"]["merchant_id"] for m in merchants] + [None])
    bad_data_flag = random.choice([True, False, None])

    return {
        "table_name": "transaction",
        "record": {
            "transaction_id": generate_uuid(),
            "account_id": account_id,
            "merchant_id": merchant_id,
            "amount": maybe_wrong_type(round(random.uniform(10,5000),2)),
            "currency": random.choice(["USD", "EUR", "GBP", "PKR" , " "]),
            "status": random.choice(["SUCCESS", "FAILED", "PENDING" , " "]),
            "event_timestamp": generate_timestamp(),
            "geo_latitude": round(random.uniform(-90,90), 6),
            "geo_longitude": round(random.uniform(-180,180), 6),
            'bad_data_flag':bad_data_flag

        },
        "metadata": {
            "batch_id": generate_uuid(),
            "created_at": datetime.utcnow().isoformat(),
            "source": "kafka_producer"
        }
    }

def generate_dispute(transactions):
    transaction_id = random.choice([t["record"]["transaction_id"] for t in transactions] + [None])
    bad_data_flag = random.choice([True, False, None])

    return {
        "table_name": "dispute",
        "record": {
            "dispute_id": generate_uuid(),
            "transaction_id": transaction_id,
            "reason": random.choice(["Fraud", "Chargeback", "Error" , " "]),
            "status": random.choice(["OPEN", "CLOSED", " "]),
            "resolution_date": generate_timestamp(),
            'bad_data_flag':bad_data_flag

        },
        "metadata": {
            "batch_id": generate_uuid(),
            "created_at": datetime.utcnow().isoformat(),
            "source": "kafka_producer"
        }
    }

def generate_loan(customers):
    customer_id = random.choice([c["record"]["customer_id"] for c in customers] + [None])
    bad_data_flag = random.choice([True, False, None])

    return {
        "table_name": "loan",
        "record": {
            "loan_id": generate_uuid(),
            "customer_id": customer_id,
            "loan_amount": maybe_wrong_type(round(random.uniform(1000,50000),2)),
            "interest_rate": round(random.uniform(1.0,15.0), 2),
            'bad_data_flag':bad_data_flag

        },
        "metadata": {
            "batch_id": generate_uuid(),
            "created_at": datetime.utcnow().isoformat(),
            "source": "kafka_producer"
        }
    }

def generate_fraud(transactions):
    transaction_id = random.choice([t["record"]["transaction_id"] for t in transactions] + [None])
    bad_data_flag = random.choice([True, False, None])

    return {
        "table_name": "fraud",
        "record": {
            "fraud_id": generate_uuid(),
            "transaction_id": transaction_id,
            "fraud_score": round(random.uniform(0,100),2),
            "risk_level": random.choice(["LOW", "MEDIUM", "HIGH" , " "]),
            'bad_data_flag':bad_data_flag

        },
        "metadata": {
            "batch_id": generate_uuid(),
            "created_at": datetime.utcnow().isoformat(),
            "source": "kafka_producer"
        }
    }