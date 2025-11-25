financial-data-pipeline/
├── airflow/                          # Airflow orchestration layer
│   ├── dags/
│   │   ├── batch_ingestion_dag.py    # Batch JSON/CSV ingestion
│   │   ├── streaming_ingestion_dag.py# Kafka → Postgres JSONB ingestion
│   │   ├── bronze_to_silver_dag.py  # Flattening & cleaning
│   │   └── silver_to_gold_dag.py    # Aggregations & views
│   ├── plugins/                      # Custom Airflow hooks/operators/sensors
│   ├── logs/                          # Airflow logs
│   └── requirements.txt               # Python dependencies for Airflow
│
├── dbt/                               # DBT project for transformations
│   ├── financial_analytics/
│   │   ├── models/
│   │   │   ├── staging/              # Flattened JSON → relational
│   │   │   ├── dim/                  # Dimension tables
│   │   │   ├── fact/                 # Fact tables
│   │   │   └── marts/                # Aggregated / Gold layer
│   │   ├── snapshots/                # SCD2 if required
│   │   ├── tests/                     # DBT data quality tests
│   │   └── dbt_project.yml
│   └── profiles.yml                   # DBT connection
│
├── streaming/                          # Kafka producer & consumer
│   ├── producer/
│   │   ├── kafka_producer.py           # Generates messy transactional data
│   │   ├── generator_utils.py          # Randomized values, messiness, noise
│   │   └── Dockerfile
│   ├── consumer/
│   │   ├── kafka_consume.py           # Consume JSON → Postgres
│   │   ├── db_inserter.py              # Handles insert & error logging
│   │   └── Dockerfile
│   └── requirements.txt
│
├── batch/                              # Batch data generation
│   ├── batch_generator.py              # Simulated historical events
│   ├── batch_loader.py                 # Insert batch data into JSONB
│   └── requirements.txt
│
├── infrastructure/                     # Docker, Postgres, Kafka, Zookeeper
│   ├── docker-compose.yml
│   ├── postgres/
│   │   ├── init                        # RAW JSONB table + indexes
│   │   │    └── 01_init-schemas.sql
│   │   │    └── 02_raw_table.sql
│   │   │    └── 03_bronze_tables.sql
│   │   │    └── 04_create_airflow_db.sql
│   │   └── postgresql.conf
│   ├── zookeeper/
│   └── kafka/
│
├── scripts/                            # Utility scripts
│   ├── dbt_run.sh                       # Run DBT transformations
│   ├── airflow_setup.sh                 # Airflow initialization
│   └── healthcheck.sh                   # Healthcheck for services
│
├── docs/
│   ├── architecture.md                  # Diagrams & workflow
│   ├── runbook.md                       # Operational instructions
│   └── dqa_report.pdf                   # Data quality report
│
├── .env                                 # Environment variables
└── README.md                             # Project overview
