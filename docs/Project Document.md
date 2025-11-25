Project Document: Industrial Financial Data Pipeline
1. Project Overview

We are building a real-life financial data pipeline for practicing data engineering, analytics, and SQL skills. This project uses messy transactional data in a medallion architecture (RAW → BRONZE → SILVER → GOLD) with Kafka, Postgres, DBT, and Airflow orchestration.

Objectives

Simulate complex financial transaction data with messiness (missing values, nulls, wrong types, duplicates).

Store raw events in Postgres using JSONB.

Transform raw data into structured BRONZE tables (flattened JSON → relational).

Clean, validate, and enrich data in SILVER layer.

Produce aggregated, reporting-ready datasets in GOLD layer.

Provide SQL challenges for complex joins, CTEs, functions, procedures, views, ranking, and window functions.

Prepare for data engineering interviews.

2. Tools & Technologies
Component	Purpose
Docker	Containerization of all services
PostgreSQL	Storage for RAW, BRONZE, SILVER, GOLD layers
PgAdmin	GUI for Postgres management
Kafka + Zookeeper	Stream simulated financial events
Kafka Producer	Generates messy financial data, triggers data ingestion
Kafka Consumer	Dumps events into Postgres JSONB tables
Airflow	Orchestration of batch & streaming transformations
DBT	Transformations for BRONZE → SILVER → GOLD
Python	Code for generating messy data, Kafka producers/consumers
3. Project Architecture

Medallion Architecture:

RAW Layer

Kafka produces messy financial events.

Kafka consumer stores JSONB into raw_events table.

No transformations applied yet.

BRONZE Layer

Flatten JSONB into relational tables.

Maintain column types, handle missing values minimally.

Tables are partially connected, allowing complex joins.

SILVER Layer

Data cleaning: remove duplicates, standardize types, fix nulls, validate business logic.

Additional transformations, derivations (e.g., calculate age, account balance).

Implement functions/procedures to encapsulate logic.

GOLD Layer

Aggregated tables for reporting & analytics.

Views for dashboards and BI consumption.

Examples: daily transaction summary, top merchants, fraud detection aggregates.

4. Tables & Relationships

We will create 10+ tables with intermediate connections for complex joins:

Table Name	Notes / Connections
region	Top-level, connected to nation
nation	Connected to region → customer
customer	Connected via nation → account, loan
account	Connected to customer → transaction
card	Connected to account → transaction
transaction	Connected via account & card → merchant
merchant	Connected to transaction → dispute
dispute	Connected via merchant & transaction
loan	Connected via customer → fraud
fraud	Connected via loan & transaction

Key points:

Tables not directly connected to all others.

Intermediate tables required for joins (e.g., transaction → merchant → dispute).

Designed for practicing: inner/outer joins, self-joins, multi-step CTEs.

Data messiness included: NULLs, wrong types, empty strings, inconsistent formats.

5. Data Complexity & Messiness

Level: 3 (Medium-High)

Messy data types:

Missing/NULL values

Wrong type casting (string instead of numeric)

Duplicate entries

Out-of-range values

Timestamp inconsistencies

Example fields:

{
  "transaction_id": "T-1700492800123-5678",
  "user_id": "U00105",
  "transaction_time": "2025-11-19T10:00:00.123456+00:00",
  "amount": "NaN",
  "currency": null,
  "status": "SUCCESS",
  "merchant_id": "M007",
  "geo_latitude": "34.0522",
  "geo_longitude": -118.2437,
  "raw_timestamp": 1700492800.123456,
  "extra_field": "unexpected_value"
}

6. Project Layers & Responsibilities
Layer	Responsibilities
RAW	JSONB data ingestion from Kafka, no transformations
BRONZE	Flatten JSONB → relational, create empty tables for downstream
SILVER	Clean data, transformations, error handling, procedures, functions
GOLD	Aggregations, views, reporting, business KPIs
7. Features & Scenarios for Practice

SQL Scenarios:

Complex joins across intermediate tables

CTEs (recursive, multi-step)

Aggregations & window functions

Ranking: row_number(), rank(), dense_rank()

Conditional filtering & CASE expressions

Views creation & querying

Functions (scalar & table-valued)

Stored procedures for ETL / business rules

Data quality checks (duplicates, null handling, type corrections)

Simulate fraud detection queries

Interview Prep Areas:

SQL Joins (all types)

Normalization vs denormalization

JSONB usage in Postgres

ETL pipelines with Airflow

Medallion architecture understanding

Kafka streaming concepts

DBT transformations & models

8. Project Scope Summary

Domain: Financial transactions (banking, payments, loans, fraud)

Number of tables: 10+

Messiness: High (level 3)

Data Flow: Kafka Producer → RAW JSONB → BRONZE flattened → SILVER cleaned → GOLD aggregated

Tools: Docker, Kafka, Zookeeper, Postgres, PgAdmin, Airflow, DBT

Practices: SQL functions, procedures, complex joins, views, CTEs, window functions

Output: Realistic industrial practice environment with messy multi-table relational data