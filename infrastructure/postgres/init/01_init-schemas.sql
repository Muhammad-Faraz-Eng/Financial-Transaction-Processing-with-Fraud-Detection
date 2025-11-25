-- init-schemas.sql
CREATE SCHEMA IF NOT EXISTS raw;    -- for raw data
CREATE SCHEMA IF NOT EXISTS bronze; -- for flatten data
CREATE SCHEMA IF NOT EXISTS silver; -- transformed data
CREATE SCHEMA IF NOT EXISTS gold;   -- bussiness ready data
CREATE SCHEMA IF NOT EXISTS practice;   -- for SQL Queries Practice