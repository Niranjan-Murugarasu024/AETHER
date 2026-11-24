# AETHER — Real-Time Mobility Intelligence & Lakehouse Platform

A data engineering flagship project combining historical NYC TLC trip data,
simulated event streams, Apache Kafka, Apache Airflow, PySpark and a Delta Lake
lakehouse in Databricks Free Edition.

## Day 1 local infrastructure

- Apache Kafka 3.9.1 in single-node KRaft mode
- PostgreSQL 16 (`aether` application DB and `airflow` metadata DB)
- MinIO object storage
- Apache Airflow 2.10.5 using LocalExecutor
- NYC TLC Yellow Taxi January 2024 Parquet data and taxi-zone reference data

## Quick start (Windows PowerShell)

1. Copy `.env.example` to `.env` and change all local passwords.
2. Start Docker Desktop.
3. Run `docker compose up -d`.
4. Check services with `docker compose ps`.
5. Open Airflow at http://localhost:8080.
6. Download and validate data:

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements-day1.txt
python scripts\download_tlc.py
python scripts\validate_tlc.py
```

## Local service endpoints

- Airflow: http://localhost:8080
- MinIO Console: http://localhost:9001
- MinIO API: http://localhost:9000
- Kafka bootstrap server from Windows: `localhost:9092`
- PostgreSQL: `localhost:5432`

Credentials are in `.env`. Never commit `.env`.

## Data provenance and metrics

The download manifest records source URLs, byte sizes and SHA-256 checksums.
The validation manifest records the Parquet row count, row groups and schema.
A successful download is not counted as a processed-row benchmark.

## Resource note

This configuration is intended for a 16 GB RAM development laptop. Avoid running
large Spark jobs while all infrastructure containers are active. Shut down
Airflow or unused services before memory-intensive processing if necessary.

## Important limitations

This is a single-node development environment, not a production HA deployment.
The January 2024 TLC file is a public historical batch source. Kafka streaming
events will be generated separately in a later sprint day.
Databricks Free Edition integration will be validated independently; do not
assume direct connectivity from the local Kafka broker to Databricks.

## Stop services

```powershell
docker compose down
```

To remove all local data volumes (destructive):

```powershell
docker compose down -v
```
