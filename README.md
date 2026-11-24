# AETHER - Real-Time Mobility Intelligence & Lakehouse Platform

AETHER is a data engineering project combining historical NYC TLC trip data, deterministic simulated mobility events, Apache Kafka, Silo object storage, Apache Airflow, and a planned PySpark and Delta Lake analytics platform.

## Architecture

- Historical source: NYC TLC Yellow Taxi Parquet data.
- Event streaming: Apache Kafka 3.9.1 in KRaft mode.
- Object storage: Silo with an S3-compatible API.
- Orchestration: Apache Airflow 2.10.5.
- Operational metadata: PostgreSQL 16.
- Analytics roadmap: PySpark, Delta Lake, and Databricks Free Edition.

## Day 1 - Infrastructure and historical Bronze ingestion

- Started local Docker infrastructure: Kafka, PostgreSQL, Silo, and Airflow.
- Downloaded and validated January 2024 NYC Yellow Taxi data.
- Validated 2,964,624 trip records across 19 columns and 265 taxi zones.
- Uploaded the Parquet and zone reference files to Silo.
- Verified uploaded object sizes and SHA-256 checksums.

## Day 2 - Kafka event engineering

- Defined three versioned JSON event contracts.
- Generated 10,000 deterministic synthetic events.
- Validated generated events against their schemas.
- Produced events to three Kafka topics and consumed them with partition-aware consumers.
- Persisted raw event records to Silo Bronze storage and verified remote object checksums.
- Compared independent replay results against the baseline.
- Tested interrupted consumption and recovery.
- Implemented invalid-event quarantine with commit-after-persistence verification.

### Day 2 validation results

| Validation | Result |
|---|---:|
| Event contract checks | 9 passed |
| Generated events | 10,000 |
| Producer deliveries | 10,000 |
| Baseline persisted records | 10,000 |
| Replay comparison | 10,000 matching records |
| Recovery verification | 10,000 records |
| Recovery partition checks | 9 |
| Quarantine unit tests | 5 passed |
| Real Kafka and Silo quarantine integration | Passed |

The producer achieved approximately 3,990.66 events/second in one local test run. This is a measured result, not a sustained throughput guarantee.

## Local service endpoints

| Service | Endpoint |
|---|---|
| Kafka | localhost:9092 |
| PostgreSQL | localhost:5434 |
| Silo S3 API | http://localhost:9000 |
| Silo Console | http://localhost:9001 |
| Airflow | http://localhost:8080 |

PostgreSQL uses host port 5434 to avoid conflicts with existing local PostgreSQL instances. The container listens internally on port 5432.

## Python environment

Use standard 64-bit CPython 3.13, not a free-threaded build.

Activate the project environment:

```powershell
.\.venv\Scripts\Activate.ps1
```

Install dependencies:

```powershell
python -m pip install -r requirements-day2.txt
```

Validate event contracts:

```powershell
python scripts\day2\validate_contracts.py
```

Compile the implementation and tests:

```powershell
python -m compileall -q scripts\day2 tests
```

Run quarantine unit tests:

```powershell
python -m unittest tests.test_day2_quarantine_flow -v
```

## Engineering limitations

- Kafka currently runs as a single broker with replication factor 1.
- Consumer persistence provides at-least-once semantics, not end-to-end exactly-once processing.
- Downstream processing must account for duplicate delivery using stable event IDs or Kafka coordinates.
- Throughput figures are local test measurements.
- The real quarantine integration test exercises Kafka, Silo persistence, verification, and offset commits; it does not execute the production consumer main loop.
- A real Silo outage and recovery test remains outstanding.
- Additional semantic validation, including lifecycle transition rules and fare reconciliation, remains planned.

## Next implementation stage

The next stage will establish PySpark processing and implement Bronze-to-Silver transformations, data quality rules, quarantine handling, and the foundation for Delta Lake analytics.

## Documentation

- `docs/DAY_1_ACCEPTANCE.md`
- `docs/DAY_2_ACCEPTANCE.md`

## Security

Never commit `.env` files, credentials, access keys, or other secrets. Use `.env.example` as the configuration template.
