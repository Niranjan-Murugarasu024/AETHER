# AETHER — Day 1 Acceptance Record

**Date:** 24 November 2026

## 1. Objective

Establish the local infrastructure, acquire historical NYC TLC
Yellow Taxi data, validate and profile the source, and ingest
the original source files into Silo object storage.

## 2. Infrastructure

| Component | Technology | Result |
|---|---|---|
| Container runtime | Docker Desktop | PASS |
| Relational database | PostgreSQL 16 | PASS |
| Message broker | Apache Kafka 3.9.1 | PASS |
| Object storage | Silo | PASS |
| Workflow orchestration | Apache Airflow 2.10.5 | PASS |

### Kafka topics

- vehicle.telemetry.v1
- trip.lifecycle.v1
- fare.payment.v1

### Service endpoints

| Service | Host endpoint |
|---|---|
| PostgreSQL | localhost:5434 |
| Kafka | localhost:9092 |
| Silo S3 API | localhost:9000 |
| Silo Console | localhost:9001 |
| Airflow | localhost:8080 |

## 3. Source Data

Dataset: NYC TLC Yellow Taxi Trip Records

Source period: January 2024

| Metric | Result |
|---|---:|
| Total records | 2,964,624 |
| Columns | 19 |
| Parquet row groups | 3 |
| Parquet file size | 49,961,641 bytes |
| Taxi zone lookup rows | 265 |
| Taxi zone CSV size | 12,331 bytes |

## 4. Data Quality Profiling

| Quality metric | Count |
|---|---:|
| Pickup timestamp not before dropoff | 870 |
| Zero-distance trips | 60,371 |
| Negative-distance trips | 0 |
| Negative fares | 37,448 |
| Negative total amounts | 35,504 |
| Invalid pickup zone IDs | 0 |
| Invalid dropoff zone IDs | 0 |

Missing values were observed in passenger_count, RatecodeID,
store_and_fwd_flag, congestion_surcharge and Airport_fee.

Source records are preserved. Cleaning and anomaly classification
will be handled in the Silver processing layer.

## 5. Bronze Ingestion

Bucket: aether-bronze

Objects:

1. nyc_tlc/yellow_tripdata/year=2024/month=01/yellow_tripdata_2024-01.parquet
2. reference/taxi_zone_lookup.csv

Total uploaded: 49,973,972 bytes

Verification:
- Object sizes matched local source files.
- SHA-256 metadata matched local hashes.
- SHA-256 calculated from downloaded remote object contents
  matched local source hashes.

Ingestion status: PASS

## 6. Generated Manifests

- tlc_2024_01_download_manifest.json
- tlc_2024_01_validation.json
- tlc_2024_01_profile.json
- bronze_ingestion_manifest.json

## 7. Day 1 Acceptance

| Deliverable | Status |
|---|---|
| Infrastructure startup | PASS |
| PostgreSQL connectivity | PASS |
| Kafka topic creation | PASS |
| Airflow smoke test | PASS |
| TLC source download | PASS |
| Source validation | PASS |
| Data profiling | PASS |
| Bronze bucket creation | PASS |
| Source file upload | PASS |
| Remote content verification | PASS |
| Acceptance documentation | PASS |
| Git initialization and commit | PASS |

## 8. Subsequent Implementation Stage

Day 2 - Kafka event engineering has been completed and documented in
`docs/DAY_2_ACCEPTANCE.md`.

The completed Day 2 implementation includes:
- Versioned event contracts and deterministic event generation.
- Kafka production and partition-aware consumption.
- Silo Bronze persistence and remote integrity verification.
- Independent replay comparison and controlled consumer recovery.
- Invalid-event quarantine and commit-after-persistence verification.

The next implementation stage will focus on:
- Establishing PySpark execution.
- Implementing Bronze-to-Silver transformations.
- Defining schema enforcement and data quality rules.
- Preserving rejected and anomalous records for auditability.
- Preparing the foundation for Delta Lake integration.
