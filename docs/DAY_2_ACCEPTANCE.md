# AETHER — Day 2 Acceptance Record

**Date:** 24 November 2026

## 1. Objective

Implement a deterministic event-generation and Kafka ingestion pipeline
that validates versioned event contracts, persists consumed events to
Silo Bronze storage, verifies remote object integrity, and commits Kafka
offsets only after successful persistence.

## 2. Event Contracts

Three JSON Schema Draft 2020-12 contracts were implemented:

| Contract | Kafka topic |
|---|---|
| Vehicle telemetry v1 | `vehicle.telemetry.v1` |
| Trip lifecycle v1 | `trip.lifecycle.v1` |
| Fare payment v1 | `fare.payment.v1` |

Contract validation result:
- 9 schema validation checks passed.
- 0 schema validation failures.

The generated event dataset contains 10,000 events:

| Event type | Generated |
|---|---:|
| Vehicle telemetry | 3,334 |
| Trip lifecycle | 3,333 |
| Fare payment | 3,333 |
| **Total** | **10,000** |

Generation uses deterministic event identifiers and a fixed seed.
Repeated generation produced matching checksums.

Generated-event validation:
- 10,000 expected and actual events.
- 10,000 unique event IDs.
- 0 duplicate event IDs.
- 0 schema errors.
- 0 JSON parsing errors.
- 0 wrong-topic records.
- 0 invalid zone IDs.

## 3. Kafka Producer

Configuration:
- Apache Kafka 3.9.1, single-node KRaft.
- Three partitions per event topic.
- Replication factor 1.
- `acks=all`.
- Producer idempotence enabled.
- Zstandard compression.
- 32,768-byte batch size.
- 10 ms linger.

Measured local run:

| Metric | Result |
|---|---:|
| Expected events | 10,000 |
| Delivered events | 10,000 |
| Failed deliveries | 0 |
| Delivery callbacks | 10,000 |
| Elapsed time | 2.506 seconds |
| Throughput | 3,990.66 events/second |
| p50 delivery latency | 146.054 ms |
| p95 delivery latency | 1,158.374 ms |
| Maximum delivery latency | 1,214.327 ms |

These figures describe one local run, not a sustained-load benchmark.

## 4. Kafka-to-Silo Bronze Ingestion

The consumer uses:
- Manual Kafka offset management.
- Per-partition batching.
- Kafka topic, partition and offset metadata.
- Ingestion timestamps and validation results.
- Silo object persistence.
- Remote object size and SHA-256 verification.

Baseline ingestion:

| Metric | Result |
|---|---:|
| Records consumed | 10,000 |
| Records persisted | 10,000 |
| Valid records | 10,000 |
| Invalid records | 0 |
| Silo objects | 27 |
| Persisted bytes | 6,808,928 |
| Elapsed time | 9.997 seconds |
| Throughput | 1,000.28 records/second |
| Verification failures | 0 |

## 5. Replay Consistency

An independent consumer group replayed the Kafka records into a separate
Silo prefix.

| Metric | Baseline | Replay |
|---|---:|---:|
| Records | 10,000 | 10,000 |
| Silo objects | 27 | 27 |
| Invalid records | 0 | 0 |

The comparison verified:
- 10,000 common Kafka coordinates.
- Identical event IDs.
- Identical raw payloads.
- Matching topic counts.
- No duplicate Kafka coordinates.
- No duplicate event IDs.
- No malformed records.

All 12 replay comparison checks passed.

## 6. Controlled Consumer Recovery

Recovery test v3 used a dedicated consumer group and Silo prefix.

Interruption stage:
- 100 records consumed and persisted.
- One verified Silo object written.
- Kafka offset committed at 100 for the interrupted partition.
- Consumer process intentionally interrupted.

Resume stage:
- Same consumer group and storage prefix reused.
- Remaining 9,900 records consumed and persisted.
- All nine Kafka partitions reached zero lag.

Independent verification of the combined storage prefix:

| Metric | Result |
|---|---:|
| Silo objects | 105 |
| Records read | 10,000 |
| Bytes read | 6,808,928 |
| Valid records | 10,000 |
| Invalid records | 0 |
| Unique Kafka coordinates | 10,000 |
| Unique event IDs | 10,000 |
| Duplicate coordinates | 0 |
| Duplicate event IDs | 0 |
| Malformed records | 0 |
| Partitions checked | 9 |
| Contiguous partition offsets | PASS |

The recovery prefix was also compared with the baseline prefix.
All 12 comparison checks passed, including event ID, Kafka coordinate,
raw payload and topic-count equivalence.

An earlier recovery attempt (v2) was inconclusive and is not counted
as a successful recovery test.

## 7. Quarantine and Persistence Ordering

Invalid records are retained in Bronze and separately written to a
quarantine prefix.

The required persistence order is:

1. Write the complete batch to Bronze.
2. Verify the Bronze object.
3. Write invalid records to quarantine when present.
4. Verify the quarantine object.
5. Commit the Kafka partition offset.
6. Clear the successfully persisted in-memory batch.

Mock-based regression tests:
- Valid-only batch.
- Mixed valid and invalid batch.
- Bronze write failure.
- Quarantine write failure.
- Kafka offset commit failure.

Result: 5 tests passed.

A real Kafka and Silo integration test produced three records:
- Two valid records.
- One invalid telemetry record.
- All three records persisted to Bronze.
- The invalid record persisted separately to quarantine.
- Both remote objects passed size and SHA-256 verification.
- The committed Kafka next offset was 3.

The integration test also verified that the quarantine record retained
its original Kafka offset, invalid status and schema validation errors.

## 8. Delivery Semantics and Limitations

The consumer implements **at-least-once delivery**.

Kafka offsets are committed only after the required Silo writes have
been verified. If a write or commit fails, the batch is not marked
successful in the consumer report and is not cleared from memory.

This does not establish exactly-once processing. A failure after
successful object persistence but before offset commit can cause a
retry. Downstream processing must use Kafka coordinates
(topic, partition, offset) or stable event IDs for deduplication.

Other limitations:
- Kafka runs as a single broker with replication factor 1.
- `acks=all` does not provide broker redundancy in this configuration.
- Producer idempotence does not deduplicate independent application
  replays across producer sessions.
- The throughput figures are local observations, not sustained
  production benchmarks.
- The real quarantine integration test exercises the production
  persistence and commit functions, but not the full production
  consumer main loop.
- Real Silo outage and recovery behavior remains a separate resilience
  test.
- Semantic validation of lifecycle transitions and fare arithmetic
  remains future work.

## 9. Evidence Manifests

Important execution evidence is retained under `data/manifests/`:

- `day2_kafka_producer_report.json`
- `day2_kafka_consumer_report.json`
- `day2_kafka_replay_report.json`
- `day2_bronze_replay_comparison.json`
- `day2_recovery_v3_interrupted_report.json`
- `day2_recovery_v3_resumed_report.json`
- `day2_recovery_v3_verification.json`
- `day2_recovery_v3_baseline_comparison.json`
- `day2_quarantine_integration_20261124T072230.json`

## 10. Day 2 Acceptance

| Deliverable | Status |
|---|---|
| Versioned event schemas | PASS |
| Deterministic event generation | PASS |
| Generated-event validation | PASS |
| Kafka producer delivery | PASS |
| Kafka-to-Silo Bronze persistence | PASS |
| Remote object integrity verification | PASS |
| Independent replay comparison | PASS |
| Controlled interruption and recovery | PASS |
| Recovery prefix verification | PASS |
| Quarantine unit tests | PASS |
| Real Kafka/Silo quarantine integration | PASS |
| Acceptance documentation | PASS |

---

**Acceptance scope:** This record establishes the tested local Day 2
event-engineering milestones. It does not claim a highly available,
exactly-once, or production-scale streaming platform.
