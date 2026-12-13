# ADR-002: Out-of-Order CDC Watermark, LSN Ordering & Tombstones

- **Status:** Accepted
- **Date:** 2026-12-13

## Context
Debezium/Kafka CDC events arrive duplicated, out of order, and with late `DELETE` (`d`) or delayed `UPDATE` (`u`) operations. Naive upserts overwrite newer state or resurrect deleted entities.

## Decision
1. Deduplicate micro-batches by `event_id` and collapse per-`entity_pk` changes using total order `(source_ts_ms, lsn)`.
2. Maintain a table high-watermark (`source_ts_ms - watermark_delay_ms`) routing expired late events and malformed poison pills to an isolated Dead Letter sink (`~/.sis-kit/dlq/`).
3. Apply **physical deletes** on `sis_silver.ledger_events_silver` while recording `(entity_pk, deleted_source_ts_ms, deleted_lsn, deleted_event_id)` in `sis_silver.ledger_tombstones`. Any subsequent event with `(source_ts_ms, lsn) <= tombstone` is discarded as stale.

## Consequences
- BI consumers query clean active rows without `WHERE NOT is_deleted` boilerplate.
- Zero resurrection on late or replayed CDC batches.
