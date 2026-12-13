"""CDC source, Dead Letter Sink, and Redpanda producer adapters."""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from sis_kit.cdc.models import CdcEvent, DeadLetterRecord
from sis_kit.generators import generate_cdc_events
from sis_kit.shield.client_path_shield import ClientPathShield


class DeterministicCdcSource:
    """Offline $0 deterministic CDC source backed by seed=42 generator or JSONL fixture."""

    def __init__(self, *, seed: int = 42, count: int = 200) -> None:
        self.seed = seed
        self.count = count

    def read_batch(self) -> list[dict[str, object]]:
        """Generate a deterministic Debezium-style CDC batch."""
        return generate_cdc_events(seed=self.seed, count=self.count)

    @staticmethod
    def read_jsonl(path: Path) -> list[dict[str, object]]:
        """Load CDC envelopes from a UTF-8 JSONL fixture."""
        rows: list[dict[str, object]] = []
        for raw_line in path.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line:
                continue
            parsed = json.loads(line)
            if not isinstance(parsed, dict):
                raise ValueError(f"Expected JSON object in CDC JSONL, got {type(parsed).__name__}")
            rows.append({str(k): v for k, v in parsed.items()})
        return rows


class DeadLetterSink:
    """Append-only UTF-8 LF JSONL sink isolated inside state_root (POP_T_014 / POP_T_154)."""

    def __init__(
        self,
        dlq_path: Path | None = None,
        *,
        shield: ClientPathShield | None = None,
    ) -> None:
        self.shield = shield or ClientPathShield()
        target = dlq_path or (self.shield.state_root / "dlq" / "cdc_dlq.jsonl")
        self.dlq_path = self.shield.validate_output_path(target, allow_operations_client=False)

    def write_records(self, records: Sequence[DeadLetterRecord]) -> int:
        """Append quarantined records to the DLQ file and return count written."""
        if not records:
            return 0
        self.dlq_path.parent.mkdir(parents=True, exist_ok=True)
        lines = "".join(
            json.dumps(rec.model_dump(mode="json"), separators=(",", ":"), default=str) + "\n"
            for rec in records
        )
        with self.dlq_path.open("a", encoding="utf-8", newline="\n") as fh:
            fh.write(lines)
        return len(records)

    def read_all(self) -> list[DeadLetterRecord]:
        """Read all DLQ records currently persisted."""
        if not self.dlq_path.exists():
            return []
        out: list[DeadLetterRecord] = []
        for line in self.dlq_path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                out.append(DeadLetterRecord.model_validate_json(line))
        return out


@dataclass(frozen=True)
class KafkaEnvelope:
    """Serialized Kafka/Redpanda record partitioned by entity_pk with W3C traceparent."""

    topic: str
    key: str
    value: dict[str, object]
    headers: dict[str, str]


class RedpandaProducerAdapter:
    """Produces keyed CDC events to Redpanda/Kafka or an offline dry-run buffer."""

    def __init__(
        self,
        *,
        bootstrap_servers: str = "127.0.0.1:19092",
        topic: str = "sis.cdc.ledger",
        dry_run: bool = True,
    ) -> None:
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.dry_run = dry_run
        self._buffer: list[KafkaEnvelope] = []

    @property
    def sent_messages(self) -> tuple[KafkaEnvelope, ...]:
        """Return messages captured while operating in dry_run mode."""
        return tuple(self._buffer)

    def to_envelope(self, event: CdcEvent) -> KafkaEnvelope:
        """Build a partitioned Kafka envelope with string DECIMAL(18,4) and traceparent."""
        headers: dict[str, str] = {}
        if event.traceparent:
            headers["traceparent"] = event.traceparent
        payload: dict[str, object] = {
            "event_id": event.event_id,
            "op": event.op,
            "entity_pk": event.entity_pk,
            "source_ts_ms": event.source_ts_ms,
            "lsn": event.lsn,
            "amount_decimal": str(event.amount_decimal),
            "partition_key": event.partition_key,
        }
        return KafkaEnvelope(topic=self.topic, key=event.entity_pk, value=payload, headers=headers)

    def publish_batch(self, events: Sequence[CdcEvent]) -> int:
        """Publish a batch of validated CDC events partitioned by entity_pk."""
        envelopes = [self.to_envelope(ev) for ev in events]
        if self.dry_run:
            self._buffer.extend(envelopes)
            return len(envelopes)

        try:
            from kafka import KafkaProducer  # type: ignore[import-not-found]
        except ImportError as exc:
            raise RuntimeError(
                "kafka-python is required when RedpandaProducerAdapter(dry_run=False)."
            ) from exc

        producer = KafkaProducer(bootstrap_servers=self.bootstrap_servers)
        try:
            for env in envelopes:
                hdrs = [(k, v.encode("utf-8")) for k, v in env.headers.items()]
                producer.send(
                    env.topic,
                    key=env.key.encode("utf-8"),
                    value=json.dumps(env.value, separators=(",", ":")).encode("utf-8"),
                    headers=hdrs,
                )
            producer.flush()
        finally:
            producer.close()
        return len(envelopes)
