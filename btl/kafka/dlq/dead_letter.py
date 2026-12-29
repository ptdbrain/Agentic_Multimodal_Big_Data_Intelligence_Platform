import sys
import json
from pathlib import Path
from datetime import datetime, timezone
from typing import Dict, Any, List, Optional

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(REPO_ROOT))

from config.settings import settings


class DeadLetterQueueHandler:
    """Durable Dead Letter Queue (DLQ) handler for schema and pipeline failures.
    Ensures malformed records are permanently recorded in Kafka 'dead-letter' topic
    or durable Bronze Data Lake storage.
    Strictly forbids swallowing errors when DLQ persistence fails.
    """

    def __init__(self, bootstrap_servers: Optional[str] = None):
        self.bootstrap_servers = bootstrap_servers or settings.kafka.bootstrap_servers
        self.topic = "dead-letter"
        self._producer = None
        self._init_attempted = False
        self.audit_records: List[Dict[str, Any]] = []
        self.simulate_failure: bool = False

    @property
    def producer(self):
        if settings.is_local_mode:
            return None
        if not self._init_attempted and self._producer is None:
            self._init_attempted = True
            try:
                from kafka import KafkaProducer
                if KafkaProducer:
                    self._producer = KafkaProducer(
                        bootstrap_servers=self.bootstrap_servers,
                        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                        key_serializer=lambda k: str(k).encode("utf-8") if k else None,
                        request_timeout_ms=1000,
                        max_block_ms=1000,
                        retries=2,
                    )
            except Exception:
                self._producer = None
        return self._producer

    def send_to_dlq(
        self,
        error_type: str,
        source_topic: str,
        partition: int,
        offset: int,
        payload: Any,
        errors: List[str],
        timestamp: Optional[str] = None
    ) -> Dict[str, Any]:
        """Routes a rejected record to the durable Dead Letter Queue.
        Raises RuntimeError if DLQ persistence fails ("nếu DLQ hỏng thì không được bỏ qua lỗi").
        """
        if self.simulate_failure:
            raise RuntimeError(f"DLQ delivery failed: simulated storage failure for {source_topic}[{partition}]@{offset}")

        import base64

        safe_payload = (
            {"raw_bytes_b64": base64.b64encode(bytes(payload)).decode("ascii")}
            if isinstance(payload, (bytes, bytearray, memoryview))
            else payload
        )

        dlq_record = {
            "error_type": error_type,
            "source_topic": source_topic,
            "partition": int(partition),
            "offset": int(offset),
            "payload": safe_payload,
            "errors": errors,
            "timestamp": timestamp or datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        }

        kafka_persisted = False
        storage_persisted = False
        kafka_err = None
        storage_err = None

        # 1. Attempt delivery to real Kafka 'dead-letter' topic (only in integration/production modes)
        if self.producer and not settings.is_local_mode:
            try:
                future = self.producer.send(self.topic, value=dlq_record)
                future.get(timeout=1.5)
                kafka_persisted = True
            except Exception as e:
                kafka_err = e
                self.close()
                self._init_attempted = False
                print(f"[DLQ Warning] Kafka DLQ send failed ({e}), relying on durable Bronze storage.")

        # 2. Always mirror durably to Data Lake storage (MinIO or explicit Local) so scripts/replay_dlq.py can inspect & replay
        try:
            from storage.storage_manager import storage
            storage.write_bronze_json(self.topic, [dlq_record])
            storage_persisted = True
        except Exception as err:
            storage_err = err
            if not kafka_persisted:
                err_detail = f"Kafka error: {kafka_err}; Storage error: {storage_err}"
                raise RuntimeError(f"CRITICAL: Failed to durably store DLQ record ({err_detail}). Cannot drop error!") from err
            print(f"[DLQ Warning] Kafka DLQ succeeded but lake mirror failed ({storage_err}).")

        self.audit_records.append(dlq_record)
        if len(self.audit_records) > 10000:
            del self.audit_records[:-10000]
        return dlq_record

    def flush(self):
        if self.producer:
            try:
                self.producer.flush()
            except Exception:
                pass

    def close(self):
        if self._producer is not None:
            try:
                self._producer.close()
            except Exception:
                pass
            self._producer = None

    def clear(self):
        self.audit_records.clear()
        self.simulate_failure = False
        self.close()
        self._init_attempted = False


DLQHandler = DeadLetterQueueHandler
dlq_handler = DeadLetterQueueHandler()
