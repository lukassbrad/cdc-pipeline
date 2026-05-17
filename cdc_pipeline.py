"""
CDC Pipeline — Change Data Capture for PostgreSQL to data warehouse sync.

Streams row-level changes (INSERT/UPDATE/DELETE) via logical replication,
transforms them, and loads into a target store (BigQuery / Snowflake / S3).

Usage:
    python cdc_pipeline.py --config config.yaml
"""

import os
import json
import time
import logging
import argparse
import threading
from datetime import datetime, timezone
from dataclasses import dataclass, field
from typing import Iterator, Any, Callable, Optional

import psycopg2
import psycopg2.extras

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s — %(message)s",
)
log = logging.getLogger("cdc")


# ---------------------------------------------------------------------------
# Data model
# ---------------------------------------------------------------------------

@dataclass
class ChangeEvent:
    """A single row-level change from the source database."""
    operation: str          # "insert" | "update" | "delete"
    schema: str
    table: str
    before: Optional[dict]  # previous row image (None for inserts)
    after: Optional[dict]   # new row image (None for deletes)
    lsn: str                # Log Sequence Number — used for checkpointing
    committed_at: datetime
    extra_meta: dict = field(default_factory=dict)

    @property
    def key(self) -> str:
        return f"{self.schema}.{self.table}"

    def to_dict(self) -> dict:
        return {
            "op": self.operation,
            "schema": self.schema,
            "table": self.table,
            "before": self.before,
            "after": self.after,
            "lsn": self.lsn,
            "ts": self.committed_at.isoformat(),
        }


# ---------------------------------------------------------------------------
# Source: PostgreSQL logical replication (pgoutput plugin)
# ---------------------------------------------------------------------------

class PgCDCSource:
    """
    Streams changes from a PostgreSQL logical replication slot.

    Prerequisites on the Postgres side:
        ALTER SYSTEM SET wal_level = logical;
        SELECT pg_create_logical_replication_slot('brad_cdc', 'pgoutput');
        CREATE PUBLICATION brad_pub FOR TABLE orders, users, products;
    """

    PLUGIN = "pgoutput"

    def __init__(
        self,
        dsn: str,
        slot_name: str = "brad_cdc",
        publication: str = "brad_pub",
        poll_interval_ms: int = 200,
    ) -> None:
        self.dsn = dsn
        self.slot_name = slot_name
        self.publication = publication
        self.poll_interval = poll_interval_ms / 1000
        self._conn: Optional[psycopg2.extensions.connection] = None

    def connect(self) -> None:
        self._conn = psycopg2.connect(
            self.dsn,
            connection_factory=psycopg2.extras.LogicalReplicationConnection,
        )
        log.info("Connected to Postgres for logical replication")

    def stream(self, start_lsn: str = "0/0") -> Iterator[ChangeEvent]:
        """Yield ChangeEvent objects indefinitely."""
        if self._conn is None:
            self.connect()

        cursor = self._conn.cursor()
        cursor.start_replication(
            slot_name=self.slot_name,
            decode=True,
            start_lsn=start_lsn,
            options={"proto_version": "1", "publication_names": self.publication},
        )
        log.info("Replication stream started from LSN %s", start_lsn)

        for msg in cursor.read_message_generator(timeout=self.poll_interval):
            if msg is None:
                cursor.send_feedback(flush_lsn=cursor.wal_end)
                continue

            event = self._parse_message(msg)
            if event:
                yield event
                cursor.send_feedback(flush_lsn=msg.data_start)

    def _parse_message(self, msg) -> Optional[ChangeEvent]:
        """Parse pgoutput binary message into a ChangeEvent."""
        payload = json.loads(msg.payload) if isinstance(msg.payload, str) else {}
        action = payload.get("action", "")
        if action not in ("I", "U", "D"):
            return None

        op_map = {"I": "insert", "U": "update", "D": "delete"}
        return ChangeEvent(
            operation=op_map[action],
            schema=payload.get("schema", "public"),
            table=payload.get("table", ""),
            before=payload.get("identity"),
            after=payload.get("columns"),
            lsn=str(msg.data_start),
            committed_at=datetime.now(tz=timezone.utc),
        )

    def close(self) -> None:
        if self._conn:
            self._conn.close()
            self._conn = None


# ---------------------------------------------------------------------------
# Transform: pluggable pipeline step
# ---------------------------------------------------------------------------

Transform = Callable[[ChangeEvent], Optional[ChangeEvent]]


def filter_deleted(event: ChangeEvent) -> Optional[ChangeEvent]:
    """Drop hard-delete events (use soft-delete pattern instead)."""
    return None if event.operation == "delete" else event


def add_ingestion_timestamp(event: ChangeEvent) -> Optional[ChangeEvent]:
    """Stamp each record with when it entered the pipeline."""
    event.extra_meta["ingested_at"] = datetime.now(tz=timezone.utc).isoformat()
    return event


def flatten_jsonb_columns(event: ChangeEvent) -> Optional[ChangeEvent]:
    """Expand top-level JSONB columns into separate keys for columnar stores."""
    if event.after is None:
        return event
    flat = {}
    for k, v in event.after.items():
        if isinstance(v, dict):
            for sk, sv in v.items():
                flat[f"{k}__{sk}"] = sv
        else:
            flat[k] = v
    event.after = flat
    return event


# ---------------------------------------------------------------------------
# Sink: buffered batch writer (swappable for BigQuery / S3 / Kafka)
# ---------------------------------------------------------------------------

class BatchSink:
    """
    Buffers events and flushes them as a batch when the buffer fills or
    the flush interval expires — whichever comes first.
    """

    def __init__(
        self,
        flush_fn: Callable[[list[ChangeEvent]], None],
        max_batch_size: int = 500,
        flush_interval_s: float = 5.0,
    ) -> None:
        self._flush_fn = flush_fn
        self._max_batch = max_batch_size
        self._interval = flush_interval_s
        self._buffer: list[ChangeEvent] = []
        self._lock = threading.Lock()
        self._last_flush = time.monotonic()

    def write(self, event: ChangeEvent) -> None:
        with self._lock:
            self._buffer.append(event)
            if len(self._buffer) >= self._max_batch:
                self._flush_locked()

    def tick(self) -> None:
        """Call periodically to trigger time-based flushes."""
        with self._lock:
            if (
                self._buffer
                and time.monotonic() - self._last_flush >= self._interval
            ):
                self._flush_locked()

    def _flush_locked(self) -> None:
        batch = self._buffer[:]
        self._buffer.clear()
        self._last_flush = time.monotonic()
        log.info("Flushing %d events", len(batch))
        self._flush_fn(batch)

    def close(self) -> None:
        with self._lock:
            if self._buffer:
                self._flush_locked()


# ---------------------------------------------------------------------------
# Example sink implementations
# ---------------------------------------------------------------------------

def stdout_sink(batch: list[ChangeEvent]) -> None:
    """Dev/debug sink — prints JSON to stdout."""
    for ev in batch:
        print(json.dumps(ev.to_dict()))


def s3_sink_factory(bucket: str, prefix: str = "cdc/"):
    """Returns a sink function that appends newline-delimited JSON to S3."""
    import boto3
    s3 = boto3.client("s3")

    def _sink(batch: list[ChangeEvent]) -> None:
        ts = datetime.now(tz=timezone.utc).strftime("%Y/%m/%d/%H%M%S")
        key = f"{prefix}{ts}.json"
        body = "\n".join(json.dumps(e.to_dict()) for e in batch)
        s3.put_object(Bucket=bucket, Key=key, Body=body.encode())
        log.info("Wrote %d events to s3://%s/%s", len(batch), bucket, key)

    return _sink


# ---------------------------------------------------------------------------
# Pipeline orchestrator
# ---------------------------------------------------------------------------

class CDCPipeline:
    def __init__(
        self,
        source: PgCDCSource,
        transforms: list[Transform],
        sink: BatchSink,
        checkpoint_path: str = "/tmp/cdc_checkpoint.json",
    ) -> None:
        self.source = source
        self.transforms = transforms
        self.sink = sink
        self.checkpoint_path = checkpoint_path
        self._start_lsn = self._load_checkpoint()

    def _load_checkpoint(self) -> str:
        try:
            with open(self.checkpoint_path) as f:
                return json.load(f).get("lsn", "0/0")
        except FileNotFoundError:
            return "0/0"

    def _save_checkpoint(self, lsn: str) -> None:
        with open(self.checkpoint_path, "w") as f:
            json.dump({"lsn": lsn, "saved_at": datetime.now(tz=timezone.utc).isoformat()}, f)

    def run(self) -> None:
        log.info("Pipeline starting from LSN %s", self._start_lsn)
        try:
            for event in self.source.stream(start_lsn=self._start_lsn):
                # Apply transforms in sequence; None means drop
                result: Optional[ChangeEvent] = event
                for transform in self.transforms:
                    if result is None:
                        break
                    result = transform(result)

                if result is not None:
                    self.sink.write(result)

                # Time-based flush
                self.sink.tick()

                # Checkpoint every event (cheap — just a JSON write)
                self._save_checkpoint(event.lsn)

        except KeyboardInterrupt:
            log.info("Shutdown signal received")
        finally:
            self.sink.close()
            self.source.close()
            log.info("Pipeline shut down cleanly")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(description="PostgreSQL CDC Pipeline")
    parser.add_argument("--dsn", default=os.environ.get("PG_DSN", ""), help="Postgres DSN")
    parser.add_argument("--slot", default="brad_cdc", help="Replication slot name")
    parser.add_argument("--pub", default="brad_pub", help="Publication name")
    parser.add_argument("--sink", choices=["stdout", "s3"], default="stdout")
    parser.add_argument("--s3-bucket", default="", help="S3 bucket (if --sink=s3)")
    args = parser.parse_args()

    source = PgCDCSource(dsn=args.dsn, slot_name=args.slot, publication=args.pub)

    transforms: list[Transform] = [
        add_ingestion_timestamp,
        flatten_jsonb_columns,
    ]

    if args.sink == "s3":
        flush_fn = s3_sink_factory(args.s3_bucket)
    else:
        flush_fn = stdout_sink

    sink = BatchSink(flush_fn=flush_fn, max_batch_size=500, flush_interval_s=5)
    pipeline = CDCPipeline(source=source, transforms=transforms, sink=sink)
    pipeline.run()


if __name__ == "__main__":
    main()
