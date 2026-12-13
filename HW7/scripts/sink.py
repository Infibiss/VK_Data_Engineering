#!/usr/bin/env python3
"""Append committed answers to Iceberg before committing Kafka offsets."""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
from pathlib import Path
import signal
import time

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition
import pyarrow as pa
from common import CATALOG_DB, HW7, arrow_schema, catalog, log, validate_answer


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--bootstrap", default="127.0.0.1:19092")
    p.add_argument("--topic", default="answers")
    p.add_argument("--group", default="hw7-sink")
    p.add_argument("--catalog-db", type=Path, default=CATALOG_DB)
    p.add_argument("--table", default="hw7.answers")
    p.add_argument("--expected", type=int, default=150)
    p.add_argument("--batch-size", type=int, default=5)
    p.add_argument("--flush-seconds", type=float, default=15)
    args = p.parse_args()
    if args.batch_size < 1:
        p.error("--batch-size must be positive")
    lock_id = hashlib.sha256(f"{args.catalog_db.resolve()}:{args.table}".encode()).hexdigest()[:16]
    lock_dir = HW7 / ".runtime"
    lock_dir.mkdir(parents=True, exist_ok=True)
    lock = (lock_dir / f"sink-{lock_id}.lock").open("a")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        raise RuntimeError("Another sink is writing this Iceberg table")
    table = catalog(args.catalog_db).load_table(args.table)

    def persisted_ids():
        table.refresh()
        return set(table.scan(selected_fields=("vacancy_id",)).to_arrow()["vacancy_id"].to_pylist())

    existing = persisted_ids()
    stopping = False

    def stop(signum, frame):
        nonlocal stopping
        stopping = True
        log("sink_stop_requested", signal=signum)

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    consumer = Consumer({"bootstrap.servers": args.bootstrap, "group.id": args.group,
                         "client.id": "hw7-iceberg-sink", "enable.auto.commit": False,
                         "enable.auto.offset.store": False, "auto.offset.reset": "earliest",
                         "isolation.level": "read_committed", "max.poll.interval.ms": 900000})
    consumer.subscribe([args.topic])
    pending, pending_ids, offsets = [], set(), {}
    last_flush = time.monotonic()
    consumed = 0

    def flush_batch():
        nonlocal existing, pending, pending_ids, offsets, last_flush
        if not offsets:
            return
        while True:
            try:
                existing = persisted_ids()
                novel = [row for row in pending if row["vacancy_id"] not in existing]
                if novel:
                    table.append(pa.Table.from_pylist(novel, schema=arrow_schema()))
                existing = persisted_ids()
                if not pending_ids.issubset(existing):
                    raise RuntimeError("Iceberg append did not persist every pending ID")
                break
            except Exception as error:
                log("iceberg_retry", error=str(error), pending=len(pending), persisted=len(existing))
                time.sleep(2)
        committed = consumer.commit(offsets=[TopicPartition(topic, partition, offset)
                                            for (topic, partition), offset in offsets.items()], asynchronous=False)
        snapshot = table.current_snapshot()
        log("sink_committed", inserted=len(novel), deduplicated=len(pending) - len(novel),
            total_persisted=len(existing), vacancy_ids=[row["vacancy_id"] for row in novel],
            committed_offsets=[{"topic": item.topic, "partition": item.partition, "offset": item.offset} for item in committed],
            snapshot_id=snapshot.snapshot_id if snapshot else None)
        pending, pending_ids, offsets = [], set(), {}
        last_flush = time.monotonic()

    log("sink_started", group=args.group, table=args.table, catalog_db=str(args.catalog_db.resolve()),
        existing_rows=len(existing), batch_size=args.batch_size, expected=args.expected)
    try:
        while not stopping:
            message = consumer.poll(1)
            if message is None and len(existing) >= args.expected:
                assignment = consumer.assignment()
                positions = consumer.position(assignment) if assignment else []
                if positions and all(part.offset >= consumer.get_watermark_offsets(part, timeout=30)[1]
                                     for part in positions):
                    break
            if message is not None:
                if message.error():
                    if message.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    raise KafkaException(message.error())
                answer = validate_answer(json.loads(message.value()))
                identity = answer["vacancy_id"]
                if identity not in existing and identity not in pending_ids:
                    pending.append(answer)
                    pending_ids.add(identity)
                else:
                    log("sink_duplicate_skipped", vacancy_id=identity, answer_offset=message.offset())
                offsets[(message.topic(), message.partition())] = message.offset() + 1
                consumed += 1
            if offsets and (len(pending) >= args.batch_size or len(existing) + len(pending) >= args.expected
                            or time.monotonic() - last_flush >= args.flush_seconds):
                flush_batch()
        flush_batch()
    finally:
        consumer.close()
        fcntl.flock(lock, fcntl.LOCK_UN)
        lock.close()
    log("sink_complete", total_persisted=len(existing), consumed_this_run=consumed, expected=args.expected,
        complete=len(existing) == args.expected)


if __name__ == "__main__":
    main()
