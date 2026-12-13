#!/usr/bin/env python3
"""Send one selected vacancy per Kafka record; delivery errors fail the run."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import time

from confluent_kafka import Producer
from common import HW7, encode, log, now, validate_vacancy


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--bootstrap", default="127.0.0.1:19092")
    p.add_argument("--input", type=Path, default=HW7 / "data/batch.jsonl")
    p.add_argument("--topic", default="vacancies")
    p.add_argument("--interval", type=float, default=0)
    args = p.parse_args()
    records = [json.loads(line) for line in args.input.read_text(encoding="utf-8").splitlines() if line.strip()]
    if len({r["vacancy_id"] for r in records}) != len(records):
        raise ValueError("Input batch contains duplicate vacancy IDs")
    producer = Producer({"bootstrap.servers": args.bootstrap, "enable.idempotence": True,
                         "acks": "all", "client.id": "hw7-producer"})
    errors, delivered = [], []

    def callback(error, message):
        if error:
            errors.append(str(error))
            log("delivery_failed", error=str(error))
        else:
            delivered.append(message.offset())
            log("sent", vacancy_id=int(message.key()), topic=message.topic(),
                partition=message.partition(), offset=message.offset(), delivered=len(delivered))

    log("producer_started", count=len(records), topic=args.topic, bootstrap=args.bootstrap)
    for row in records:
        record = validate_vacancy({**row, "sent_at": now()})
        while True:
            try:
                producer.produce(args.topic, key=str(record["vacancy_id"]), value=encode(record),
                                 partition=0, on_delivery=callback)
                break
            except BufferError:
                producer.poll(0.1)
        producer.poll(0)
        if args.interval:
            time.sleep(args.interval)
    remaining = producer.flush(60)
    if errors or remaining or len(delivered) != len(records):
        raise RuntimeError(f"Incomplete Kafka delivery: errors={errors}, remaining={remaining}, delivered={len(delivered)}")
    log("producer_complete", sent=len(delivered), first_offset=min(delivered) if delivered else None,
        last_offset=max(delivered) if delivered else None)


if __name__ == "__main__":
    main()
