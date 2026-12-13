#!/usr/bin/env python3
"""Read vacancies, call a separate HTTP backend, atomically publish and commit."""
from __future__ import annotations

import argparse
import json
import signal
import time
from urllib.request import Request, urlopen

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from common import encode, log, now, validate_answer, validate_vacancy


def infer(url, vacancy, timeout):
    body = {key: vacancy[key] for key in ("vacancy_id", "name", "description")}
    request = Request(url, data=encode(body), headers={"Content-Type": "application/json"}, method="POST")
    with urlopen(request, timeout=timeout) as response:
        result = json.load(response)
    if "vacancy_id" in result and result["vacancy_id"] != vacancy["vacancy_id"]:
        raise ValueError("Backend returned a different vacancy_id")
    answer = {"vacancy_id": vacancy["vacancy_id"], "grade": result["grade"],
              "work_format": result["work_format"], "model": result["model"],
              "answered_at": result.get("answered_at") or now()}
    return validate_answer(answer)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--bootstrap", default="127.0.0.1:19092")
    p.add_argument("--input-topic", default="vacancies")
    p.add_argument("--output-topic", default="answers")
    p.add_argument("--group", default="hw7-decision")
    p.add_argument("--transactional-id", default="hw7-decision-producer")
    p.add_argument("--backend", default="http://127.0.0.1:18770/decide")
    p.add_argument("--backend-timeout", type=float, default=300)
    p.add_argument("--retry-delay", type=float, default=2)
    p.add_argument("--expected", type=int, default=150, help="Stop after committing this input offset (one partition)")
    args = p.parse_args()
    stopping = False

    def stop(signum, frame):
        nonlocal stopping
        stopping = True
        log("decision_stop_requested", signal=signum)

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    consumer = Consumer({"bootstrap.servers": args.bootstrap, "group.id": args.group,
                         "client.id": "hw7-decision-consumer", "enable.auto.commit": False,
                         "enable.auto.offset.store": False, "auto.offset.reset": "earliest",
                         "isolation.level": "read_committed", "max.poll.interval.ms": 900000})
    producer = Producer({"bootstrap.servers": args.bootstrap, "client.id": "hw7-decision-producer",
                         "transactional.id": args.transactional_id, "enable.idempotence": True,
                         "acks": "all", "transaction.timeout.ms": 60000})
    assigned_offset = None

    def assigned(client, partitions):
        nonlocal assigned_offset
        offsets = client.committed(partitions, timeout=30)
        assigned_offset = max((x.offset for x in offsets), default=-1001)
        for partition in offsets:
            low, high = client.get_watermark_offsets(partition, timeout=30)
            log("decision_assigned", group=args.group, topic=partition.topic, partition=partition.partition,
                committed_offset=partition.offset, resume_offset=max(partition.offset, low),
                low_watermark=low, high_watermark=high)

    producer.init_transactions(60)
    consumer.subscribe([args.input_topic], on_assign=assigned)
    log("decision_started", group=args.group, transactional_id=args.transactional_id,
        backend=args.backend, expected=args.expected)
    processed, active_transaction = 0, False
    try:
        while not stopping:
            message = consumer.poll(1)
            if assigned_offset is not None and assigned_offset >= args.expected:
                log("decision_already_complete", committed_offset=assigned_offset, expected=args.expected)
                break
            if message is None:
                continue
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaException(message.error())
            vacancy = validate_vacancy(json.loads(message.value()))
            started = time.monotonic()
            log("decision_processing", vacancy_id=vacancy["vacancy_id"], input_offset=message.offset(), group=args.group)
            attempt = 0
            while not stopping:
                try:
                    answer = infer(args.backend, vacancy, args.backend_timeout)
                    break
                except Exception as error:
                    attempt += 1
                    log("backend_retry", vacancy_id=vacancy["vacancy_id"], input_offset=message.offset(),
                        attempt=attempt, error=str(error))
                    deadline = time.monotonic() + args.retry_delay
                    while not stopping and time.monotonic() < deadline:
                        time.sleep(0.1)
            if stopping:
                break
            delivery_errors, answer_offsets = [], []

            def delivered(error, result):
                if error:
                    delivery_errors.append(str(error))
                else:
                    answer_offsets.append(result.offset())

            producer.begin_transaction()
            active_transaction = True
            producer.produce(args.output_topic, partition=0, key=str(answer["vacancy_id"]),
                             value=encode(answer), on_delivery=delivered)
            producer.flush(30)
            if delivery_errors or not answer_offsets:
                raise RuntimeError(f"Answer delivery failed: {delivery_errors}")
            producer.send_offsets_to_transaction(
                [TopicPartition(message.topic(), message.partition(), message.offset() + 1)],
                consumer.consumer_group_metadata(), 30)
            while True:
                try:
                    producer.commit_transaction(30)
                    active_transaction = False
                    break
                except KafkaException as error:
                    if error.args[0].retriable():
                        log("transaction_commit_retry", input_offset=message.offset(), error=str(error))
                        continue
                    raise
            processed += 1
            assigned_offset = message.offset() + 1
            log("decision_processed", vacancy_id=answer["vacancy_id"], input_offset=message.offset(),
                committed_offset=assigned_offset, answer_offset=answer_offsets[0],
                processed_this_run=processed, duration_seconds=round(time.monotonic() - started, 4),
                grade=answer["grade"], work_format=answer["work_format"], model=answer["model"])
            if assigned_offset >= args.expected:
                break
    finally:
        if active_transaction:
            producer.abort_transaction(30)
        consumer.close()
        log("decision_stopped", group=args.group, processed_this_run=processed, committed_offset=assigned_offset)


if __name__ == "__main__":
    main()
