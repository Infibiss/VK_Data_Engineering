#!/usr/bin/env python3
import argparse
import csv
import json
from pathlib import Path
import signal
import subprocess
import sys
import time
from urllib.request import urlopen

from confluent_kafka import Consumer, TopicPartition
from common import HW7, ANSWER_FIELDS, catalog, log, validate_answer

ROOT = HW7.parent
PYTHON = sys.executable
COMPOSE = ['docker', 'compose', '-p', 'hw7', '-f', str(HW7 / 'compose.yaml')]


def events(path):
    if not path.exists():
        return []
    result = []
    for line in path.read_text().splitlines():
        try:
            result.append(json.loads(line))
        except json.JSONDecodeError:
            pass
    return result


def persisted():
    committed = [r for r in events(HW7 / 'logs/sink.log') if r.get('event') == 'sink_committed']
    return committed[-1]['total_persisted'] if committed else 0


def group_lag():
    client = Consumer({'bootstrap.servers': '127.0.0.1:19092', 'group.id': 'hw7-decision',
                       'enable.auto.commit': False})
    try:
        part = TopicPartition('vacancies', 0)
        high = client.get_watermark_offsets(part, timeout=10)[1]
        offset = client.committed([part], timeout=10)[0].offset
        return high, max(0, offset), high - max(0, offset)
    finally:
        client.close()


def capture_group(name):
    command = COMPOSE + ['exec', '-T', 'kafka', 'kafka-consumer-groups',
                         '--bootstrap-server', 'kafka:29092', '--describe', '--group', 'hw7-decision']
    result = subprocess.run(command, capture_output=True, text=True, timeout=45)
    (HW7 / 'logs' / name).write_text('$ kafka-consumer-groups --describe --group hw7-decision\n'
                                    + result.stdout + result.stderr)
    result.check_returncode()


def verify():
    batch = [json.loads(line) for line in (HW7 / 'data/batch.jsonl').read_text().splitlines()]
    expected = {r['vacancy_id'] for r in batch}
    table = catalog().load_table('hw7.answers')
    arrow = table.scan().to_arrow()
    answers = [validate_answer(r) for r in arrow.to_pylist()]
    ids = [r['vacancy_id'] for r in answers]
    assert len(answers) == len(set(ids)) == len(expected) == 150
    assert set(ids) == expected and arrow.column_names == ANSWER_FIELDS
    with (HW7 / 'results/answers.csv').open('w', encoding='utf-8', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=ANSWER_FIELDS)
        writer.writeheader()
        writer.writerows(sorted(answers, key=lambda r: r['vacancy_id'], reverse=True))
    client = Consumer({'bootstrap.servers': '127.0.0.1:19092', 'group.id': 'hw7-verification',
                       'enable.auto.commit': False, 'isolation.level': 'read_committed'})
    topic_answers = []
    try:
        client.assign([TopicPartition('answers', 0, 0)])
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            message = client.poll(1)
            if message is not None and not message.error():
                topic_answers.append(validate_answer(json.loads(message.value())))
                deadline = time.monotonic() + 3
    finally:
        client.close()
    keyed = lambda rows: {r['vacancy_id']: r for r in rows}
    assert len(topic_answers) == 150 and keyed(topic_answers) == keyed(answers)
    summary = {'expected': len(expected), 'iceberg_rows': len(answers), 'distinct_ids': len(set(ids)),
               'missing_ids': sorted(expected - set(ids)), 'unexpected_ids': sorted(set(ids) - expected),
               'duplicate_rows': len(ids) - len(set(ids)), 'committed_kafka_answers': len(topic_answers),
               'kafka_iceberg_equal': True, 'columns': arrow.column_names,
               'table': 'hw7.answers', 'catalog_name': 'hw6',
               'metadata_location': table.metadata_location, 'snapshots': len(table.snapshots())}
    (HW7 / 'results/verification.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2) + '\n')
    return summary


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--pause-seconds', type=float, default=120)
    args = parser.parse_args()
    if args.pause_seconds < 120:
        parser.error('Failure-test pause must be at least two minutes')
    table = catalog().load_table('hw7.answers')
    if table.scan().to_arrow().num_rows:
        raise RuntimeError('The test requires an empty hw7.answers table')
    high, offset, _ = group_lag()
    probe = Consumer({'bootstrap.servers': '127.0.0.1:19092', 'group.id': 'hw7-preflight',
                      'enable.auto.commit': False})
    try:
        answer_high = probe.get_watermark_offsets(TopicPartition('answers', 0), timeout=10)[1]
    finally:
        probe.close()
    if high or answer_high or offset:
        raise RuntimeError('The test requires empty Kafka topics and fresh group offsets')
    logs = HW7 / 'logs'
    handles, children = [], []

    def start(script, filename, *options):
        handle = (logs / filename).open('w')
        handles.append(handle)
        process = subprocess.Popen([PYTHON, str(HW7 / 'scripts' / script), *options],
                                   cwd=ROOT, stdout=handle, stderr=subprocess.STDOUT)
        children.append(process)
        return process

    metrics, stopped, resumed = [], False, False
    captured_running = False
    try:
        backend = start('backend.py', 'backend.log', '--delay', '1')
        for attempt in range(100):
            if backend.poll() is not None:
                raise RuntimeError('Backend exited; inspect backend.log')
            try:
                with urlopen('http://127.0.0.1:18770/health', timeout=1) as response:
                    assert response.status == 200
                break
            except OSError:
                time.sleep(0.1)
        else:
            raise TimeoutError('Backend not ready')
        sink = start('sink.py', 'sink.log')
        decision = start('decision_service.py', 'decision-before.log')
        started = time.monotonic()
        producer = start('producer.py', 'producer.log')
        if producer.wait(timeout=60):
            raise RuntimeError('Producer failed')
        capture_group('lag-start.log')
        next_sample = 0
        deadline = time.monotonic() + 900
        pause_start = pause_end = None
        stop_state = None
        while True:
            if time.monotonic() > deadline:
                raise TimeoutError('Streaming did not complete')
            total = persisted()
            elapsed = time.monotonic() - started
            if elapsed >= next_sample:
                high, offset, lag = group_lag()
                metric = {'elapsed_seconds': round(elapsed, 3), 'vacancies_high': high,
                          'decision_committed_offset': offset, 'consumer_group_lag': lag,
                          'iceberg_rows': total, 'end_to_end_lag': high - total}
                metrics.append(metric)
                log('metric', **metric)
                next_sample = elapsed + 10
            if not stopped and total >= 75:
                pause_start = time.monotonic()
                decision.send_signal(signal.SIGKILL)
                decision.wait(timeout=10)
                high, offset, lag = group_lag()
                stop_state = {'pid': decision.pid, 'signal': 'SIGKILL', 'returncode': decision.returncode,
                              'iceberg_rows': total, 'committed_offset': offset, 'group_lag': lag}
                capture_group('lag-stopped.log')
                log('decision_killed', **stop_state)
                stopped = True
            if stopped and not resumed and time.monotonic() - pause_start >= args.pause_seconds:
                capture_group('lag-before-restart.log')
                decision = start('decision_service.py', 'decision-after.log')
                pause_end = time.monotonic()
                log('decision_restarted', pid=decision.pid, pause_seconds=pause_end - pause_start)
                resumed = True
            if resumed and total >= 90 and not captured_running:
                capture_group('lag-running.log')
                captured_running = True
            if resumed and total == 150 and decision.poll() == 0 and sink.poll() == 0:
                break
            if sink.poll() is not None and sink.returncode != 0:
                raise RuntimeError('Sink failed')
            if decision.poll() is not None and decision.returncode != 0 and (not stopped or resumed):
                raise RuntimeError('Decision service failed')
            time.sleep(0.1)
        finished = time.monotonic()
        capture_group('lag-final.log')
        before = events(logs / 'decision-before.log')
        after = events(logs / 'decision-after.log')
        processed = [r for r in before + after if r.get('event') == 'decision_processed']
        assigned = next(r for r in after if r.get('event') == 'decision_assigned')
        first = next(r for r in after if r.get('event') == 'decision_processing')
        assert len(processed) == 150
        assert first['input_offset'] == assigned['resume_offset'] == stop_state['committed_offset']
        assert sorted(r['input_offset'] for r in processed) == list(range(150))
        processing_seconds = sum(r['duration_seconds'] for r in processed)
        pause_seconds = pause_end - pause_start
        elapsed = finished - started
        summary = {'sent': 150, 'processed': len(processed), 'model': 'regex-ru-en-v1',
                   'backend_delay_seconds': 1, 'elapsed_seconds_including_pause': elapsed,
                   'forced_pause_seconds': pause_seconds,
                   'sum_processing_seconds': processing_seconds,
                   'processing_vacancies_per_minute': 150 / processing_seconds * 60,
                   'overall_vacancies_per_minute': 150 / elapsed * 60,
                   'active_wall_vacancies_per_minute': 150 / (elapsed - pause_seconds) * 60,
                   'stop': stop_state, 'restart_assignment': assigned, 'restart_first_message': first,
                   'final_group_lag': group_lag()[2], 'samples': metrics}
        verification = verify()
        summary['verification'] = verification
        (HW7 / 'results/run_summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2) + '\n')
        with (HW7 / 'results/metrics.csv').open('w', encoding='utf-8', newline='') as stream:
            writer = csv.DictWriter(stream, fieldnames=list(metrics[0]))
            writer.writeheader()
            writer.writerows(metrics)
        log('completed', **{k: v for k, v in summary.items() if k != 'samples'})
    finally:
        for process in children:
            if process.poll() is None:
                process.terminate()
        for process in children:
            if process.poll() is None:
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
        for handle in handles:
            handle.close()


if __name__ == '__main__':
    main()
