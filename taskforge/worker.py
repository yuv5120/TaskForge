from __future__ import annotations

import argparse
import csv
import io
import logging
import os
import signal
import threading
import time
from urllib.parse import urlparse

import httpx

from .core import GROUP, PRIORITIES, Store, new_owner

log = logging.getLogger('taskforge.worker')


def execute(store: Store, run: dict) -> dict:
    job = store.get_job(run['job_id'])
    if job is None:
        raise RuntimeError('Job was deleted')
    payload = job['payload']
    if job['kind'] == 'demo':
        delay = min(float(payload.get('delay_seconds', 1)), 10)
        time.sleep(max(0, delay))
        if run['attempt_count'] <= int(payload.get('fail_first_attempts', 0)):
            raise RuntimeError('Simulated upstream timeout. Open this run to inspect retry history.')
        return {'message': payload.get('message', 'Demo job completed'), 'attempt': run['attempt_count']}
    if job['kind'] == 'report':
        records = store.list_runs(limit=1000)
        output = io.StringIO()
        writer = csv.writer(output)
        writer.writerow(['run_id', 'job', 'status', 'attempts', 'created_at'])
        for item in records:
            writer.writerow([item['id'], item['job_name'], item['status'], item['attempt_count'], item['created_at']])
        return {'message': f'Generated a report of {len(records)} recent runs', 'csv': output.getvalue()}
    if job['kind'] == 'webhook':
        url = str(payload['url'])
        parsed = urlparse(url)
        allowed = {host.strip().lower() for host in os.getenv('TASKFORGE_ALLOWED_HOSTS', 'localhost,127.0.0.1,api').split(',')}
        if parsed.hostname not in allowed or parsed.scheme not in ('http', 'https'):
            raise RuntimeError('Webhook host is not in TASKFORGE_ALLOWED_HOSTS')
        if parsed.scheme != 'https' and parsed.hostname not in ('localhost', '127.0.0.1', 'api'):
            raise RuntimeError('Non-local webhook targets require HTTPS')
        with httpx.Client(timeout=15, follow_redirects=False) as client:
            response = client.post(url, json=payload.get('body', {}),
                headers={'Idempotency-Key': run['id'], 'User-Agent': 'TaskForge/2.0'})
            response.raise_for_status()
        return {'message': 'Webhook delivered', 'status_code': response.status_code,
                'response_excerpt': response.text[:500]}
    raise RuntimeError(f"Unsupported job type: {job['kind']}")


def process_message(store, owner, stream, message_id, fields, active):
    run_id = fields['run_id']
    run = store.claim(run_id, owner)
    if not run:
        # A stale or duplicate dispatch is safe to acknowledge: the database owns run state.
        store.broker.xack(stream, GROUP, message_id)
        store.broker.xdel(stream, message_id)
        return False
    active['run_id'] = run_id
    try:
        try:
            result = execute(store, run)
            committed = store.finish(run_id, owner, result=result)
        except Exception as exc:
            committed = store.finish(run_id, owner, error=str(exc)[:1000])
            log.warning('Run %s failed: %s', run_id, exc)
        if committed:
            store.broker.xack(stream, GROUP, message_id)
            store.broker.xdel(stream, message_id)
        else:
            log.warning('Run %s lease was lost; leaving message pending for recovery', run_id)
    finally:
        active['run_id'] = None
    return True


def main():
    parser = argparse.ArgumentParser(description='TaskForge Redis Streams worker')
    parser.add_argument('--once', action='store_true')
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    store = Store()
    store.ensure_groups()
    owner = new_owner()
    stop = threading.Event()
    active = {'run_id': None}
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())

    def pulse():
        while not stop.is_set() or active['run_id']:
            try:
                store.heartbeat(owner, active['run_id'])
            except Exception:
                log.exception('Heartbeat failed')
            stop.wait(5)

    thread = threading.Thread(target=pulse, daemon=True)
    thread.start()
    # Weighted polling serves every priority while favoring higher priorities.
    cycle = ('high', 'high', 'high', 'high', 'normal', 'normal', 'low')
    cursor = 0
    idle_ticks = 0
    log.info('Worker %s started', owner)
    while not stop.is_set():
        try:
            priority = cycle[cursor % len(cycle)]
            cursor += 1
            stream = f'taskforge:queue:{priority}'
            messages = store.broker.xreadgroup(GROUP, owner, {stream: '>'}, count=1, block=250)
            if messages:
                idle_ticks = 0
                for key, entries in messages:
                    for message_id, fields in entries:
                        process_message(store, owner, key, message_id, fields, active)
                        if args.once:
                            stop.set()
            else:
                idle_ticks += 1
                if idle_ticks >= 20:
                    if args.once:
                        stop.set()
                        break
                    idle_ticks = 0
                    for priority in PRIORITIES:
                        stream = f'taskforge:queue:{priority}'
                        claimed = store.broker.xautoclaim(stream, GROUP, owner, min_idle_time=60000,
                                                          start_id='0-0', count=10)
                        for message_id, fields in claimed[1]:
                            process_message(store, owner, stream, message_id, fields, active)
        except Exception:
            log.exception('Worker loop failed')
            stop.wait(1)
    thread.join(timeout=6)
    store.heartbeat(owner)
    log.info('Worker %s stopped', owner)


if __name__ == '__main__':
    main()
