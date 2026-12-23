import os
from datetime import timedelta
from urllib.parse import urlparse

import pytest

if not os.getenv('TASKFORGE_INTEGRATION'):
    pytest.skip('Set TASKFORGE_INTEGRATION=1 with PostgreSQL and Redis running', allow_module_level=True)

from taskforge.core import GROUP, Store, utcnow
from taskforge.worker import process_message


@pytest.fixture
def store():
    dsn = os.getenv('DATABASE_URL', '')
    redis_url = os.getenv('REDIS_URL', '')
    if not urlparse(dsn).path.lstrip('/').startswith('taskforge_test'):
        pytest.fail('Integration tests require a taskforge_test database')
    if urlparse(redis_url).path != '/15':
        pytest.fail('Integration tests require Redis database 15')
    s = Store(dsn, redis_url)
    s.broker.flushdb()
    s.ensure_groups()
    with s.connect() as db:
        db.execute('TRUNCATE outbox,attempts,runs,jobs,worker_heartbeats RESTART IDENTITY CASCADE')
    return s


def job(store, **kwargs):
    options = dict(name='Demo', kind='demo', payload={'delay_seconds': 0}, schedule='manual')
    options.update(kwargs)
    return store.create_job(**options)


def deliver(store, run_id, owner='test-worker'):
    store.dispatch_outbox()
    job_row = store.get_job(store.get_run(run_id)['job_id'])
    stream = f"taskforge:queue:{job_row['priority']}"
    messages = store.broker.xreadgroup(GROUP, owner, {stream: '>'}, count=1)
    assert messages
    key, entries = messages[0]
    message_id, fields = entries[0]
    process_message(store, owner, key, message_id, fields, {'run_id': None})


def test_idempotency_retry_and_dead_letter(store):
    j = job(store, max_attempts=2, payload={'delay_seconds': 0, 'fail_first_attempts': 2})
    first = store.enqueue(j['id'], idempotency_key='request-1')
    duplicate = store.enqueue(j['id'], idempotency_key='request-1')
    assert first['id'] == duplicate['id']
    deliver(store, first['id'])
    assert store.get_run(first['id'])['status'] == 'queued'
    assert store.dispatch_outbox() == 0  # backoff is enforced before publish
    with store.connect() as db:
        db.execute('UPDATE runs SET available_at=now()-interval \'1 second\' WHERE id=%s', (first['id'],))
    deliver(store, first['id'])
    assert store.get_run(first['id'])['status'] == 'failed'
    store.dispatch_outbox()
    assert store.broker.xlen('taskforge:dlq') == 1
    assert [a['status'] for a in store.attempts(first['id'])] == ['failed','failed']


def test_lease_recovery_rejects_stale_owner(store):
    j = job(store)
    run = store.enqueue(j['id'])
    claimed = store.claim(run['id'], 'old')
    assert claimed['attempt_count'] == 1
    with store.connect() as db:
        db.execute('UPDATE runs SET lease_until=now()-interval \'1 second\' WHERE id=%s', (run['id'],))
    assert store.recover_expired() == 1
    assert store.finish(run['id'], 'old', result={'wrong': True}) is False
    claimed = store.claim(run['id'], 'new')
    assert claimed['attempt_count'] == 2
    assert store.finish(run['id'], 'new', result={'ok': True}) is True
    assert store.get_run(run['id'])['status'] == 'succeeded'


def test_due_schedule_and_priority(store):
    due = utcnow() - timedelta(seconds=1)
    j = job(store, schedule='interval', interval_seconds=60, next_run_at=due, priority='high')
    assert store.schedule_due() == 1
    assert store.schedule_due() == 0
    run = store.list_runs(job_id=j['id'])[0]
    assert run['priority'] == 'high'
    store.dispatch_outbox()
    assert store.broker.xlen('taskforge:queue:high') == 1


def test_duplicate_stream_delivery_executes_once(store):
    j = job(store)
    run = store.enqueue(j['id'])
    store.dispatch_outbox()
    stream = 'taskforge:queue:normal'
    store.broker.xadd(stream, {'run_id': run['id']})
    for _ in range(2):
        key, entries = store.broker.xreadgroup(GROUP, 'worker-a', {stream: '>'}, count=1)[0]
        message_id, fields = entries[0]
        process_message(store, 'worker-a', key, message_id, fields, {'run_id': None})
    assert store.get_run(run['id'])['status'] == 'succeeded'
    assert len(store.attempts(run['id'])) == 1
    assert store.broker.xlen(stream) == 0


def test_crash_recovery_requeues_run(store):
    j = job(store)
    run = store.enqueue(j['id'])
    store.dispatch_outbox()
    stream = 'taskforge:queue:normal'
    store.broker.xreadgroup(GROUP, 'crashed-worker', {stream: '>'}, count=1)
    store.claim(run['id'], 'crashed-worker')
    with store.connect() as db:
        db.execute("UPDATE runs SET lease_until=now()-interval '1 second' WHERE id=%s", (run['id'],))
    assert store.recover_expired() == 1
    deliver(store, run['id'], owner='replacement-worker')
    assert store.get_run(run['id'])['status'] == 'succeeded'
    assert [a['status'] for a in store.attempts(run['id'])] == ['interrupted', 'succeeded']
