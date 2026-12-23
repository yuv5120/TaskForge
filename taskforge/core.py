from __future__ import annotations

import json
import os
import uuid
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import psycopg
import redis
from croniter import croniter
from psycopg.rows import dict_row

PRIORITIES = ('high', 'normal', 'low')
GROUP = 'taskforge-workers'


def utcnow():
    return datetime.now(timezone.utc)


def iso(value=None):
    return (value or utcnow()).astimezone(timezone.utc).isoformat(timespec='milliseconds')


def parse_time(value):
    parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if parsed.tzinfo is None:
        raise ValueError('Timestamp must include a time zone')
    return parsed.astimezone(timezone.utc)


def next_cron(expression, zone, after=None):
    local = (after or utcnow()).astimezone(ZoneInfo(zone))
    return croniter(expression, local).get_next(datetime).astimezone(timezone.utc)


def retry_delay(attempt):
    return min(2 ** attempt, 300)


SCHEMA = '''
CREATE TABLE IF NOT EXISTS jobs (
 id UUID PRIMARY KEY, name TEXT NOT NULL, kind TEXT NOT NULL, payload JSONB NOT NULL,
 schedule TEXT NOT NULL, interval_seconds INTEGER, cron TEXT, timezone TEXT NOT NULL DEFAULT 'UTC',
 priority TEXT NOT NULL DEFAULT 'normal', next_run_at TIMESTAMPTZ, enabled BOOLEAN NOT NULL DEFAULT true,
 max_attempts INTEGER NOT NULL DEFAULT 3, created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS runs (
 id UUID PRIMARY KEY, job_id UUID NOT NULL REFERENCES jobs(id), status TEXT NOT NULL,
 source TEXT NOT NULL, scheduled_for TIMESTAMPTZ, available_at TIMESTAMPTZ NOT NULL,
 idempotency_key TEXT, attempt_count INTEGER NOT NULL DEFAULT 0,
 lease_owner TEXT, lease_until TIMESTAMPTZ, started_at TIMESTAMPTZ, finished_at TIMESTAMPTZ,
 result JSONB, error TEXT, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 UNIQUE(job_id, scheduled_for), UNIQUE(job_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS runs_ready ON runs(status, available_at);
CREATE TABLE IF NOT EXISTS attempts (
 id BIGSERIAL PRIMARY KEY, run_id UUID NOT NULL REFERENCES runs(id), number INTEGER NOT NULL,
 status TEXT NOT NULL, started_at TIMESTAMPTZ NOT NULL, finished_at TIMESTAMPTZ,
 error TEXT, result JSONB, UNIQUE(run_id, number)
);
CREATE TABLE IF NOT EXISTS outbox (
 id BIGSERIAL PRIMARY KEY, run_id UUID NOT NULL REFERENCES runs(id), kind TEXT NOT NULL,
 priority TEXT NOT NULL, published_at TIMESTAMPTZ, created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox(id) WHERE published_at IS NULL;
CREATE TABLE IF NOT EXISTS worker_heartbeats (
 worker_id TEXT PRIMARY KEY, seen_at TIMESTAMPTZ NOT NULL, current_run UUID
);
'''


def clean(row):
    if row is None:
        return None
    result = dict(row)
    for key, value in result.items():
        if isinstance(value, uuid.UUID):
            result[key] = str(value)
        elif isinstance(value, datetime):
            result[key] = iso(value)
    return result


class Store:
    def __init__(self, dsn=None, redis_url=None, initialize=True):
        self.dsn = dsn or os.getenv('DATABASE_URL', 'postgresql://taskforge:taskforge@localhost:5432/taskforge')
        self.broker = redis.Redis.from_url(redis_url or os.getenv('REDIS_URL', 'redis://localhost:6379/0'), decode_responses=True)
        if initialize:
            self.init()

    def connect(self):
        return psycopg.connect(self.dsn, row_factory=dict_row)

    def init(self):
        with self.connect() as db:
            db.execute(SCHEMA)

    def rows(self, sql, args=()):
        with self.connect() as db:
            return [clean(r) for r in db.execute(sql, args).fetchall()]

    def create_job(self, *, name, kind, payload, schedule, next_run_at=None,
                   interval_seconds=None, cron=None, timezone_name='UTC', priority='normal', max_attempts=3):
        job_id = str(uuid.uuid4())
        with self.connect() as db:
            db.execute('''INSERT INTO jobs (id,name,kind,payload,schedule,interval_seconds,cron,timezone,
                priority,next_run_at,max_attempts) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)''',
                (job_id, name, kind, json.dumps(payload), schedule, interval_seconds, cron,
                 timezone_name, priority, next_run_at, max_attempts))
        return self.get_job(job_id)

    def list_jobs(self):
        return self.rows('SELECT * FROM jobs ORDER BY created_at DESC')

    def get_job(self, job_id):
        rows = self.rows('SELECT * FROM jobs WHERE id=%s', (job_id,))
        return rows[0] if rows else None

    def set_job_enabled(self, job_id, enabled):
        with self.connect() as db:
            return db.execute('UPDATE jobs SET enabled=%s WHERE id=%s', (enabled, job_id)).rowcount > 0

    def _insert_run(self, db, job_id, source, available_at, scheduled_for=None, idempotency_key=None):
        run_id = str(uuid.uuid4())
        row = db.execute('''INSERT INTO runs (id,job_id,status,source,available_at,scheduled_for,idempotency_key)
            VALUES (%s,%s,'queued',%s,%s,%s,%s) ON CONFLICT DO NOTHING RETURNING id''',
            (run_id, job_id, source, available_at, scheduled_for, idempotency_key)).fetchone()
        if row:
            db.execute('''INSERT INTO outbox (run_id,kind,priority)
                SELECT %s,'dispatch',priority FROM jobs WHERE id=%s''', (run_id, job_id))
            return run_id
        if idempotency_key:
            found = db.execute('SELECT id FROM runs WHERE job_id=%s AND idempotency_key=%s',
                               (job_id, idempotency_key)).fetchone()
            if found:
                return str(found['id'])
        if scheduled_for:
            found = db.execute('SELECT id FROM runs WHERE job_id=%s AND scheduled_for=%s',
                               (job_id, scheduled_for)).fetchone()
            if found:
                return str(found['id'])
        raise RuntimeError('Could not enqueue run')

    def enqueue(self, job_id, *, source='manual', scheduled_for=None, idempotency_key=None, available_at=None):
        with self.connect() as db:
            run_id = self._insert_run(db, job_id, source, available_at or utcnow(),
                                      scheduled_for, idempotency_key)
        return self.get_run(run_id)

    def schedule_due(self, now=None):
        now = now or utcnow()
        count = 0
        with self.connect() as db:
            rows = db.execute('''SELECT * FROM jobs WHERE enabled=true AND next_run_at<=%s
                ORDER BY next_run_at LIMIT 100 FOR UPDATE SKIP LOCKED''', (now,)).fetchall()
            for job in rows:
                due = job['next_run_at']
                self._insert_run(db, job['id'], 'schedule', due, due)
                if job['schedule'] == 'interval':
                    step = timedelta(seconds=job['interval_seconds'])
                    next_due = due + step
                    if next_due <= now:
                        next_due += step * (int((now - next_due) / step) + 1)
                elif job['schedule'] == 'cron':
                    next_due = next_cron(job['cron'], job['timezone'], now)
                else:
                    next_due = None
                db.execute('UPDATE jobs SET next_run_at=%s, enabled=%s WHERE id=%s',
                           (next_due, next_due is not None, job['id']))
                count += 1
        return count

    def dispatch_outbox(self, limit=100):
        count = 0
        with self.connect() as db:
            rows = db.execute('''SELECT o.* FROM outbox o JOIN runs r ON r.id=o.run_id WHERE o.published_at IS NULL
                AND (o.kind='dead_letter' OR (r.status='queued' AND r.available_at<=now()))
                ORDER BY o.id LIMIT %s FOR UPDATE OF o SKIP LOCKED''', (limit,)).fetchall()
            for row in rows:
                stream = 'taskforge:dlq' if row['kind'] == 'dead_letter' else f"taskforge:queue:{row['priority']}"
                self.broker.xadd(stream, {'run_id': str(row['run_id'])})
                db.execute('UPDATE outbox SET published_at=now() WHERE id=%s', (row['id'],))
                count += 1
        return count

    def ensure_groups(self):
        for priority in PRIORITIES:
            try:
                self.broker.xgroup_create(f'taskforge:queue:{priority}', GROUP, id='0', mkstream=True)
            except redis.exceptions.ResponseError as exc:
                if 'BUSYGROUP' not in str(exc):
                    raise

    def claim(self, run_id, owner, lease_seconds=45):
        with self.connect() as db:
            row = db.execute('''SELECT r.*,j.max_attempts FROM runs r JOIN jobs j ON j.id=r.job_id
                WHERE r.id=%s FOR UPDATE OF r''', (run_id,)).fetchone()
            if not row or row['status'] != 'queued' or row['available_at'] > utcnow():
                return None
            number = row['attempt_count'] + 1
            if number > row['max_attempts']:
                return None
            db.execute('''UPDATE runs SET status='running',attempt_count=%s,lease_owner=%s,
                lease_until=now()+(%s * interval '1 second'),started_at=COALESCE(started_at,now())
                WHERE id=%s''', (number, owner, lease_seconds, run_id))
            db.execute('''INSERT INTO attempts (run_id,number,status,started_at)
                VALUES (%s,%s,'running',now())''', (run_id, number))
        return self.get_run(run_id)

    def heartbeat(self, owner, run_id=None, lease_seconds=45):
        with self.connect() as db:
            db.execute('''INSERT INTO worker_heartbeats (worker_id,seen_at,current_run)
                VALUES (%s,now(),%s) ON CONFLICT (worker_id) DO UPDATE
                SET seen_at=now(),current_run=EXCLUDED.current_run''', (owner, run_id))
            if run_id:
                db.execute('''UPDATE runs SET lease_until=now()+(%s * interval '1 second')
                    WHERE id=%s AND status='running' AND lease_owner=%s''',
                    (lease_seconds, run_id, owner))

    def finish(self, run_id, owner, *, result=None, error=None):
        with self.connect() as db:
            row = db.execute('''SELECT r.*,j.max_attempts,j.priority FROM runs r
                JOIN jobs j ON j.id=r.job_id WHERE r.id=%s FOR UPDATE OF r''', (run_id,)).fetchone()
            if not row or row['status'] != 'running' or row['lease_owner'] != owner or row['lease_until'] < utcnow():
                return False
            success = error is None
            final = success or row['attempt_count'] >= row['max_attempts']
            status = 'succeeded' if success else ('failed' if final else 'queued')
            available = utcnow() if final else utcnow() + timedelta(seconds=retry_delay(row['attempt_count']))
            db.execute('''UPDATE attempts SET status=%s,finished_at=now(),error=%s,result=%s
                WHERE run_id=%s AND number=%s''',
                ('succeeded' if success else 'failed', error, json.dumps(result) if result is not None else None,
                 run_id, row['attempt_count']))
            db.execute('''UPDATE runs SET status=%s,available_at=%s,lease_owner=NULL,lease_until=NULL,
                finished_at=%s,result=%s,error=%s WHERE id=%s''',
                (status, available, utcnow() if final else None,
                 json.dumps(result) if result is not None else None, error, run_id))
            if not success:
                db.execute('INSERT INTO outbox (run_id,kind,priority) VALUES (%s,%s,%s)',
                           (run_id, 'dead_letter' if final else 'dispatch', row['priority']))
        return True

    def recover_expired(self, limit=100):
        count = 0
        with self.connect() as db:
            rows = db.execute('''SELECT r.*,j.max_attempts,j.priority FROM runs r JOIN jobs j ON j.id=r.job_id
                WHERE r.status='running' AND r.lease_until<now()
                LIMIT %s FOR UPDATE OF r SKIP LOCKED''', (limit,)).fetchall()
            for row in rows:
                final = row['attempt_count'] >= row['max_attempts']
                db.execute('''UPDATE attempts SET status='interrupted',finished_at=now(),error='Worker lease expired'
                    WHERE run_id=%s AND number=%s AND status='running' ''', (row['id'],row['attempt_count']))
                db.execute('''UPDATE runs SET status=%s,lease_owner=NULL,lease_until=NULL,
                    available_at=now(),finished_at=%s,error='Worker lease expired' WHERE id=%s''',
                    ('failed' if final else 'queued', utcnow() if final else None, row['id']))
                db.execute('INSERT INTO outbox (run_id,kind,priority) VALUES (%s,%s,%s)',
                           (row['id'], 'dead_letter' if final else 'dispatch', row['priority']))
                count += 1
        return count

    def list_runs(self, *, job_id=None, limit=100, status=None):
        clauses, args = [], []
        if job_id:
            clauses.append('r.job_id=%s'); args.append(job_id)
        if status:
            clauses.append('r.status=%s'); args.append(status)
        where = 'WHERE ' + ' AND '.join(clauses) if clauses else ''
        return self.rows(f'''SELECT r.*,j.name AS job_name,j.kind AS job_kind,j.priority
            FROM runs r JOIN jobs j ON j.id=r.job_id {where}
            ORDER BY r.created_at DESC LIMIT %s''', (*args, limit))

    def get_run(self, run_id):
        rows = self.rows('''SELECT r.*,j.name AS job_name,j.kind AS job_kind,j.priority
            FROM runs r JOIN jobs j ON j.id=r.job_id WHERE r.id=%s''', (run_id,))
        return rows[0] if rows else None

    def attempts(self, run_id):
        return self.rows('SELECT * FROM attempts WHERE run_id=%s ORDER BY number', (run_id,))

    def retry(self, run_id):
        with self.connect() as db:
            row = db.execute('SELECT job_id,status FROM runs WHERE id=%s', (run_id,)).fetchone()
            if not row or row['status'] != 'failed':
                return None
            new_id = self._insert_run(db, row['job_id'], 'retry', utcnow())
        return self.get_run(new_id)

    def stats(self):
        counts = {key: 0 for key in ('queued','running','succeeded','failed')}
        for row in self.rows('SELECT status,count(*) AS count FROM runs GROUP BY status'):
            counts[row['status']] = row['count']
        with self.connect() as db:
            jobs = db.execute('SELECT count(*) AS n FROM jobs').fetchone()['n']
            alive = db.execute("SELECT count(*) AS n FROM worker_heartbeats WHERE seen_at>now()-interval '15 seconds'").fetchone()['n']
            dead_letters = db.execute("SELECT count(*) AS n FROM runs WHERE status='failed'").fetchone()['n']
        depth = {p: self.broker.xlen(f'taskforge:queue:{p}') for p in PRIORITIES}
        return {'jobs': jobs, 'runs': counts, 'workers_alive': alive,
                'dead_letters': dead_letters, 'streams': depth}

    def workers(self):
        rows = self.rows('SELECT * FROM worker_heartbeats ORDER BY seen_at DESC')
        for row in rows:
            row['alive'] = parse_time(row['seen_at']) > utcnow() - timedelta(seconds=15)
        return rows


def new_owner():
    return f"worker-{os.getpid()}-{uuid.uuid4().hex[:8]}"
