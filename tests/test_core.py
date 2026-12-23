from datetime import datetime, timezone

from taskforge.core import next_cron, parse_time, retry_delay
from taskforge.ai import redact


def test_retry_backoff_is_bounded():
    assert [retry_delay(n) for n in (1, 2, 3, 10)] == [2, 4, 8, 300]


def test_time_zone_required():
    try:
        parse_time('2026-01-01T00:00:00')
        assert False
    except ValueError:
        pass


def test_cron_timezone():
    now = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)
    assert next_cron('0 9 * * *', 'Asia/Kolkata', now) == datetime(2026, 1, 1, 3, 30, tzinfo=timezone.utc)


def test_ai_redaction():
    assert 'my-secret' not in redact('token=my-secret user@example.com')
    assert 'user@example.com' not in redact('token=my-secret user@example.com')
