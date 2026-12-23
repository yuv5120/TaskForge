from __future__ import annotations

import hmac
import os
from datetime import timedelta
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
from croniter import croniter
from prometheus_client import generate_latest, CONTENT_TYPE_LATEST
from fastapi.responses import Response
from typing import Any, Literal
from urllib.parse import urlparse

from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field, model_validator

from .ai import explain_failure
from .core import Store, iso, parse_time, utcnow, next_cron


class JobCreate(BaseModel):
    name: str = Field(min_length=3, max_length=80)
    kind: Literal["demo", "report", "webhook"]
    payload: dict[str, Any] = Field(default_factory=dict)
    schedule: Literal["manual", "once", "interval", "cron"] = "manual"
    priority: Literal["high", "normal", "low"] = "normal"
    cron: str | None = None
    timezone: str = "UTC"
    run_at: str | None = None
    interval_seconds: int | None = Field(default=None, ge=10, le=86400)
    max_attempts: int = Field(default=3, ge=1, le=8)

    @model_validator(mode="after")
    def validate_job(self):
        if self.schedule == "once":
            if not self.run_at:
                raise ValueError("run_at is required for one-time jobs")
            if parse_time(self.run_at) <= utcnow():
                raise ValueError("run_at must be in the future")
        if self.schedule == "cron":
            try:
                ZoneInfo(self.timezone)
                if not self.cron or not croniter.is_valid(self.cron):
                    raise ValueError("A valid cron expression is required")
            except ZoneInfoNotFoundError as exc:
                raise ValueError("Unknown timezone") from exc
        if self.schedule == "interval" and self.interval_seconds is None:
            raise ValueError("interval_seconds is required for interval jobs")
        if self.kind == "webhook":
            url = self.payload.get("url")
            parsed = urlparse(url) if isinstance(url, str) else None
            if not parsed or parsed.scheme not in ("http", "https") or not parsed.hostname:
                raise ValueError("A valid webhook URL is required")
            if not isinstance(self.payload.get("body", {}), dict):
                raise ValueError("Webhook body must be a JSON object")
        if self.kind == "demo":
            delay = self.payload.get("delay_seconds", 1)
            failures = self.payload.get("fail_first_attempts", 0)
            if not isinstance(delay, (int, float)) or not 0 <= delay <= 10:
                raise ValueError("Demo delay must be between 0 and 10 seconds")
            if not isinstance(failures, int) or not 0 <= failures <= 7:
                raise ValueError("Demo failures must be between 0 and 7")
        return self


def create_app(dsn: str | None = None) -> FastAPI:
    app = FastAPI(title="TaskForge", version="0.2.0")
    store = Store(dsn)
    app.state.store = store
    static = Path(__file__).with_name("static")
    app.mount("/static", StaticFiles(directory=static), name="static")

    def authorize(authorization: str | None = Header(default=None)) -> None:
        expected = os.getenv("TASKFORGE_ADMIN_TOKEN", "")
        if expected and not hmac.compare_digest(authorization or "", f"Bearer {expected}"):
            raise HTTPException(401, "Enter the TaskForge admin token")

    @app.get("/")
    def home():
        return FileResponse(static / "index.html")

    @app.get("/health")
    def health():
        try:
            store.broker.ping()
            with store.connect() as db:
                db.execute("SELECT 1")
            return {"status": "ok"}
        except Exception as exc:
            raise HTTPException(503, "Database or broker unavailable") from exc

    @app.post("/api/demo/receiver")
    def demo_receiver(body: dict[str, Any]):
        """Local demo target for a webhook job; no data is persisted."""
        return {"received": True, "event": body.get("event", "unknown")}

    @app.get("/api/overview", dependencies=[Depends(authorize)])
    def overview():
        return store.stats()

    @app.get("/metrics")
    def metrics():
        from prometheus_client import CollectorRegistry, Gauge
        registry = CollectorRegistry()
        data = store.stats()
        jobs = Gauge('taskforge_jobs', 'Configured jobs', registry=registry)
        jobs.set(data['jobs'])
        workers = Gauge('taskforge_workers_alive', 'Live workers', registry=registry)
        workers.set(data['workers_alive'])
        runs = Gauge('taskforge_runs', 'Runs by status', ['status'], registry=registry)
        for status, count in data['runs'].items():
            runs.labels(status).set(count)
        depth = Gauge('taskforge_stream_entries', 'Redis Stream entries by priority', ['priority'], registry=registry)
        for priority, count in data['streams'].items():
            depth.labels(priority).set(count)
        return Response(generate_latest(registry), media_type=CONTENT_TYPE_LATEST)

    @app.get("/api/workers", dependencies=[Depends(authorize)])
    def workers():
        return store.workers()

    @app.get("/api/jobs", dependencies=[Depends(authorize)])
    def jobs():
        return store.list_jobs()

    @app.post("/api/jobs", status_code=201, dependencies=[Depends(authorize)])
    def create_job(body: JobCreate):
        next_run = None
        if body.schedule == "once":
            next_run = iso(parse_time(body.run_at))
        elif body.schedule == "interval":
            next_run = iso(utcnow() + timedelta(seconds=body.interval_seconds))
        elif body.schedule == "cron":
            next_run = iso(next_cron(body.cron, body.timezone))
        return store.create_job(name=body.name.strip(), kind=body.kind,
                                payload=body.payload, schedule=body.schedule,
                                next_run_at=next_run, interval_seconds=body.interval_seconds,
                                max_attempts=body.max_attempts, priority=body.priority,
                                cron=body.cron, timezone_name=body.timezone)

    @app.post("/api/jobs/{job_id}/run", status_code=201, dependencies=[Depends(authorize)])
    def run_job(job_id: str, idempotency_key: str | None = Header(default=None, alias="Idempotency-Key")):
        if not store.get_job(job_id):
            raise HTTPException(404, "Job not found")
        if idempotency_key and len(idempotency_key) > 200:
            raise HTTPException(422, "Idempotency-Key is too long")
        return store.enqueue(job_id, idempotency_key=idempotency_key)

    @app.post("/api/jobs/{job_id}/toggle", dependencies=[Depends(authorize)])
    def toggle_job(job_id: str):
        job = store.get_job(job_id)
        if not job:
            raise HTTPException(404, "Job not found")
        store.set_job_enabled(job_id, not job["enabled"])
        return store.get_job(job_id)

    @app.get("/api/runs", dependencies=[Depends(authorize)])
    def runs(job_id: str | None = None, status: str | None = None):
        return store.list_runs(job_id=job_id, status=status)

    @app.get("/api/runs/{run_id}", dependencies=[Depends(authorize)])
    def run_detail(run_id: str):
        run = store.get_run(run_id)
        if not run:
            raise HTTPException(404, "Run not found")
        run["attempts"] = store.attempts(run_id)
        return run

    @app.post("/api/runs/{run_id}/retry", status_code=201, dependencies=[Depends(authorize)])
    def retry_run(run_id: str):
        run = store.retry(run_id)
        if not run:
            raise HTTPException(409, "Only a failed run can be retried")
        return run

    @app.post("/api/runs/{run_id}/explain", dependencies=[Depends(authorize)])
    def explain_run(run_id: str):
        run = store.get_run(run_id)
        if not run:
            raise HTTPException(404, "Run not found")
        if run["status"] != "failed":
            raise HTTPException(409, "Only failed runs can be explained")
        try:
            return {"explanation": explain_failure(run, store.attempts(run_id))}
        except RuntimeError as exc:
            raise HTTPException(503, str(exc)) from exc
        except Exception as exc:
            raise HTTPException(502, "AI explanation is temporarily unavailable") from exc

    return app


app = create_app()
