# TaskForge

TaskForge runs jobs in the background. An app can send a job, and a worker handles it without making the user wait. The dashboard shows what is queued, running, finished, or failed.

This project includes three job types: a demo task, a CSV report of recent runs, and a webhook call.

## Run it

You need Docker and Docker Compose.

```bash
cp .env.example .env
docker compose up --build --scale worker=3
```

Open [http://localhost:8000](http://localhost:8000). The API docs are at [http://localhost:8000/docs](http://localhost:8000/docs).

To try retries, create a **Demo task** in the dashboard. Set **Fail first attempts** to `2` and **Maximum attempts** to `3`, then click **Run**. Open the run to see two failed attempts followed by a successful one.

## What you can do

- Run a job now, at a chosen time, on an interval, or on a cron schedule.
- Choose high, normal, or low priority.
- See each attempt and its error. Retry a failed run as a new run.
- See which workers are online.
- Generate and download a CSV report of recent runs.

## How it works

The API and scheduler save jobs in PostgreSQL. They also save an outbox record, which is sent to a Redis Stream when the job is ready. Workers read from the stream, run the job, save the result, and acknowledge the message. If a worker stops during a job, its lease expires and another worker can retry it. Failed jobs use increasing retry delays. After the last attempt, the run is marked failed and sent to a dead-letter stream.

A job may run more than once if a worker crashes after making an external change but before saving the result. Webhook requests include an `Idempotency-Key` header so the receiving service can ignore a repeated delivery. The receiving service must implement that check.

## Other parts

- Prometheus is at [http://localhost:9090](http://localhost:9090). Grafana is at [http://localhost:3000](http://localhost:3000) with a TaskForge dashboard.
- `k8s/taskforge.yaml` is a Kubernetes example with KEDA worker scaling. It needs a cluster, KEDA, and external PostgreSQL and Redis services; it has not been deployed as part of this project.
- The **Explain failure with AI** button is optional. It needs `OPENAI_API_KEY` in `.env` and is only called when you click it.
- Set `TASKFORGE_ADMIN_TOKEN` in `.env` before exposing the app beyond your own computer. Docker Compose binds the UI to localhost.

## Tests

```bash
pip install -r requirements.txt
pytest -q
```

The integration tests need running PostgreSQL and Redis services. Set `DATABASE_URL` to a database whose name starts with `taskforge_test`, set `REDIS_URL` to Redis database `15`, and set `TASKFORGE_INTEGRATION=1`. The tests clear that database and Redis database, so use test services. GitHub Actions starts both services and runs the full suite.
