# InspectQueue

A durable inspection-processing service with an HTTP API, transactional job claims, retry scheduling, worker leases and a live operations dashboard.

## Run

Requires Python 3.10+ with no third-party packages.

```bash
python -m inspectqueue
```

Open http://127.0.0.1:8000. Submit a sample job and enable the simulated failure to watch the retry. The server starts a background worker by default.

For separate worker processes, start the API and one or more workers against the same local database.

```bash
python -m inspectqueue --no-worker --db data/queue.sqlite3
python -m inspectqueue.worker --db data/queue.sqlite3
```

Use separate terminals. Set `--port 8001` to change the API port.

## Architecture

```text
Dashboard -> HTTP API -> SQLite job queue <- Worker processes
                              |                  |
                         Job events         Summary result
```

Submissions use an idempotency key and canonical payload digest. Workers claim jobs in a transaction. A lease token prevents an expired worker from overwriting a newer claim. Failed attempts are scheduled with bounded exponential delay. Expired leases are recovered on the next claim. Events and job results persist in SQLite.

## API

| Method | Path | Purpose |
|---|---|---|
| GET | /api/health | Process health |
| GET | /api/jobs | Recent jobs |
| GET | /api/jobs/{id} | Job and event history |
| POST | /api/jobs | Submit a job |

Example POST body

```json
{"key":"inspection-001","payload":{"asset":"Panel 07","readings":[18,19,21],"fail_first":true}}
```

Reusing a key with a different payload returns HTTP 409.

## Tests

```bash
python -m unittest discover -s tests -v
```

Tests cover idempotency, processing, retries, lease expiry, concurrent claims and input validation.

## Scope

This is a single-host prototype using synthetic inspection readings. It has no live drone integration. SQLite serializes transactions and the worker uses fixed leases, so long jobs require lease renewal before production use. The local HTTP server has no multi-user access controls. Production deployment needs a managed database or queue, authentication, operational monitoring and load testing.

