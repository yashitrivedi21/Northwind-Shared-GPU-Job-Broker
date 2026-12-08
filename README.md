# Northwind Shared GPU Job Broker

A simulated FastAPI service for submitting, scheduling, cancelling, and costing GPU jobs. State and cost history persist in SQLite, and the provider/clock are simulated with no real cloud calls or sleeps.

## Quick start

Python 3.10+:

```powershell
python -m pip install -r requirements.txt
python -m uvicorn job_broker.main:app --host 127.0.0.1 --port 8000
```

Open `http://127.0.0.1:8000/docs` for interactive API documentation.

Docker:

```powershell
docker compose up --build
```

The SQLite database is persisted at `job_broker.db` locally or `/data/job_broker.db` in Docker.

## API

- `POST /jobs` - submit a job
- `GET /jobs/{job_id}` - get job state
- `POST /jobs/{job_id}/cancel` - cancel queued or running job
- `POST /jobs/{job_id}/complete?status=succeeded&actual_minutes=35` - finish a running job
- `GET /jobs?status=queued` - list jobs
- `GET /queue` - queued jobs only
- `GET /nodes` - nodes and GPU use
- `POST /clock/advance?minutes=10` - advance simulated time
- `PUT /config/idle-reaper?minutes=15` - set idle threshold
- `GET /cost-report?from_minute=0&to_minute=10080` - window cost report
- `GET /health` - service and clock status

Example:

```powershell
Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8000/jobs -ContentType 'application/json' -Body '{"team":"vision","gpus":2,"estimated_minutes":45,"priority":"high","client_key":"vision-001"}'
```

Repeating the same `team` and `client_key` returns the existing job ID and creates no duplicate.

## Scheduling and cost policy

Jobs move from `queued` to `running` on a ready node with free GPUs. Jobs that need a larger node launch `gpu-s`, `gpu-m`, or `gpu-l` as appropriate. Provider launch failures are retried on later scheduling ticks; failed launches never consume a node slot after provider failure at 15 minutes.

The default queue policy uses round-robin teams inside high, normal, and low priority bands. It limits starvation without allowing a team to monopolize one priority band. High priority changes ordering only; it does not preempt running jobs. The alternative replay policy is FIFO within priority bands.

A node is terminated after its running-job count remains zero for more than the configurable reaper threshold. Billing starts at launch and has a 10-minute minimum. Idle GPU hours and idle cost are reported separately. Team cost divides node idle cost equally across submitted teams and approximates compute cost at $1 per GPU-hour; exact per-node invoice allocation is recorded as a future improvement.

## Replay

```powershell
python -m job_broker.replay --trace data/01a_trace.csv --policy round_robin_priority
python -m job_broker.replay --trace data/01a_trace.csv --policy fifo_priority
```

Replay accepts the provided CSV's ISO-8601 `submitted_at` timestamps, normalizes offsets to UTC, and simulates arrivals, node readiness, and job completion chronologically. Invalid resource requests are reported in `rejected_rows` instead of blocking the replay. The fallback generator uses the same timestamp-based CSV schema. See `ASSUMPTIONS.md` for treatment of the trace's 16-GPU request and other decisions.

## Tests

```powershell
python -m pytest -q
```

## Restart and operations

Stop and restart the process or container; SQLite retains jobs, nodes, clock state, and cost history. Reaping and provider readiness are recalculated by the broker with the simulated clock. Deployment data should use a persistent volume and a regular backup of the SQLite file.

For production, use a scheduled backup, database migration tooling, authentication/RBAC, TLS, a PostgreSQL shared store, and a distributed leader/scheduler. Capacity isolation should be implemented at node-pool level if team workloads must never coexist.

## Delivery

- Package: Dockerfile and docker-compose
- Run: uvicorn or docker compose
- Test: pytest
- Replay: CLI module
- Observe: `/health`, `/nodes`, `/queue`, `/cost-report`
- Backup: persist the SQLite database volume

## AI and work log

- AI used: GitHub Copilot for implementation scaffolding, persistence/scheduler design, tests, replay, and documentation.
- Assignment started/finished: not recorded by the source brief; this implementation was produced in the current session.
- Approximate engineering time: implementation and validation in the current session. Record exact wall-clock time in the final submission before publishing.
