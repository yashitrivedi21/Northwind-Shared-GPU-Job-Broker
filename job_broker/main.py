import os

from fastapi import FastAPI, HTTPException, Query

from .broker import JobBroker
from .models import CancelJob, SubmitJob

DB_PATH = os.getenv("JOB_BROKER_DB", "job_broker.db")
IDLE_REAPER_MINUTES = int(os.getenv("JOB_BROKER_IDLE_REAPER", "15"))
broker = JobBroker(DB_PATH, idle_reaper_minutes=IDLE_REAPER_MINUTES)

app = FastAPI(title="Northwind Shared GPU Job Broker", version="1.0.0")


@app.get("/health")
def health():
    return {"status": "ok", "simulated_minute": broker.clock.now()}


@app.post("/jobs", status_code=201)
def submit_job(payload: SubmitJob):
    job = broker.submit(
        team=payload.team,
        gpus=payload.gpus,
        estimated_minutes=payload.estimated_minutes,
        priority=payload.priority.value,
        client_key=payload.client_key,
    )
    return job


@app.get("/jobs/{job_id}")
def get_job(job_id: str):
    job = broker.get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="job not found")
    return job


@app.post("/jobs/{job_id}/cancel")
def cancel_job(job_id: str, payload: CancelJob | None = None):
    reason = payload.reason if payload else "user_cancelled"
    job = broker.cancel(job_id, reason)
    if job.get("error"):
        raise HTTPException(status_code=404, detail="job not found")
    return job


@app.post("/jobs/{job_id}/complete")
def complete_job(job_id: str, status: str = Query(pattern="^(succeeded|failed)$"), actual_minutes: int | None = None):
    if actual_minutes is not None and actual_minutes < 0:
        raise HTTPException(status_code=422, detail="actual_minutes cannot be negative")
    job = broker.complete(job_id, status, actual_minutes)
    if job.get("error"):
        raise HTTPException(status_code=404, detail="job not found")
    return job


@app.get("/jobs")
def list_jobs(status: str | None = None):
    return broker.list_jobs(status)


@app.get("/queue")
def queue():
    return broker.list_jobs("queued")


@app.get("/nodes")
def nodes():
    return broker.list_nodes()


@app.post("/clock/advance")
def advance_clock(minutes: int):
    if minutes < 0:
        raise HTTPException(status_code=422, detail="minutes cannot be negative")
    broker.advance(minutes)
    return {"simulated_minute": broker.clock.now()}


@app.put("/config/idle-reaper")
def set_idle_reaper(minutes: int):
    if minutes < 0:
        raise HTTPException(status_code=422, detail="minutes cannot be negative")
    broker.set_idle_reaper(minutes)
    return {"idle_reaper_minutes": broker.reaper_minutes}


@app.get("/cost-report")
def cost_report(from_minute: int = 0, to_minute: int | None = None):
    if to_minute is not None and to_minute < from_minute:
        raise HTTPException(status_code=422, detail="to_minute cannot precede from_minute")
    return broker.cost_report(from_minute, to_minute)
