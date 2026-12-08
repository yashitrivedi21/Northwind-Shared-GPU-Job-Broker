import csv
import tempfile
from pathlib import Path

from fastapi.testclient import TestClient

from job_broker.broker import JobBroker
from job_broker.main import app, broker
from job_broker.replay import load_trace, replay


client = TestClient(app)


def test_submit_is_idempotent_by_team_and_client_key():
    with tempfile.TemporaryDirectory() as temp_dir:
        service = JobBroker(str(Path(temp_dir) / "test.db"))
        first = service.submit("vision", 2, 30, "normal", "same-key")
        second = service.submit("vision", 2, 30, "normal", "same-key")
        assert first["id"] == second["id"]
        assert len(service.list_jobs()) == 1


def test_cancel_queued_job():
    with tempfile.TemporaryDirectory() as temp_dir:
        service = JobBroker(str(Path(temp_dir) / "test.db"))
        job = service.submit("nlp", 8, 60, "high", "cancel-me")
        cancelled = service.cancel(job["id"], "test_cancel")
        assert cancelled["status"] == "cancelled"
        assert cancelled["cancel_reason"] == "test_cancel"


def test_restart_keeps_jobs_nodes_and_clock():
    with tempfile.TemporaryDirectory() as temp_dir:
        db_path = str(Path(temp_dir) / "test.db")
        first = JobBroker(db_path)
        job = first.submit("training", 4, 45, "normal", "restart-key")
        first.advance(3)

        restarted = JobBroker(db_path)
        assert restarted.clock.now() == 3
        assert restarted.get_job(job["id"])["id"] == job["id"]
        assert restarted.list_nodes() == first.list_nodes()


def test_node_becomes_ready_after_launch():
    with tempfile.TemporaryDirectory() as temp_dir:
        service = JobBroker(str(Path(temp_dir) / "readiness.db"))
        service.provider.capacity_failure_rate = 0
        job = service.submit("vision", 1, 30)
        service.advance(8)
        assert service.get_job(job["id"])["status"] == "running"


def test_uploaded_trace_normalizes_timestamps_and_rejects_oversized_request():
    rows, rejected = load_trace(Path("data/01a_trace.csv"))
    assert len(rows) == 493
    assert rows[0]["submitted_at"].utcoffset().total_seconds() == 0
    assert len(rejected) == 1
    assert rejected[0]["line"] == 393
    assert "16" in rejected[0]["reason"]


def test_http_submit_get_and_cancel():
    original = broker
    with tempfile.TemporaryDirectory() as temp_dir:
        import job_broker.main as main_module
        main_module.broker = JobBroker(str(Path(temp_dir) / "api.db"))
        response = client.post("/jobs", json={
            "team": "vision", "gpus": 1, "estimated_minutes": 20,
            "priority": "normal", "client_key": "api-key"
        })
        assert response.status_code == 201
        job_id = response.json()["id"]
        assert client.get(f"/jobs/{job_id}").status_code == 200
        assert client.post(f"/jobs/{job_id}/cancel", json={"reason": "api_test"}).status_code == 200
        main_module.broker = original


def test_replay_runs_for_both_policies():
    with tempfile.TemporaryDirectory() as temp_dir:
        source = Path("data/01a_trace.csv")
        sample = Path(temp_dir) / "trace.csv"
        with source.open("r", newline="", encoding="utf-8-sig") as input_file:
            reader = csv.DictReader(input_file)
            with sample.open("w", newline="", encoding="utf-8") as output_file:
                writer = csv.DictWriter(output_file, fieldnames=reader.fieldnames)
                writer.writeheader()
                writer.writerows(next(reader) for _ in range(20))

        for policy in ("round_robin_priority", "fifo_priority"):
            report, waits = replay(sample, policy)
            assert report["total_cost"] >= 0
            assert report["replayed_rows"] == 20
            assert waits
