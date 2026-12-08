import argparse
import csv
import math
import random
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

from .broker import JobBroker


FIELDS = ["submitted_at", "team", "gpus", "estimated_minutes", "actual_minutes", "priority", "outcome"]


def generate_synthetic_trace(path: Path, days: int = 7, submissions_per_day: int = 24):
    rng = random.Random(20261208)
    teams = ["vision", "speech", "nlp", "platform", "forecast"]
    priorities = ["low", "normal", "normal", "high"]
    start = datetime(2025, 3, 3, tzinfo=timezone.utc)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS)
        writer.writeheader()
        for day in range(days):
            for index in range(submissions_per_day):
                minute = day * 1440 + rng.randint(index * 58, (index + 1) * 58)
                gpus = rng.choice([1, 1, 2, 4, 4, 8])
                estimated = rng.randint(20, 240)
                actual = max(0, estimated + rng.randint(-30, 45))
                outcome = rng.choices(["succeeded", "failed", "cancelled"], [0.82, 0.12, 0.06])[0]
                writer.writerow({
                    "submitted_at": (start + timedelta(minutes=minute)).isoformat().replace("+00:00", "Z"),
                    "team": rng.choice(teams),
                    "gpus": gpus,
                    "estimated_minutes": estimated,
                    "actual_minutes": actual,
                    "priority": rng.choice(priorities),
                    "outcome": outcome,
                })


def percentile(values: list[int], percentile_value: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = (len(ordered) - 1) * percentile_value
    lower = math.floor(index)
    upper = math.ceil(index)
    if lower == upper:
        return float(ordered[lower])
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (index - lower)


def load_trace(trace_path: Path):
    required = {"submitted_at", "team", "gpus", "estimated_minutes", "actual_minutes", "priority", "outcome"}
    with trace_path.open("r", newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        missing = required - set(reader.fieldnames or [])
        if missing:
            raise ValueError(f"Trace is missing required columns: {', '.join(sorted(missing))}")
        rows = []
        rejected = []
        for line_number, row in enumerate(reader, start=2):
            try:
                submitted_at = datetime.fromisoformat(row["submitted_at"].replace("Z", "+00:00"))
                if submitted_at.tzinfo is None:
                    submitted_at = submitted_at.replace(tzinfo=timezone.utc)
                submitted_at = submitted_at.astimezone(timezone.utc)
                gpus = int(row["gpus"])
                estimated = int(row["estimated_minutes"])
                actual = int(row["actual_minutes"])
                priority = row["priority"].strip().lower()
                outcome = row["outcome"].strip().lower()
                team = row["team"].strip()
                if not team:
                    raise ValueError("team cannot be empty")
                if not 1 <= gpus <= 8:
                    raise ValueError(f"GPU request {gpus} exceeds supported range 1-8")
                if estimated <= 0 or actual < 0:
                    raise ValueError("estimated duration must be positive and actual duration nonnegative")
                if priority not in {"low", "normal", "high"}:
                    raise ValueError(f"unsupported priority: {priority}")
                if outcome not in {"succeeded", "failed", "cancelled"}:
                    raise ValueError(f"unsupported outcome: {outcome}")
            except (AttributeError, TypeError, ValueError) as error:
                rejected.append({"line": line_number, "reason": str(error)})
                continue
            rows.append({
                "submitted_at": submitted_at,
                "team": team,
                "gpus": gpus,
                "estimated_minutes": estimated,
                "actual_minutes": actual,
                "priority": priority,
                "outcome": outcome,
            })

    rows.sort(key=lambda row: row["submitted_at"])
    if not rows:
        raise ValueError(f"Trace contains no valid job rows; rejected {len(rejected)} row(s)")
    first_submission = rows[0]["submitted_at"]
    for row in rows:
        row["minute"] = (row["submitted_at"] - first_submission).total_seconds() / 60
    return rows, rejected


def replay(trace_path: Path, fairness_policy: str = "round_robin_priority", idle_reaper_minutes: int = 15):
    if not trace_path.exists():
        generate_synthetic_trace(trace_path)

    with tempfile.TemporaryDirectory() as temp_dir:
        broker = JobBroker(str(Path(temp_dir) / "replay.db"), idle_reaper_minutes=idle_reaper_minutes,
                           fairness_policy=fairness_policy)
        rows, rejected_rows = load_trace(trace_path)
        wait_samples: dict[str, list[float]] = {}
        wait_recorded = set()
        job_details = {}
        next_row = 0

        def record_starts():
            for job in broker.list_jobs("running"):
                if job["id"] in wait_recorded:
                    continue
                wait = max(0.0, job["started_at"] - job_details[job["id"]]["submitted"])
                wait_samples.setdefault(job["team"], []).append(wait)
                wait_recorded.add(job["id"])

        while True:
            now = broker.clock.now()
            running = broker.list_jobs("running")
            due = [job for job in running
                   if job["started_at"] + job_details[job["id"]]["actual"] <= now + 1e-9]
            if due:
                for job in due:
                    details = job_details[job["id"]]
                    changes = {
                        "status": details["outcome"],
                        "ended_at": now,
                        "actual_minutes": details["actual"],
                    }
                    if details["outcome"] == "cancelled":
                        changes["cancel_reason"] = "trace_cancelled"
                    broker.store.update_job(job["id"], **changes)
                    broker._mark_node_idle(job["node_id"])
                broker.schedule()

            broker.schedule()
            record_starts()

            while next_row < len(rows) and rows[next_row]["minute"] <= broker.clock.now() + 1e-9:
                row = rows[next_row]
                job = broker.submit(
                    team=row["team"], gpus=row["gpus"],
                    estimated_minutes=row["estimated_minutes"], priority=row["priority"],
                )
                job_details[job["id"]] = {
                    "submitted": row["minute"],
                    "actual": row["actual_minutes"],
                    "outcome": row["outcome"],
                }
                next_row += 1
                record_starts()

            jobs = broker.list_jobs()
            unfinished = [job for job in jobs if job["status"] in {"queued", "running"}]
            nodes = broker.store.list_nodes()
            alive_nodes = [node for node in nodes if node["status"] in {"starting", "ready"}]
            if next_row == len(rows) and not unfinished and not alive_nodes:
                break

            now = broker.clock.now()
            candidates = []
            if next_row < len(rows):
                candidates.append(rows[next_row]["minute"])
            for job in broker.list_jobs("running"):
                candidates.append(job["started_at"] + job_details[job["id"]]["actual"])
            for node in alive_nodes:
                if node["status"] == "starting":
                    provider_node = broker.provider.nodes.get(node["id"], {})
                    if provider_node.get("ready_time") is not None:
                        candidates.append(provider_node["ready_time"])
                    candidates.append(node["launch_time"] + 15)
                else:
                    has_running = any(job["node_id"] == node["id"] for job in broker.list_jobs("running"))
                    if not has_running:
                        candidates.append(node["idle_since"] + idle_reaper_minutes + 1e-6)

            queued = broker.list_jobs("queued")
            if queued and not alive_nodes:
                candidates.append(now + 1)
            future = [minute for minute in candidates if minute > now + 1e-9]
            if not future:
                break
            next_minute = min(future)
            broker.clock.set(next_minute)
            broker.store.set_meta("clock_minutes", next_minute)

        report = broker.cost_report(0, broker.clock.now())
        report["trace_rows"] = len(rows) + len(rejected_rows)
        report["replayed_rows"] = len(rows)
        report["rejected_rows"] = rejected_rows
        wait_report = {
            team: {"p50": round(percentile(values, 0.50), 2), "p95": round(percentile(values, 0.95), 2)}
            for team, values in sorted(wait_samples.items())
        }
        return report, wait_report


def main():
    parser = argparse.ArgumentParser(description="Replay a GPU broker trace")
    parser.add_argument("--trace", default="data/01a_trace.csv")
    parser.add_argument("--policy", choices=["round_robin_priority", "fifo_priority"], default="round_robin_priority")
    parser.add_argument("--idle-reaper", type=int, default=15)
    args = parser.parse_args()
    report, waits = replay(Path(args.trace), args.policy, args.idle_reaper)
    print(f"policy={args.policy}")
    print(f"cost_report={report}")
    print(f"wait_percentiles={waits}")


if __name__ == "__main__":
    main()
