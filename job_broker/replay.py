import argparse
import csv
import math
import random
import tempfile
from pathlib import Path

from .broker import JobBroker


FIELDS = ["minute", "team", "gpus", "estimated_minutes", "priority", "actual_minutes", "outcome", "client_key"]


def generate_synthetic_trace(path: Path, days: int = 7, submissions_per_day: int = 24):
    rng = random.Random(20261208)
    teams = ["vision", "nlp", "recommendation", "training"]
    priorities = ["low", "normal", "normal", "high"]
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS)
        writer.writeheader()
        for day in range(days):
            for index in range(submissions_per_day):
                minute = day * 1440 + rng.randint(index * 58, (index + 1) * 58)
                gpus = rng.choice([1, 1, 2, 4, 4, 8])
                estimated = rng.randint(20, 240)
                actual = max(5, estimated + rng.randint(-30, 45))
                outcome = rng.choices(["succeeded", "failed", "cancelled"], [0.82, 0.12, 0.06])[0]
                writer.writerow({
                    "minute": minute,
                    "team": rng.choice(teams),
                    "gpus": gpus,
                    "estimated_minutes": estimated,
                    "priority": rng.choice(priorities),
                    "actual_minutes": actual,
                    "outcome": outcome,
                    "client_key": f"synthetic-{day}-{index}",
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


def replay(trace_path: Path, fairness_policy: str = "round_robin_priority", idle_reaper_minutes: int = 15):
    if not trace_path.exists():
        generate_synthetic_trace(trace_path)

    with tempfile.TemporaryDirectory() as temp_dir:
        broker = JobBroker(str(Path(temp_dir) / "replay.db"), idle_reaper_minutes=idle_reaper_minutes,
                           fairness_policy=fairness_policy)
        rows = []
        with trace_path.open("r", newline="", encoding="utf-8") as handle:
            rows = list(csv.DictReader(handle))
        rows.sort(key=lambda row: int(row["minute"]))

        active = []
        wait_samples = {}
        wait_recorded = set()
        for row in rows:
            submitted = int(row["minute"])
            if submitted > broker.clock.now():
                broker.advance(submitted - broker.clock.now())

            job = broker.submit(
                team=row["team"], gpus=int(row["gpus"]),
                estimated_minutes=int(row["estimated_minutes"]), priority=row["priority"],
                client_key=row.get("client_key") or None,
            )
            active.append((job["id"], submitted, int(row["actual_minutes"]), row["outcome"], row["team"]))

            current = broker.get_job(job["id"])
            if current and current["status"] == "running" and job["id"] not in wait_recorded:
                wait = (current["started_at"] or submitted) - submitted
                wait_samples.setdefault(row["team"], []).append(max(0, wait))
                wait_recorded.add(job["id"])

            for job_id, submitted_at, _actual, _outcome, team in active:
                current = broker.get_job(job_id)
                if current and current["status"] == "running" and job_id not in wait_recorded:
                    wait = (current["started_at"] or submitted_at) - submitted_at
                    wait_samples.setdefault(team, []).append(max(0, wait))
                    wait_recorded.add(job_id)

            due = [item for item in active if submitted >= item[1] + item[2]]
            for job_id, submitted_at, actual, outcome, team in due:
                current = broker.get_job(job_id)
                if not current or current["status"] not in {"queued", "running"}:
                    active.remove((job_id, submitted_at, actual, outcome, team))
                    continue
                if current["status"] == "running":
                    if job_id not in wait_recorded:
                        wait = (current["started_at"] or submitted_at) - submitted_at
                        wait_samples.setdefault(team, []).append(max(0, wait))
                        wait_recorded.add(job_id)
                    if outcome == "cancelled":
                        broker.cancel(job_id, "trace_cancelled")
                    else:
                        broker.complete(job_id, outcome, actual_minutes=actual)
                else:
                    if job_id not in wait_recorded:
                        wait_samples.setdefault(team, []).append(0)
                        wait_recorded.add(job_id)
                    broker.cancel(job_id, "trace_cancelled")
                active.remove((job_id, submitted_at, actual, outcome, team))

        if active:
            last_row = int(rows[-1]["minute"])
            end_minute = last_row + max(item[2] for item in active)
            broker.advance(max(0, end_minute - broker.clock.now()))
            for job_id, submitted_at, actual, outcome, team in list(active):
                current = broker.get_job(job_id)
                if not current:
                    continue
                if current["status"] == "running":
                    if job_id not in wait_recorded:
                        wait = (current["started_at"] or submitted_at) - submitted_at
                        wait_samples.setdefault(team, []).append(max(0, wait))
                        wait_recorded.add(job_id)
                    if outcome == "cancelled":
                        broker.cancel(job_id, "trace_cancelled")
                    else:
                        broker.complete(job_id, outcome, actual_minutes=actual)
                elif current["status"] == "queued":
                    if job_id not in wait_recorded:
                        wait_samples.setdefault(team, []).append(0)
                        wait_recorded.add(job_id)
                    broker.cancel(job_id, "trace_cancelled")

        report = broker.cost_report(0, broker.clock.now())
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
