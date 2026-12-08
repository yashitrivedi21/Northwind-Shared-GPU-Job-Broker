import uuid
from collections import defaultdict

from .clock import SimulatedClock
from .provider import CapacityUnavailable, FakeProvider
from .store import Store


PRIORITY_RANK = {"high": 0, "normal": 1, "low": 2}


class JobBroker:
    def __init__(self, db_path: str = "job_broker.db", idle_reaper_minutes: int = 15,
                 start_minutes: int = 0, fairness_policy: str = "round_robin_priority"):
        self.store = Store(db_path)
        restored_time = self.store.get_meta("clock_minutes", start_minutes)
        self.clock = SimulatedClock(restored_time)
        self.reaper_minutes = int(self.store.get_meta("idle_reaper_minutes", idle_reaper_minutes))
        self.fairness_policy = fairness_policy
        self.provider = FakeProvider()
        self.team_cursor: dict[str, int] = {}
        self._restore_provider()

    def _restore_provider(self):
        for row in self.store.list_nodes():
            if row["status"] == "terminated":
                continue
            self.provider.nodes[row["id"]] = {
                "id": row["id"], "type": row["type"], "gpus": row["gpus"],
                "status": row["status"], "launch_time": row["launch_time"],
                "ready_time": row["ready_time"], "never_ready": bool(row["never_ready"]),
                "interruptible": bool(row["interruptible"]), "terminate_time": row["terminate_time"],
                "idle_since": row["idle_since"],
            }
            try:
                number = int(row["id"].split("-")[-1])
                self.provider.next_id = max(self.provider.next_id, number + 1)
            except ValueError:
                pass

    def submit(self, team: str, gpus: int, estimated_minutes: int,
               priority: str = "normal", client_key: str | None = None) -> dict:
        job = {
            "id": str(uuid.uuid4()), "client_key": client_key, "team": team,
            "gpus": gpus, "estimated_minutes": estimated_minutes, "priority": priority,
            "status": "queued", "submitted_at": self.clock.now(), "started_at": None,
            "ended_at": None, "node_id": None, "actual_minutes": None, "cancel_reason": None,
        }
        stored, created = self.store.submit_job(job)
        if created:
            self.schedule()
        return stored

    def get_job(self, job_id: str):
        return self.store.get_job(job_id)

    def list_jobs(self, status: str | None = None):
        return self.store.list_jobs(status)

    def cancel(self, job_id: str, reason: str = "user_cancelled") -> dict:
        job = self.store.get_job(job_id)
        if not job:
            return {"error": "job not found", "job_id": job_id}
        if job["status"] in {"succeeded", "failed", "cancelled"}:
            return job
        start_minute = job["started_at"] if job["started_at"] is not None else job["submitted_at"]
        changes = {"status": "cancelled", "ended_at": self.clock.now(), "cancel_reason": reason,
                   "actual_minutes": max(0, self.clock.now() - start_minute)}
        if job["status"] == "running":
            changes["actual_minutes"] = max(0, self.clock.now() - (job["started_at"] or job["submitted_at"]))
        self.store.update_job(job_id, **changes)
        updated = self.store.get_job(job_id)
        self._mark_node_idle(updated.get("node_id"))
        self.schedule()
        return updated

    def complete(self, job_id: str, status: str = "succeeded", actual_minutes: int | None = None):
        if status not in {"succeeded", "failed"}:
            raise ValueError("Completion status must be succeeded or failed")
        job = self.store.get_job(job_id)
        if not job:
            return {"error": "job not found", "job_id": job_id}
        if job["status"] != "running":
            return job
        runtime = actual_minutes if actual_minutes is not None else max(1, self.clock.now() - job["started_at"])
        changes = {"status": status, "ended_at": self.clock.now(), "actual_minutes": runtime}
        self.store.update_job(job_id, **changes)
        self._mark_node_idle(job["node_id"])
        self.schedule()
        return self.store.get_job(job_id)

    def _mark_node_idle(self, node_id: str | None):
        if not node_id:
            return
        running = [j for j in self.store.list_jobs("running") if j["node_id"] == node_id]
        if not running:
            self.store.update_node(node_id, idle_since=self.clock.now(), status="ready")

    def advance(self, minutes: int):
        if minutes < 0:
            raise ValueError("Cannot move simulated time backwards")
        self.clock.advance(minutes)
        self.store.set_meta("clock_minutes", self.clock.now())
        self.schedule()

    def set_idle_reaper(self, minutes: int):
        if minutes < 0:
            raise ValueError("Idle reaper threshold cannot be negative")
        self.reaper_minutes = minutes
        self.store.set_meta("idle_reaper_minutes", minutes)

    def _alive_node_count(self):
        return sum(1 for n in self.store.list_nodes() if n["status"] in {"starting", "ready"})

    def _node_type_for(self, gpus: int):
        if gpus <= 1:
            return "gpu-s"
        if gpus <= 4:
            return "gpu-m"
        return "gpu-l"

    def _ordered_queue(self):
        queued = self.store.list_jobs("queued")
        if self.fairness_policy == "fifo_priority":
            return sorted(queued, key=lambda j: (PRIORITY_RANK[j["priority"]], j["submitted_at"], j["id"]))

        by_priority = defaultdict(list)
        for job in queued:
            by_priority[job["priority"]].append(job)
        ordered = []
        for priority in ("high", "normal", "low"):
            jobs = by_priority[priority]
            teams = list(dict.fromkeys(j["team"] for j in jobs))
            cursor = self.team_cursor.get(priority, 0)
            for step in range(len(jobs)):
                team = teams[(cursor + step) % len(teams)]
                candidates = [j for j in jobs if j["team"] == team]
                if candidates:
                    ordered.append(min(candidates, key=lambda j: (j["submitted_at"], j["id"])))
                    jobs.remove(ordered[-1])
            if teams:
                self.team_cursor[priority] = (cursor + 1) % len(teams)
        return ordered

    def schedule(self):
        failed = self.provider.poll(self.clock.now())
        for node_id in failed:
            self.store.update_node(node_id, status="terminated", terminate_time=self.clock.now())

        taken = self.provider.takebacks(self.clock.now())
        for node_id in taken:
            self.store.update_node(node_id, status="terminated", terminate_time=self.clock.now())
            for job in self.store.list_jobs("running"):
                if job["node_id"] == node_id:
                    self.store.update_job(job["id"], status="queued", node_id=None,
                                          started_at=None, ended_at=None)

        for node in self.store.list_nodes():
            provider_node = self.provider.nodes.get(node["id"])
            if provider_node:
                provider_node["status"] = node["status"]

        for node_id, provider_node in list(self.provider.nodes.items()):
            if provider_node["status"] == "ready":
                self.store.update_node(node_id, status="ready", ready_time=provider_node["ready_time"])

        for job in self._ordered_queue():
            if job["status"] != "queued":
                continue
            placed = False
            for node in self.store.list_nodes():
                if node["status"] != "ready" or node["gpus"] <= 0:
                    continue
                running = [j for j in self.store.list_jobs("running") if j["node_id"] == node["id"]]
                used = sum(j["gpus"] for j in running)
                if node["gpus"] - used >= job["gpus"]:
                    self.store.update_job(job["id"], status="running", node_id=node["id"], started_at=self.clock.now())
                    self.store.update_node(node["id"], idle_since=node["idle_since"])
                    placed = True
                    break
            if placed:
                continue

            if self._alive_node_count() >= 10:
                continue
            node_type = self._node_type_for(job["gpus"])
            try:
                node_id = self.provider.launch_node(node_type, self.clock.now())
            except CapacityUnavailable:
                continue
            node = self.provider.nodes[node_id]
            self.store.upsert_node(node)

        self._reap_idle_nodes()

    def _reap_idle_nodes(self):
        for node in self.store.list_nodes():
            if node["status"] not in {"starting", "ready"}:
                continue
            running = [j for j in self.store.list_jobs("running") if j["node_id"] == node["id"]]
            if running:
                continue
            idle_for = self.clock.now() - node["idle_since"]
            if idle_for > self.reaper_minutes:
                self.terminate_node(node["id"])

    def terminate_node(self, node_id: str):
        node = self.store.list_nodes()
        node_row = next((n for n in node if n["id"] == node_id), None)
        if not node_row:
            return
        now = self.clock.now()
        self.provider.terminate_node(node_id, now)
        self.store.update_node(node_id, status="terminated", terminate_time=now)
        billed_minutes = max(10, now - node_row["launch_time"])
        hourly = self.provider.PRICES[node_row["type"]]
        if node_row["interruptible"]:
            hourly *= 0.35
        cost = hourly * billed_minutes / 60
        self.store.add_ledger(node_row["launch_time"], now, None, 0.0, 0.0,
                              cost, cost, node_id=node_id, note="idle_or_shared_node_billing")

    def list_nodes(self):
        result = []
        for row in self.store.list_nodes():
            running = [j for j in self.store.list_jobs("running") if j["node_id"] == row["id"]]
            used = sum(j["gpus"] for j in running)
            result.append({**row, "used_gpus": used, "free_gpus": max(0, row["gpus"] - used)})
        return result

    def cost_report(self, from_minute: int = 0, to_minute: int | None = None):
        to_minute = self.clock.now() if to_minute is None else to_minute
        teams = sorted({j["team"] for j in self.store.list_jobs()})
        team_cost = {team: 0.0 for team in teams}
        team_gpu_hours = {team: 0.0 for team in teams}
        total_gpu_hours = 0.0

        for job in self.store.list_jobs():
            if job["started_at"] is None:
                continue
            start = job["started_at"]
            if job["ended_at"] is not None and job["actual_minutes"] is not None:
                end = start + job["actual_minutes"]
            else:
                end = job["ended_at"] if job["ended_at"] is not None else min(to_minute, self.clock.now())
            overlap_start = max(start, from_minute)
            overlap_end = min(end, to_minute)
            if overlap_end > overlap_start:
                gpu_hours = job["gpus"] * (overlap_end - overlap_start) / 60
                team_gpu_hours[job["team"]] = team_gpu_hours.get(job["team"], 0.0) + gpu_hours
                total_gpu_hours += gpu_hours

        total_cost = 0.0
        idle_gpu_hours = 0.0
        idle_cost = 0.0
        for node in self.store.list_nodes():
            launch = node["launch_time"]
            end = node["terminate_time"] if node["terminate_time"] is not None else self.clock.now()
            overlap_start = max(launch, from_minute)
            overlap_end = min(end, to_minute)
            if overlap_end < overlap_start:
                continue
            billed_minutes = max(10, end - launch) if node["status"] == "terminated" else max(0, overlap_end - overlap_start)
            hourly = self.provider.PRICES[node["type"]] * (0.35 if node["interruptible"] else 1.0)
            cost = hourly * billed_minutes / 60
            total_cost += cost
            idle_gpu_hours += node["gpus"] * billed_minutes / 60
            idle_cost += cost

        if teams:
            idle_per_team = idle_cost / len(teams)
            for team in teams:
                team_cost[team] = idle_per_team

        return {
            "from_minutes": from_minute,
            "to_minutes": to_minute,
            "total_cost": round(total_cost, 4),
            "gpu_hours": round(total_gpu_hours, 4),
            "idle_gpu_hours": round(idle_gpu_hours, 4),
            "idle_cost": round(idle_cost, 4),
            "teams": {team: round(team_cost[team] + team_gpu_hours.get(team, 0.0), 4) for team in teams},
        }
