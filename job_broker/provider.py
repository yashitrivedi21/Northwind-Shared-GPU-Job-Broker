import random


class CapacityUnavailable(Exception):
    pass


class FakeProvider:
    PRICES = {"gpu-s": 1.0, "gpu-m": 4.5, "gpu-l": 8.5}
    GPUS = {"gpu-s": 1, "gpu-m": 4, "gpu-l": 8}

    def __init__(self, rng: random.Random | None = None, capacity_failure_rate: float = 0.12):
        self.rng = rng or random.Random(20261208)
        self.capacity_failure_rate = capacity_failure_rate
        self.next_id = 1
        self.nodes: dict[str, dict] = {}
        self.failure_burst_remaining = 0

    def launch_node(self, node_type: str, now_minutes: int, interruptible: bool = False) -> str:
        if self.failure_burst_remaining:
            self.failure_burst_remaining -= 1
            raise CapacityUnavailable("capacity unavailable in provider burst")
        if self.rng.random() < self.capacity_failure_rate:
            self.failure_burst_remaining = self.rng.randint(1, 3)
            raise CapacityUnavailable("provider capacity unavailable")

        node_id = f"node-{self.next_id}"
        self.next_id += 1
        ready_minutes = now_minutes + self.rng.randint(4, 8)
        never_ready = self.rng.random() < 0.03
        self.nodes[node_id] = {
            "id": node_id,
            "type": node_type,
            "gpus": self.GPUS[node_type],
            "status": "starting",
            "launch_time": now_minutes,
            "ready_time": ready_minutes,
            "never_ready": never_ready,
            "interruptible": interruptible,
            "terminate_time": None,
            "idle_since": now_minutes,
        }
        return node_id

    def poll(self, now_minutes: int) -> list[str]:
        failed: list[str] = []
        for node in self.nodes.values():
            if node["status"] != "starting":
                continue
            if node["never_ready"] and now_minutes - node["launch_time"] >= 15:
                node["status"] = "terminated"
                node["terminate_time"] = now_minutes
                failed.append(node["id"])
            elif not node["never_ready"] and now_minutes >= node["ready_time"]:
                node["status"] = "ready"
        return failed

    def terminate_node(self, node_id: str, now_minutes: int) -> None:
        node = self.nodes[node_id]
        if node["status"] != "terminated":
            node["status"] = "terminated"
            node["terminate_time"] = now_minutes

    def takebacks(self, now_minutes: int) -> list[str]:
        taken: list[str] = []
        for node in self.nodes.values():
            if not node["interruptible"] or node["status"] != "ready":
                continue
            uptime_hours = max(0.0, now_minutes - node["launch_time"]) / 60
            chance = uptime_hours * 0.05 / max(1.0, uptime_hours)
            if uptime_hours >= 1 and self.rng.random() < chance:
                node["status"] = "terminated"
                node["terminate_time"] = now_minutes
                taken.append(node["id"])
        return taken
