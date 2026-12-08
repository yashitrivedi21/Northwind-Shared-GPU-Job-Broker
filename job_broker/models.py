from enum import Enum
from typing import Literal

from pydantic import BaseModel, Field


class Priority(str, Enum):
    low = "low"
    normal = "normal"
    high = "high"


class JobStatus(str, Enum):
    queued = "queued"
    running = "running"
    succeeded = "succeeded"
    failed = "failed"
    cancelled = "cancelled"


class NodeStatus(str, Enum):
    starting = "starting"
    ready = "ready"
    terminated = "terminated"


class SubmitJob(BaseModel):
    team: str = Field(min_length=1, max_length=100)
    gpus: Literal[1, 2, 4, 8]
    estimated_minutes: int = Field(gt=0, le=10080)
    priority: Priority = Priority.normal
    client_key: str | None = Field(default=None, max_length=200)


class CancelJob(BaseModel):
    reason: str = "user_cancelled"


class CostReport(BaseModel):
    from_minutes: int
    to_minutes: int
    total_cost: float
    gpu_hours: float
    idle_gpu_hours: float
    idle_cost: float
    teams: dict[str, float]
