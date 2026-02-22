from typing import List

from pydantic import BaseModel


class Stat(BaseModel):
    requests: int
    request_time: float


PerWindowStats = dict[int, Stat]  # keys - length of time window in seconds


class ServiceStats(BaseModel):
    project_name: str
    run_name: str
    stats: PerWindowStats


class CollectCustomMetricRequest(BaseModel):
    project_name: str
    run_name: str
    endpoint: str  # e.g. "/metrics"
    response_path: str  # e.g. "data.queue_depth"


class CollectCustomMetricResponse(BaseModel):
    values: List[float]  # per-replica metric values (failed replicas excluded)
