import asyncio
import datetime
import logging
import math
import os
from collections import deque
from collections.abc import Reversible
from pathlib import Path
from typing import Iterable, Optional, TextIO

from pydantic import BaseModel

from dstack._internal.proxy.gateway.repo.repo import GatewayProxyRepo
from dstack._internal.proxy.gateway.schemas.stats import PerWindowStats, ServiceStats, Stat
from dstack._internal.proxy.lib.errors import UnexpectedProxyError
from dstack._internal.utils.common import run_async

logger = logging.getLogger(__name__)
WINDOWS = (30, 60, 300)
TTL = WINDOWS[-1]
EMPTY_STATS = {window: Stat(requests=0, request_time=0.0) for window in WINDOWS}


class StatFrame(BaseModel):
    """Service metrics aggregated over a 1s frame"""

    timestamp: int
    requests: int
    requests_time_total: float


class LogEntry(BaseModel):
    """A line from the access log"""

    timestamp: datetime.datetime
    host: str
    status: int
    request_time: float
    is_replica_hit: bool


class StatsCollector:
    """
    StatCollector parses nginx access log and calculates average request time and requests count.
    """

    def __init__(self, access_log: Path) -> None:
        self._path = access_log
        self._file: Optional[TextIO] = None
        self._stats: dict[str, deque[StatFrame]] = {}
        self._lock = asyncio.Lock()

    async def collect(self) -> dict[str, PerWindowStats]:
        """
        :return: stats per host aggregated by 30s, 1m, 5m
        """
        result = {}
        async with self._lock:
            await run_async(self._collect)
            now = datetime.datetime.now(tz=datetime.timezone.utc)
            for host, frames in self._stats.items():
                result[host] = self._aggregate(frames, now)
        return result

    @staticmethod
    def _aggregate(frames: Reversible[StatFrame], now: datetime.datetime) -> PerWindowStats:
        """
        Aggregate 1s `frames` into windows 30s, 1m, 5m before `now`
        """
        result = {}
        for window in WINDOWS:
            req_count = 0
            req_time_total = 0.0
            for frame in reversed(frames):
                if now.timestamp() - frame.timestamp > window:
                    break
                req_time_total += frame.requests_time_total
                req_count += frame.requests
            if req_count > 0:
                result[window] = Stat(
                    requests=req_count,
                    request_time=round(req_time_total / req_count, 3),
                )
            else:
                result[window] = Stat(requests=0, request_time=0.0)
        return result

    def _collect(self) -> None:
        now = datetime.datetime.now(tz=datetime.timezone.utc)

        for entry in self._read_access_log(now - datetime.timedelta(seconds=TTL)):
            # only include requests that hit or should hit a service replica
            if not entry.is_replica_hit:
                continue

            frame_timestamp = int(entry.timestamp.timestamp())
            frames = self._stats.setdefault(entry.host, deque(maxlen=TTL))

            # presume that log entries are sorted by timestamp
            if not frames or frames[-1].timestamp != frame_timestamp:
                latest_frame = StatFrame(
                    timestamp=frame_timestamp, requests=1, requests_time_total=entry.request_time
                )
                frames.append(latest_frame)
            else:
                latest_frame = frames[-1]
                latest_frame.requests += 1
                latest_frame.requests_time_total += entry.request_time

        for host in list(self._stats.keys()):
            if self._stats[host][-1].timestamp < now.timestamp() - TTL:
                del self._stats[host]

    def _read_access_log(self, after: datetime.datetime) -> Iterable[LogEntry]:
        try:
            st_ino = os.stat(self._path).st_ino
        except FileNotFoundError:
            st_ino = None

        if self._file is not None:
            while True:
                line = self._file.readline()
                if not line:
                    break
                cells = line.split()
                if len(cells) == 4:  # compatibility with pre-0.19.11 logs
                    cells.append("0" if cells[2] in ["403", "404"] else "1")
                timestamp_str, host, status, request_time, dstack_replica_hit = cells
                timestamp = datetime.datetime.fromisoformat(timestamp_str)
                if timestamp < after:
                    continue
                yield LogEntry(
                    timestamp=timestamp,
                    host=host,
                    status=int(status),
                    request_time=float(request_time),
                    is_replica_hit=_parse_nginx_bool(dstack_replica_hit),
                )
            if os.fstat(self._file.fileno()).st_ino != st_ino:
                # file was rotated
                self._file.close()
                self._file = None

        if self._file is None and st_ino is not None:
            logger.info("Opening access log file: %s", self._path)
            self._file = open(self._path, "r")
            # normally, recursion will not exceed depth of 2
            yield from self._read_access_log(after)


async def get_service_stats(
    repo: GatewayProxyRepo, collector: StatsCollector
) -> list[ServiceStats]:
    stats_per_host = await collector.collect()
    services = await repo.list_services()
    return [
        ServiceStats(
            project_name=service.project_name,
            run_name=service.run_name,
            stats=stats_per_host.get(service.domain_safe, EMPTY_STATS),
        )
        for service in services
    ]


CUSTOM_METRIC_TIMEOUT = 5  # seconds


async def collect_custom_metric(
    repo: GatewayProxyRepo,
    service_conn_pool: "ServiceConnectionPool",
    project_name: str,
    run_name: str,
    endpoint: str,
    response_path: str,
) -> list[float]:
    """
    For each replica of the given service, GET the endpoint and extract
    a numeric value at the given dot-separated JSON path.
    Returns list of successfully-fetched values (failed replicas are skipped).
    """
    service = await repo.get_service(project_name, run_name)
    if service is None:
        logger.warning("Service %s/%s not found for custom metric collection", project_name, run_name)
        return []

    project = await repo.get_project(project_name)
    if project is None:
        logger.warning("Project %s not found for custom metric collection", project_name)
        return []

    async def fetch_one(replica) -> Optional[float]:
        try:
            conn = await service_conn_pool.get_or_add(project, service, replica)
            client = await asyncio.wait_for(conn.client(), timeout=CUSTOM_METRIC_TIMEOUT)
            resp = await client.get(endpoint, timeout=CUSTOM_METRIC_TIMEOUT)
            resp.raise_for_status()
            body = resp.json()
            return extract_path(body, response_path)
        except Exception:
            logger.warning(
                "Failed to collect custom metric from replica %s of %s/%s",
                replica.id,
                project_name,
                run_name,
                exc_info=True,
            )
            return None

    results = await asyncio.gather(*(fetch_one(r) for r in service.replicas))
    return [v for v in results if v is not None]


def extract_path(data: object, path: str) -> float:
    """Extract a numeric value from a nested dict using a dot-separated path.

    Args:
        data: Parsed JSON response (expected to be a dict).
        path: Dot-separated key path, e.g. "data.queue_depth".

    Raises:
        KeyError: If a key is missing or a non-dict is encountered mid-path.
        ValueError: If the leaf value cannot be converted to float.
    """
    if not path:
        raise KeyError("path must not be empty")
    parts = path.split(".")
    if any(not part for part in parts):
        raise KeyError("path contains empty segments")
    current: object = data
    for key in parts:
        if isinstance(current, dict):
            current = current[key]
        else:
            raise KeyError(f"Cannot traverse into non-dict at key '{key}'")
    result = float(current)
    if math.isnan(result) or math.isinf(result):
        raise ValueError(f"Metric value must be finite, got {result}")
    return result


def _parse_nginx_bool(v: str) -> bool:
    if v == "0":
        return False
    if v == "1":
        return True
    raise UnexpectedProxyError(f"Cannot parse boolean value: expected '0' or '1', got {v!r}")
