from typing import Annotated

from fastapi import APIRouter, Depends

from dstack._internal.proxy.gateway.deps import get_gateway_proxy_repo, get_stats_collector
from dstack._internal.proxy.gateway.repo.repo import GatewayProxyRepo
from dstack._internal.proxy.gateway.schemas.stats import (
    CollectCustomMetricRequest,
    CollectCustomMetricResponse,
    ServiceStats,
)
from dstack._internal.proxy.gateway.services.stats import (
    StatsCollector,
    collect_custom_metric,
    get_service_stats,
)
from dstack._internal.proxy.lib.deps import get_service_connection_pool
from dstack._internal.proxy.lib.services.service_connection import ServiceConnectionPool

router = APIRouter()


@router.get("/collect")
async def collect_stats(
    repo: Annotated[GatewayProxyRepo, Depends(get_gateway_proxy_repo)],
    collector: Annotated[StatsCollector, Depends(get_stats_collector)],
) -> list[ServiceStats]:
    return await get_service_stats(repo, collector)


@router.post("/collect-custom")
async def collect_custom_stats(
    request: CollectCustomMetricRequest,
    repo: Annotated[GatewayProxyRepo, Depends(get_gateway_proxy_repo)],
    service_conn_pool: Annotated[ServiceConnectionPool, Depends(get_service_connection_pool)],
) -> CollectCustomMetricResponse:
    values = await collect_custom_metric(
        repo=repo,
        service_conn_pool=service_conn_pool,
        project_name=request.project_name,
        run_name=request.run_name,
        endpoint=request.endpoint,
        response_path=request.response_path,
    )
    return CollectCustomMetricResponse(values=values)
