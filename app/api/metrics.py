from fastapi import APIRouter, Request, Response

from app.telemetry.metrics import GatewayMetrics

router = APIRouter(tags=["observability"])


@router.get("/metrics")
async def prometheus_metrics(request: Request) -> Response:
    metrics: GatewayMetrics = request.app.state.metrics
    payload, content_type = metrics.render_prometheus()
    return Response(content=payload, media_type=content_type)
