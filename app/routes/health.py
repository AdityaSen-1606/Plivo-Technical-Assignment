from fastapi import APIRouter

from app.models import HealthResponse, StatsResponse, TopicStats
from app.pubsub.manager import pubsub_manager

router = APIRouter(tags=["observability"])


@router.get("/health", response_model=HealthResponse)
async def health_check() -> HealthResponse:
    """Get health status of the service."""
    health = await pubsub_manager.get_health()
    return HealthResponse(
        uptime_sec=health["uptime_sec"],
        topics=health["topics"],
        subscribers=health["subscribers"],
    )


@router.get("/stats", response_model=StatsResponse)
async def get_stats() -> StatsResponse:
    """Get detailed statistics for all topics."""
    stats = await pubsub_manager.get_stats()
    return StatsResponse(
        topics={
            name: TopicStats(messages=data["messages"], subscribers=data["subscribers"])
            for name, data in stats.items()
        }
    )
