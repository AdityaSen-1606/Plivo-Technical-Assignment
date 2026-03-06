from fastapi import APIRouter, HTTPException, status

from app.models import (
    CreateTopicRequest,
    CreateTopicResponse,
    DeleteTopicResponse,
    ListTopicsResponse,
    TopicInfo,
)
from app.pubsub.manager import pubsub_manager
from app.routes.websocket import send_info

router = APIRouter(prefix="/topics", tags=["topics"])


@router.post("", status_code=status.HTTP_201_CREATED, response_model=CreateTopicResponse)
async def create_topic(request: CreateTopicRequest) -> CreateTopicResponse:
    """Create a new topic."""
    success = await pubsub_manager.create_topic(request.name)

    if not success:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Topic '{request.name}' already exists",
        )

    return CreateTopicResponse(status="created", topic=request.name)


@router.delete("/{name}", response_model=DeleteTopicResponse)
async def delete_topic(name: str) -> DeleteTopicResponse:
    """Delete a topic."""
    success, affected_subscribers = await pubsub_manager.delete_topic(name)

    if not success:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Topic '{name}' not found",
        )

    # Notify affected subscribers about topic deletion
    for subscriber in affected_subscribers:
        try:
            await send_info(subscriber.websocket, "topic_deleted", name)
        except Exception:
            pass

    return DeleteTopicResponse(status="deleted", topic=name)


@router.get("", response_model=ListTopicsResponse)
async def list_topics() -> ListTopicsResponse:
    """List all topics with subscriber counts."""
    topics = await pubsub_manager.list_topics()
    return ListTopicsResponse(
        topics=[TopicInfo(name=t["name"], subscribers=t["subscribers"]) for t in topics]
    )
