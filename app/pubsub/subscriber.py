import asyncio
from dataclasses import dataclass, field
from typing import Any

from fastapi import WebSocket

from app.config import settings


@dataclass
class Subscriber:
    """Represents a subscriber connected via WebSocket."""

    client_id: str
    websocket: WebSocket
    queue: asyncio.Queue = field(default_factory=lambda: asyncio.Queue(maxsize=settings.MAX_QUEUE_SIZE))
    topics: set[str] = field(default_factory=set)
    is_active: bool = True

    async def put_message(self, message: dict[str, Any]) -> bool:
        """
        Put a message in the subscriber's queue.
        Returns False if queue is full (slow consumer).
        """
        try:
            self.queue.put_nowait(message)
            return True
        except asyncio.QueueFull:
            return False

    async def get_message(self) -> dict[str, Any]:
        """Get next message from queue."""
        return await self.queue.get()

    def add_topic(self, topic: str) -> None:
        """Add a topic subscription."""
        self.topics.add(topic)

    def remove_topic(self, topic: str) -> None:
        """Remove a topic subscription."""
        self.topics.discard(topic)

    async def close(self) -> None:
        """Mark subscriber as inactive."""
        self.is_active = False
