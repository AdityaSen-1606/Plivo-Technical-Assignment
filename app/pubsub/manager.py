import asyncio
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Optional

from fastapi import WebSocket

from app.pubsub.subscriber import Subscriber


@dataclass
class Topic:
    """Represents a pub/sub topic."""

    name: str
    subscribers: dict[str, Subscriber] = field(default_factory=dict)
    message_count: int = 0


class PubSubManager:
    """
    Thread-safe Pub/Sub manager.
    Handles topic management, subscriptions, and message fan-out.
    """

    def __init__(self) -> None:
        self._topics: dict[str, Topic] = {}
        self._lock = asyncio.Lock()
        self._start_time = datetime.utcnow()
        self._subscribers: dict[str, Subscriber] = {}

    @property
    def uptime_seconds(self) -> int:
        """Get server uptime in seconds."""
        return int((datetime.utcnow() - self._start_time).total_seconds())

    async def create_topic(self, name: str) -> bool:
        """
        Create a new topic.
        Returns True if created, False if already exists.
        """
        async with self._lock:
            if name in self._topics:
                return False
            self._topics[name] = Topic(name=name)
            return True

    async def delete_topic(self, name: str) -> tuple[bool, list[Subscriber]]:
        """
        Delete a topic.
        Returns (success, list of subscribers to notify).
        """
        async with self._lock:
            if name not in self._topics:
                return False, []

            topic = self._topics[name]
            affected_subscribers = list(topic.subscribers.values())

            # Remove topic from all subscribers
            for subscriber in affected_subscribers:
                subscriber.remove_topic(name)

            del self._topics[name]
            return True, affected_subscribers

    async def topic_exists(self, name: str) -> bool:
        """Check if a topic exists."""
        async with self._lock:
            return name in self._topics

    async def list_topics(self) -> list[dict[str, Any]]:
        """List all topics with subscriber counts."""
        async with self._lock:
            return [
                {"name": topic.name, "subscribers": len(topic.subscribers)}
                for topic in self._topics.values()
            ]

    async def get_stats(self) -> dict[str, dict[str, int]]:
        """Get detailed stats for all topics."""
        async with self._lock:
            return {
                topic.name: {
                    "messages": topic.message_count,
                    "subscribers": len(topic.subscribers),
                }
                for topic in self._topics.values()
            }

    async def get_health(self) -> dict[str, int]:
        """Get health information."""
        async with self._lock:
            total_subscribers = sum(
                len(topic.subscribers) for topic in self._topics.values()
            )
            return {
                "uptime_sec": self.uptime_seconds,
                "topics": len(self._topics),
                "subscribers": total_subscribers,
            }

    async def subscribe(
        self, topic_name: str, client_id: str, websocket: WebSocket
    ) -> tuple[bool, Optional[Subscriber], str]:
        """
        Subscribe a client to a topic.
        Returns (success, subscriber, error_message).
        """
        async with self._lock:
            if topic_name not in self._topics:
                return False, None, "TOPIC_NOT_FOUND"

            topic = self._topics[topic_name]

            # Get or create subscriber
            if client_id in self._subscribers:
                subscriber = self._subscribers[client_id]
            else:
                subscriber = Subscriber(client_id=client_id, websocket=websocket)
                self._subscribers[client_id] = subscriber

            # Add to topic
            topic.subscribers[client_id] = subscriber
            subscriber.add_topic(topic_name)

            return True, subscriber, ""

    async def unsubscribe(self, topic_name: str, client_id: str) -> tuple[bool, str]:
        """
        Unsubscribe a client from a topic.
        Returns (success, error_message).
        """
        async with self._lock:
            if topic_name not in self._topics:
                return False, "TOPIC_NOT_FOUND"

            topic = self._topics[topic_name]

            if client_id not in topic.subscribers:
                return False, "NOT_SUBSCRIBED"

            subscriber = topic.subscribers[client_id]
            subscriber.remove_topic(topic_name)
            del topic.subscribers[client_id]

            return True, ""

    async def publish(
        self, topic_name: str, message: dict[str, Any]
    ) -> tuple[bool, list[Subscriber], str]:
        """
        Publish a message to a topic.
        Returns (success, slow_consumers, error_message).
        """
        async with self._lock:
            if topic_name not in self._topics:
                return False, [], "TOPIC_NOT_FOUND"

            topic = self._topics[topic_name]
            topic.message_count += 1

            slow_consumers: list[Subscriber] = []

            # Fan-out to all subscribers
            for subscriber in list(topic.subscribers.values()):
                success = await subscriber.put_message(message)
                if not success:
                    slow_consumers.append(subscriber)

            return True, slow_consumers, ""

    async def remove_subscriber(self, client_id: str) -> None:
        """Remove a subscriber from all topics (on disconnect)."""
        async with self._lock:
            if client_id not in self._subscribers:
                return

            subscriber = self._subscribers[client_id]

            # Remove from all subscribed topics
            for topic_name in list(subscriber.topics):
                if topic_name in self._topics:
                    topic = self._topics[topic_name]
                    topic.subscribers.pop(client_id, None)

            del self._subscribers[client_id]

    async def get_subscriber(self, client_id: str) -> Optional[Subscriber]:
        """Get a subscriber by client_id."""
        async with self._lock:
            return self._subscribers.get(client_id)


# Global singleton instance
pubsub_manager = PubSubManager()
