import asyncio
import json
import uuid
from datetime import datetime
from typing import Any, Optional

from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from pydantic import ValidationError

from app.config import settings
from app.models import (
    ClientMessage,
    ClientMessageType,
    ErrorCode,
    ErrorDetail,
    Message,
    ServerMessage,
    ServerMessageType,
)
from app.pubsub.manager import pubsub_manager
from app.pubsub.subscriber import Subscriber

router = APIRouter()


def get_timestamp() -> str:
    """Get current UTC timestamp in ISO format."""
    return datetime.utcnow().isoformat() + "Z"


async def send_message(websocket: WebSocket, message: ServerMessage) -> bool:
    """Send a message to a WebSocket client. Returns False if failed."""
    try:
        await websocket.send_json(message.model_dump(exclude_none=True))
        return True
    except Exception:
        return False


async def send_error(
    websocket: WebSocket,
    code: ErrorCode,
    message: str,
    request_id: Optional[str] = None,
) -> None:
    """Send an error message to the client."""
    error_msg = ServerMessage(
        type=ServerMessageType.ERROR,
        request_id=request_id,
        error=ErrorDetail(code=code, message=message),
        ts=get_timestamp(),
    )
    await send_message(websocket, error_msg)


async def send_ack(
    websocket: WebSocket,
    topic: str,
    request_id: Optional[str] = None,
) -> None:
    """Send an acknowledgment message."""
    ack_msg = ServerMessage(
        type=ServerMessageType.ACK,
        request_id=request_id,
        topic=topic,
        status="ok",
        ts=get_timestamp(),
    )
    await send_message(websocket, ack_msg)


async def send_pong(websocket: WebSocket, request_id: Optional[str] = None) -> None:
    """Send a pong response."""
    pong_msg = ServerMessage(
        type=ServerMessageType.PONG,
        request_id=request_id,
        ts=get_timestamp(),
    )
    await send_message(websocket, pong_msg)


async def send_event(
    websocket: WebSocket,
    topic: str,
    message: Message,
) -> bool:
    """Send an event message to subscriber."""
    event_msg = ServerMessage(
        type=ServerMessageType.EVENT,
        topic=topic,
        message=message,
        ts=get_timestamp(),
    )
    return await send_message(websocket, event_msg)


async def send_info(
    websocket: WebSocket,
    msg: str,
    topic: Optional[str] = None,
) -> None:
    """Send an info message."""
    info_msg = ServerMessage(
        type=ServerMessageType.INFO,
        topic=topic,
        msg=msg,
        ts=get_timestamp(),
    )
    await send_message(websocket, info_msg)


async def handle_subscribe(
    websocket: WebSocket,
    data: ClientMessage,
) -> Optional[Subscriber]:
    """Handle subscribe request."""
    if not data.topic:
        await send_error(
            websocket, ErrorCode.BAD_REQUEST, "topic is required", data.request_id
        )
        return None

    if not data.client_id:
        await send_error(
            websocket, ErrorCode.BAD_REQUEST, "client_id is required", data.request_id
        )
        return None

    success, subscriber, error = await pubsub_manager.subscribe(
        data.topic, data.client_id, websocket
    )

    if not success:
        error_code = ErrorCode.TOPIC_NOT_FOUND if error == "TOPIC_NOT_FOUND" else ErrorCode.BAD_REQUEST
        await send_error(websocket, error_code, error, data.request_id)
        return None

    await send_ack(websocket, data.topic, data.request_id)
    return subscriber


async def handle_unsubscribe(
    websocket: WebSocket,
    data: ClientMessage,
) -> None:
    """Handle unsubscribe request."""
    if not data.topic:
        await send_error(
            websocket, ErrorCode.BAD_REQUEST, "topic is required", data.request_id
        )
        return

    if not data.client_id:
        await send_error(
            websocket, ErrorCode.BAD_REQUEST, "client_id is required", data.request_id
        )
        return

    success, error = await pubsub_manager.unsubscribe(data.topic, data.client_id)

    if not success:
        error_code = ErrorCode.TOPIC_NOT_FOUND if error == "TOPIC_NOT_FOUND" else ErrorCode.BAD_REQUEST
        await send_error(websocket, error_code, error, data.request_id)
        return

    await send_ack(websocket, data.topic, data.request_id)


async def handle_publish(
    websocket: WebSocket,
    data: ClientMessage,
) -> None:
    """Handle publish request."""
    if not data.topic:
        await send_error(
            websocket, ErrorCode.BAD_REQUEST, "topic is required", data.request_id
        )
        return

    if not data.message:
        await send_error(
            websocket, ErrorCode.BAD_REQUEST, "message is required", data.request_id
        )
        return

    if not data.message.id:
        await send_error(
            websocket,
            ErrorCode.BAD_REQUEST,
            "message.id must be a valid UUID",
            data.request_id,
        )
        return

    event_data = {
        "topic": data.topic,
        "message": data.message,
    }

    success, slow_consumers, error = await pubsub_manager.publish(
        data.topic, event_data
    )

    if not success:
        error_code = ErrorCode.TOPIC_NOT_FOUND if error == "TOPIC_NOT_FOUND" else ErrorCode.INTERNAL
        await send_error(websocket, error_code, error, data.request_id)
        return

    # Handle slow consumers - disconnect them with error
    for slow_consumer in slow_consumers:
        await send_error(
            slow_consumer.websocket,
            ErrorCode.SLOW_CONSUMER,
            "subscriber queue overflow",
        )
        await slow_consumer.close()

    await send_ack(websocket, data.topic, data.request_id)


async def handle_ping(websocket: WebSocket, data: ClientMessage) -> None:
    """Handle ping request."""
    await send_pong(websocket, data.request_id)


async def message_sender(websocket: WebSocket, subscriber: Subscriber) -> None:
    """Background task to send queued messages to subscriber."""
    try:
        while subscriber.is_active:
            try:
                # Wait for message with timeout for graceful shutdown
                message = await asyncio.wait_for(
                    subscriber.get_message(), timeout=1.0
                )
                # Send event to subscriber
                event_msg = ServerMessage(
                    type=ServerMessageType.EVENT,
                    topic=message["topic"],
                    message=message["message"],
                    ts=get_timestamp(),
                )
                success = await send_message(websocket, event_msg)
                if not success:
                    break
            except asyncio.TimeoutError:
                continue
            except Exception:
                break
    except Exception:
        pass


async def heartbeat_sender(websocket: WebSocket, stop_event: asyncio.Event) -> None:
    """Send periodic heartbeat pings to client."""
    try:
        while not stop_event.is_set():
            await asyncio.sleep(settings.HEARTBEAT_INTERVAL)
            if stop_event.is_set():
                break
            info_msg = ServerMessage(
                type=ServerMessageType.INFO,
                msg="ping",
                ts=get_timestamp(),
            )
            success = await send_message(websocket, info_msg)
            if not success:
                break
    except Exception:
        pass


@router.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket) -> None:
    """Main WebSocket endpoint for pub/sub operations."""
    await websocket.accept()

    # Generate a connection ID for tracking
    connection_id = str(uuid.uuid4())
    current_subscriber: Optional[Subscriber] = None
    stop_event = asyncio.Event()

    # Start heartbeat task
    heartbeat_task = asyncio.create_task(heartbeat_sender(websocket, stop_event))
    sender_task: Optional[asyncio.Task] = None

    try:
        while True:
            # Receive message
            try:
                raw_data = await websocket.receive_text()
            except WebSocketDisconnect:
                break

            # Parse JSON
            try:
                json_data = json.loads(raw_data)
            except json.JSONDecodeError:
                await send_error(
                    websocket, ErrorCode.BAD_REQUEST, "Invalid JSON"
                )
                continue

            # Validate message structure
            try:
                data = ClientMessage(**json_data)
            except ValidationError as e:
                await send_error(
                    websocket,
                    ErrorCode.BAD_REQUEST,
                    f"Invalid message format: {e.errors()[0]['msg']}",
                    json_data.get("request_id"),
                )
                continue

            # Route to appropriate handler
            if data.type == ClientMessageType.SUBSCRIBE:
                subscriber = await handle_subscribe(websocket, data)
                if subscriber and current_subscriber is None:
                    current_subscriber = subscriber
                    # Start message sender task
                    sender_task = asyncio.create_task(
                        message_sender(websocket, subscriber)
                    )

            elif data.type == ClientMessageType.UNSUBSCRIBE:
                await handle_unsubscribe(websocket, data)

            elif data.type == ClientMessageType.PUBLISH:
                await handle_publish(websocket, data)

            elif data.type == ClientMessageType.PING:
                await handle_ping(websocket, data)

    except WebSocketDisconnect:
        pass
    except Exception:
        pass
    finally:
        # Cleanup
        stop_event.set()

        if heartbeat_task:
            heartbeat_task.cancel()
            try:
                await heartbeat_task
            except asyncio.CancelledError:
                pass

        if sender_task:
            sender_task.cancel()
            try:
                await sender_task
            except asyncio.CancelledError:
                pass

        if current_subscriber:
            await current_subscriber.close()
            await pubsub_manager.remove_subscriber(current_subscriber.client_id)

        try:
            await websocket.close()
        except Exception:
            pass
