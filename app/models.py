from datetime import datetime
from enum import Enum
from typing import Any, Optional

from pydantic import BaseModel, Field


class ClientMessageType(str, Enum):
    SUBSCRIBE = "subscribe"
    UNSUBSCRIBE = "unsubscribe"
    PUBLISH = "publish"
    PING = "ping"


class ServerMessageType(str, Enum):
    ACK = "ack"
    EVENT = "event"
    ERROR = "error"
    PONG = "pong"
    INFO = "info"


class ErrorCode(str, Enum):
    BAD_REQUEST = "BAD_REQUEST"
    TOPIC_NOT_FOUND = "TOPIC_NOT_FOUND"
    SLOW_CONSUMER = "SLOW_CONSUMER"
    UNAUTHORIZED = "UNAUTHORIZED"
    INTERNAL = "INTERNAL"


class Message(BaseModel):
    id: str
    payload: Any


class ErrorDetail(BaseModel):
    code: ErrorCode
    message: str


class ClientMessage(BaseModel):
    type: ClientMessageType
    topic: Optional[str] = None
    message: Optional[Message] = None
    client_id: Optional[str] = None
    last_n: Optional[int] = Field(default=0, ge=0)
    request_id: Optional[str] = None


class ServerMessage(BaseModel):
    type: ServerMessageType
    request_id: Optional[str] = None
    topic: Optional[str] = None
    message: Optional[Message] = None
    error: Optional[ErrorDetail] = None
    status: Optional[str] = None
    msg: Optional[str] = None
    ts: str = Field(default_factory=lambda: datetime.utcnow().isoformat() + "Z")


class CreateTopicRequest(BaseModel):
    name: str = Field(..., min_length=1)


class CreateTopicResponse(BaseModel):
    status: str
    topic: str


class DeleteTopicResponse(BaseModel):
    status: str
    topic: str


class TopicInfo(BaseModel):
    name: str
    subscribers: int


class ListTopicsResponse(BaseModel):
    topics: list[TopicInfo]


class HealthResponse(BaseModel):
    uptime_sec: int
    topics: int
    subscribers: int


class TopicStats(BaseModel):
    messages: int
    subscribers: int


class StatsResponse(BaseModel):
    topics: dict[str, TopicStats]
