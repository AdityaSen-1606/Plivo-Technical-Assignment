# Plivo Pub/Sub System

A simple, real-time publish-subscribe messaging system built with FastAPI and WebSockets.

## What is Pub/Sub?

Think of it like a radio station:
- **Topics** = Radio channels (e.g., "orders", "notifications")
- **Publishers** = People who broadcast messages
- **Subscribers** = People who tune in to listen

When someone publishes a message to a topic, everyone subscribed to that topic receives it instantly.

## Quick Start

### Install Dependencies

```bash
pip install -r requirements.txt
```

### Run the Server

```bash
uvicorn app.main:app --port 8000
```

### Using Docker (Alternative)

```bash
docker-compose up
```

The server will be running at `http://localhost:8000`

---

## How It Works

### System Flow Diagram

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                              STARTUP                                         │
├──────────────────────────────────────────────────────────────────────────────┤
│  uvicorn app.main:app --port 8000                                            │
│       │                                                                      │
│       ▼                                                                      │
│  PubSubManager() initialized                                                 │
│  _topics = {}, _subscribers = {}                                             │
└──────────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│                         CREATE TOPIC (REST)                                  │
├──────────────────────────────────────────────────────────────────────────────┤
│  POST /topics {"name": "orders"}                                             │
│       │                                                                      │
│       ▼                                                                      │
│  _topics = {"orders": Topic(subscribers={}, messages=0)}                     │
└──────────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│                        SUBSCRIBE (WebSocket)                                 │
├──────────────────────────────────────────────────────────────────────────────┤
│  Connect: ws://localhost:8000/ws                                             │
│  Send: {"type": "subscribe", "topic": "orders", "client_id": "sub1"}         │
│       │                                                                      │
│       ▼                                                                      │
│  Subscriber created with Queue(maxsize=100)                                  │
│  _topics["orders"].subscribers["sub1"] = Subscriber                          │
│  message_sender task started                                                 │
│       │                                                                      │
│       ▼                                                                      │
│  ACK sent back                                                               │
└──────────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│                         PUBLISH (WebSocket)                                  │
├──────────────────────────────────────────────────────────────────────────────┤
│  Send: {"type": "publish", "topic": "orders", "message": {...}}              │
│       │                                                                      │
│       ▼                                                                      │
│  pubsub_manager.publish("orders", message)                                   │
│       │                                                                      │
│       ├──► subscriber1.queue.put(message)                                    │
│       ├──► subscriber2.queue.put(message)                                    │
│       └──► subscriberN.queue.put(message)                                    │
│       │                                                                      │
│       ▼                                                                      │
│  Each message_sender reads queue → sends EVENT to WebSocket                  │
│       │                                                                      │
│       ▼                                                                      │
│  ACK sent to publisher                                                       │
└──────────────────────────────────────────────────────────────────────────────┘
```

### Message Fan-Out Diagram

```
                    ┌─────────────┐
                    │  Publisher  │
                    └──────┬──────┘
                           │
                    {"type": "publish", "topic": "orders", "message": {...}}
                           │
                           ▼
                    ┌─────────────┐
                    │   Topic:    │
                    │  "orders"   │
                    └──────┬──────┘
                           │
           ┌───────────────┼───────────────┐
           │               │               │
           ▼               ▼               ▼
    ┌────────────┐  ┌────────────┐  ┌────────────┐
    │subscriber-1│  │subscriber-2│  │subscriber-N│
    │   Queue    │  │   Queue    │  │   Queue    │
    └─────┬──────┘  └─────┬──────┘  └─────┬──────┘
          │               │               │
          ▼               ▼               ▼
       EVENT           EVENT           EVENT
    (WebSocket)     (WebSocket)     (WebSocket)
```

---

## REST API

### Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/health` | Check if server is running |
| GET | `/stats` | Get system statistics |
| POST | `/topics` | Create a new topic |
| GET | `/topics` | List all topics |
| DELETE | `/topics/{name}` | Delete a topic |

### REST Examples

#### 1. Health Check
```bash
curl http://localhost:8000/health
```
**Response:**
```json
{
    "uptime_sec": 25,
    "topics": 0,
    "subscribers": 0
}
```

#### 2. Create Topic
```bash
curl -X POST http://localhost:8000/topics \
  -H "Content-Type: application/json" \
  -d '{"name": "orders"}'
```
**Response (201 Created):**
```json
{
    "status": "created",
    "topic": "orders"
}
```

**Response (Topic already exists):**
```json
{
    "detail": "Topic 'orders' already exists"
}
```

#### 3. List Topics
```bash
curl http://localhost:8000/topics
```
**Response:**
```json
{
    "topics": [
        {
            "name": "orders",
            "subscribers": 0
        },
        {
            "name": "notifications",
            "subscribers": 0
        }
    ]
}
```

#### 4. Get Stats
```bash
curl http://localhost:8000/stats
```
**Response:**
```json
{
    "topics": {
        "orders": {
            "messages": 1,
            "subscribers": 1
        },
        "notifications": {
            "messages": 0,
            "subscribers": 0
        }
    }
}
```

#### 5. Delete Topic
```bash
curl -X DELETE http://localhost:8000/topics/notifications
```
**Response (200 OK):**
```json
{
    "status": "deleted",
    "topic": "notifications"
}
```

**Response (404 Not Found):**
```json
{
    "detail": "Topic 'notifications' not found"
}
```

---

## WebSocket API

### Connect

```bash
wscat -c ws://localhost:8000/ws
```

### Message Types

**Subscribe to a topic:**
```json
{"type": "subscribe", "topic": "orders", "client_id": "sub1", "request_id": "req-001"}
```

**Publish a message:**
```json
{"type": "publish", "topic": "orders", "message": {"id": "550e8400-e29b-41d4-a716-446655440000", "payload": {"order_id": "ORD-123", "amount": 99.5}}, "request_id": "pub-001"}
```

**Ping (keep connection alive):**
```json
{"type": "ping", "request_id": "ping-001"}
```

**Unsubscribe from a topic:**
```json
{"type": "unsubscribe", "topic": "orders", "client_id": "sub1", "request_id": "unsub-001"}
```

### Server Response Types

| Type | Description |
|------|-------------|
| `ack` | Operation completed successfully |
| `event` | New message delivered to subscriber |
| `error` | Something went wrong |
| `pong` | Response to ping |
| `info` | Server heartbeat (ping every 30 seconds) |

---

## Live Examples

### Example 1: Subscriber Receives Messages

```bash
~/Desktop/Plivo/plivo-pubsub ❯ wscat -c ws://localhost:8000/ws
Connected (press CTRL+C to quit)

# Subscribe to "orders" topic
> {"type": "subscribe", "topic": "orders", "client_id": "subscriber-1", "request_id": "req-001"}
< {"type":"ack","request_id":"req-001","topic":"orders","status":"ok","ts":"2026-03-06T07:26:16.828418Z"}

# Server sends heartbeat pings every 30 seconds
< {"type":"info","msg":"ping","ts":"2026-03-06T07:26:32.504062Z"}
< {"type":"info","msg":"ping","ts":"2026-03-06T07:27:02.506664Z"}

# Message arrives from publisher!
< {"type":"event","topic":"orders","message":{"id":"550e8400-e29b-41d4-a716-446655440000","payload":{"order_id":"ORD-123","amount":99.5,"currency":"USD"}},"ts":"2026-03-06T07:28:45.203001Z"}

# More heartbeats...
< {"type":"info","msg":"ping","ts":"2026-03-06T07:29:02.515707Z"}

# Unsubscribe
> {"type": "unsubscribe", "topic": "orders", "client_id": "subscriber-1", "request_id": "unsub-001"}
< {"type":"ack","request_id":"unsub-001","topic":"orders","status":"ok","ts":"2026-03-06T07:32:41.132727Z"}
```

### Example 2: Publisher Sends Messages

```bash
~ ❯ wscat -c ws://localhost:8000/ws
Connected (press CTRL+C to quit)

# Publish a message to "orders" topic
> {"type": "publish", "topic": "orders", "message": {"id": "550e8400-e29b-41d4-a716-446655440000", "payload": {"order_id": "ORD-123", "amount": 99.5, "currency": "USD"}}, "request_id": "pub-001"}
< {"type":"ack","request_id":"pub-001","topic":"orders","status":"ok","ts":"2026-03-06T07:28:45.202263Z"}

# Server heartbeats
< {"type":"info","msg":"ping","ts":"2026-03-06T07:29:01.895602Z"}
< {"type":"info","msg":"ping","ts":"2026-03-06T07:29:31.896707Z"}

# Try to publish to non-existent topic - ERROR!
> {"type": "publish", "topic": "nonexistent", "message": {"id": "123", "payload": "test"}, "request_id": "err-001"}
< {"type":"error","request_id":"err-001","error":{"code":"TOPIC_NOT_FOUND","message":"TOPIC_NOT_FOUND"},"ts":"2026-03-06T07:33:50.969107Z"}
```

### Example 3: Multiple Subscribers

```bash
# Terminal 1: subscriber-1 subscribes
~ ❯ wscat -c ws://localhost:8000/ws
> {"type": "subscribe", "topic": "orders", "client_id": "subscriber-1", "request_id": "req-001"}
< {"type":"ack","request_id":"req-001","topic":"orders","status":"ok","ts":"..."}

# Terminal 2: subscriber-2 subscribes
~ ❯ wscat -c ws://localhost:8000/ws
> {"type": "subscribe", "topic": "orders", "client_id": "subscriber-2", "request_id": "req-002"}
< {"type":"ack","request_id":"req-002","topic":"orders","status":"ok","ts":"..."}

# Terminal 3: Publisher sends a message
~ ❯ wscat -c ws://localhost:8000/ws
> {"type": "publish", "topic": "orders", "message": {"id": "uuid", "payload": {"order": "data"}}, "request_id": "pub-001"}
< {"type":"ack","request_id":"pub-001","topic":"orders","status":"ok","ts":"..."}

# BOTH subscriber-1 and subscriber-2 receive the event!
< {"type":"event","topic":"orders","message":{"id":"uuid","payload":{"order":"data"}},"ts":"..."}
```

### Example 4: Ping/Pong

```bash
~ ❯ wscat -c ws://localhost:8000/ws
Connected (press CTRL+C to quit)

# Send ping
> {"type": "ping", "request_id": "ping-001"}
< {"type":"pong","request_id":"ping-001","ts":"2026-03-06T07:30:36.129948Z"}

# Server also sends periodic heartbeats
< {"type":"info","msg":"ping","ts":"2026-03-06T07:30:55.596454Z"}
```

### Example 5: Error Handling

```bash
# Invalid JSON
>
< {"type":"error","error":{"code":"BAD_REQUEST","message":"Invalid JSON"},"ts":"..."}

# Topic not found
> {"type": "publish", "topic": "nonexistent", "message": {"id": "123", "payload": "test"}, "request_id": "err-001"}
< {"type":"error","request_id":"err-001","error":{"code":"TOPIC_NOT_FOUND","message":"TOPIC_NOT_FOUND"},"ts":"..."}

# Not subscribed
> {"type": "unsubscribe", "topic": "orders", "client_id": "sub1", "request_id": "unsub-001"}
< {"type":"error","request_id":"unsub-001","error":{"code":"BAD_REQUEST","message":"NOT_SUBSCRIBED"},"ts":"..."}
```

---

## Project Structure

```
plivo-pubsub/
├── app/
│   ├── main.py              # FastAPI app entry point
│   ├── config.py            # Settings (port, queue size, etc.)
│   ├── models.py            # Data models for messages
│   ├── pubsub/
│   │   ├── manager.py       # Core Pub/Sub logic
│   │   └── subscriber.py    # Subscriber class
│   └── routes/
│       ├── websocket.py     # WebSocket handlers
│       ├── topics.py        # REST API for topics
│       └── health.py        # Health check endpoints
├── Dockerfile
├── docker-compose.yml
└── requirements.txt
```

---

## Configuration

Environment variables:

| Variable | Default | Description |
|----------|---------|-------------|
| `HOST` | `0.0.0.0` | Server host |
| `PORT` | `8000` | Server port |
| `MAX_QUEUE_SIZE` | `100` | Max messages per subscriber queue |
| `HEARTBEAT_INTERVAL` | `30` | Seconds between server heartbeats |
| `SHUTDOWN_TIMEOUT` | `30` | Graceful shutdown timeout |

---

## Key Features

- **Real-time messaging** - Messages delivered instantly via WebSockets
- **Multiple subscribers** - Many clients can subscribe to the same topic
- **Fan-out delivery** - Every subscriber receives each message
- **Backpressure handling** - Slow consumers are disconnected (queue full = `SLOW_CONSUMER` error)
- **Heartbeat support** - Server pings every 30 seconds to keep connections alive
- **In-memory storage** - Fast but data is lost on restart
- **Thread-safe** - Uses asyncio locks to handle concurrent connections

---

## Error Codes

| Code | Meaning |
|------|---------|
| `BAD_REQUEST` | Invalid message format or not subscribed |
| `TOPIC_NOT_FOUND` | Topic doesn't exist |
| `SLOW_CONSUMER` | Subscriber queue is full |
| `UNAUTHORIZED` | Not allowed to perform action |
| `INTERNAL` | Server error |

---

## Interactive API Docs

Once the server is running, visit:
- **Swagger UI**: `http://localhost:8000/docs`
- **ReDoc**: `http://localhost:8000/redoc`

---

## Testing with wscat

```bash
# Install wscat
npm install -g wscat

# Connect to WebSocket
wscat -c ws://localhost:8000/ws
```

---

## Dependencies

- **FastAPI** - Web framework
- **Uvicorn** - ASGI server
- **WebSockets** - Real-time communication
- **Pydantic** - Data validation
