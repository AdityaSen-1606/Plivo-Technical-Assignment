import asyncio
import signal
from contextlib import asynccontextmanager
from typing import AsyncGenerator

from fastapi import FastAPI

from app.config import settings
from app.routes.health import router as health_router
from app.routes.topics import router as topics_router
from app.routes.websocket import router as websocket_router

# Shutdown event for graceful shutdown
shutdown_event = asyncio.Event()


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    """Application lifespan handler for startup and shutdown."""
    # Startup
    print(f"Starting Plivo Pub/Sub server on {settings.HOST}:{settings.PORT}")
    print(f"Max queue size: {settings.MAX_QUEUE_SIZE}")
    print(f"Heartbeat interval: {settings.HEARTBEAT_INTERVAL}s")

    yield

    # Shutdown
    print("Initiating graceful shutdown...")
    shutdown_event.set()

    # Wait for ongoing operations to complete
    await asyncio.sleep(1)
    print("Shutdown complete.")


app = FastAPI(
    title="Plivo Pub/Sub System",
    description="In-memory Pub/Sub system with WebSocket and REST APIs",
    version="1.0.0",
    lifespan=lifespan,
)

# Include routers
app.include_router(websocket_router)
app.include_router(topics_router)
app.include_router(health_router)


@app.get("/")
async def root() -> dict[str, str]:
    """Root endpoint."""
    return {
        "service": "Plivo Pub/Sub",
        "version": "1.0.0",
        "docs": "/docs",
    }


def main() -> None:
    """Main entry point."""
    import uvicorn

    uvicorn.run(
        "app.main:app",
        host=settings.HOST,
        port=settings.PORT,
        reload=False,
        log_level="info",
    )


if __name__ == "__main__":
    main()
