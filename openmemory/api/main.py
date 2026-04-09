import asyncio
import datetime
import json
import logging
import uuid
from contextlib import asynccontextmanager
from uuid import uuid4

from app.config import DEFAULT_APP_ID, USER_ID
from app.database import Base, SessionLocal, engine
from app.mcp_server import setup_mcp_server
from app.models import App, Memory, MemoryQueue, MemoryQueueStatus, MemoryState, MemoryStatusHistory, User
from app.routers import apps_router, backup_router, config_router, memories_router, stats_router
from app.utils.db import get_user_and_app
from app.utils.memory import get_memory_client
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi_pagination import add_pagination


async def _process_queue_item(item_id: int) -> None:
    """Process a single queued memory: run LLM extraction + embedding + DB write."""
    db = SessionLocal()
    try:
        item = db.query(MemoryQueue).filter(MemoryQueue.id == item_id).first()
        if not item:
            return

        item.status = MemoryQueueStatus.processing
        db.commit()

        try:
            memory_client = get_memory_client()
            meta = item.metadata_ or {}
            infer = meta.pop("infer", True)
            response = await asyncio.to_thread(
                memory_client.add,
                item.text,
                user_id=item.user_id,
                metadata=meta,
                infer=infer,
            )

            # Mirror the DB-sync logic from the original add_memories
            user, app_obj = get_user_and_app(db, user_id=item.user_id, app_id=item.client_name)
            if isinstance(response, dict) and "results" in response:
                for result in response["results"]:
                    memory_id = uuid.UUID(result["id"])
                    memory = db.query(Memory).filter(Memory.id == memory_id).first()

                    if result["event"] == "ADD":
                        if not memory:
                            memory = Memory(
                                id=memory_id,
                                user_id=user.id,
                                app_id=app_obj.id,
                                content=result["memory"],
                                state=MemoryState.active,
                            )
                            db.add(memory)
                        else:
                            memory.state = MemoryState.active
                            memory.content = result["memory"]
                        db.add(MemoryStatusHistory(
                            memory_id=memory_id,
                            changed_by=user.id,
                            old_state=MemoryState.deleted if memory else None,
                            new_state=MemoryState.active,
                        ))
                    elif result["event"] == "DELETE":
                        if memory:
                            memory.state = MemoryState.deleted
                            memory.deleted_at = datetime.datetime.now(datetime.UTC)
                            db.add(MemoryStatusHistory(
                                memory_id=memory_id,
                                changed_by=user.id,
                                old_state=MemoryState.active,
                                new_state=MemoryState.deleted,
                            ))

            item.status = MemoryQueueStatus.done
            item.processed_at = datetime.datetime.now(datetime.UTC)
            db.commit()
            logging.info(f"[queue] item {item_id} processed successfully")

        except Exception as e:
            db.rollback()
            item = db.query(MemoryQueue).filter(MemoryQueue.id == item_id).first()
            if item:
                item.retry_count = (item.retry_count or 0) + 1
                item.status = MemoryQueueStatus.failed if item.retry_count >= 3 else MemoryQueueStatus.pending
                item.error = str(e)
                db.commit()
            logging.error(f"[queue] item {item_id} failed (attempt {item.retry_count}): {e}")
    finally:
        db.close()


async def memory_queue_worker() -> None:
    """Poll the memory_queue table every 10 s and dispatch pending items."""
    logging.info("[queue] background worker started")
    while True:
        try:
            db = SessionLocal()
            try:
                pending = (
                    db.query(MemoryQueue)
                    .filter(
                        MemoryQueue.status == MemoryQueueStatus.pending,
                        MemoryQueue.retry_count < 3,
                    )
                    .order_by(MemoryQueue.created_at)
                    .limit(5)
                    .all()
                )
                ids = [item.id for item in pending]
            finally:
                db.close()

            for item_id in ids:
                asyncio.create_task(_process_queue_item(item_id))

        except Exception as e:
            logging.error(f"[queue] worker poll error: {e}")

        await asyncio.sleep(10)


@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(memory_queue_worker())
    yield
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass


app = FastAPI(title="OpenMemory API", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Create all tables
Base.metadata.create_all(bind=engine)

# Check for USER_ID and create default user if needed
def create_default_user():
    db = SessionLocal()
    try:
        # Check if user exists
        user = db.query(User).filter(User.user_id == USER_ID).first()
        if not user:
            # Create default user
            user = User(
                id=uuid4(),
                user_id=USER_ID,
                name="Default User",
                created_at=datetime.datetime.now(datetime.UTC)
            )
            db.add(user)
            db.commit()
    finally:
        db.close()


def create_default_app():
    db = SessionLocal()
    try:
        user = db.query(User).filter(User.user_id == USER_ID).first()
        if not user:
            return

        # Check if app already exists
        existing_app = db.query(App).filter(
            App.name == DEFAULT_APP_ID,
            App.owner_id == user.id
        ).first()

        if existing_app:
            return

        app = App(
            id=uuid4(),
            name=DEFAULT_APP_ID,
            owner_id=user.id,
            created_at=datetime.datetime.now(datetime.UTC),
            updated_at=datetime.datetime.now(datetime.UTC),
        )
        db.add(app)
        db.commit()
    finally:
        db.close()

# Create default user on startup
create_default_user()
create_default_app()

# Setup MCP server
setup_mcp_server(app)

# Include routers
app.include_router(memories_router)
app.include_router(apps_router)
app.include_router(stats_router)
app.include_router(config_router)
app.include_router(backup_router)

# Add pagination support
add_pagination(app)
