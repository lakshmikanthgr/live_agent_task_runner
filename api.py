import os
import json
from contextlib import asynccontextmanager

import asyncpg
import redis.asyncio as aioredis
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from pydantic import BaseModel
from fastapi.middleware.cors import CORSMiddleware

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL")
REDIS_URL = os.getenv("REDIS_URL")
SERVER_NAME = os.getenv("SERVER_NAME", "local-api")

db_pool: asyncpg.Pool | None = None
redis_client: aioredis.Redis | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global db_pool, redis_client
    db_pool = await asyncpg.create_pool(DATABASE_URL)
    redis_client = aioredis.from_url(REDIS_URL, decode_responses=True)
    yield
    await redis_client.aclose()
    await db_pool.close()


app = FastAPI(title="Agent Workbench API", lifespan=lifespan)


class TaskCreate(BaseModel):
    prompt: str


@app.get("/health")
async def health():
    return {"status": "ok", "server": SERVER_NAME}


@app.post("/tasks", status_code=202)
async def create_task(body: TaskCreate):
    row = await db_pool.fetchrow(
        "INSERT INTO tasks (prompt, status) VALUES ($1, 'queued') RETURNING id, status",
        body.prompt,
    )
    task_id = str(row["id"])

    # Push job to Redis list so exactly one worker picks it up
    await redis_client.lpush("task_queue", task_id)

    return {"task_id": task_id, "status": row["status"], "handled_by": SERVER_NAME}


@app.get("/tasks/{task_id}")
async def get_task(task_id: str):
    row = await db_pool.fetchrow(
        "SELECT id, prompt, status, final_reply, created_at, updated_at FROM tasks WHERE id = $1::uuid",
        task_id,
    )
    if not row:
        raise HTTPException(status_code=404, detail="Task not found")
    return dict(row)


@app.websocket("/ws/tasks/{task_id}")
async def task_events_ws(websocket: WebSocket, task_id: str):
    await websocket.accept()
    print(f"[{SERVER_NAME}] WebSocket connected for task {task_id}")

    # Dedicated Pub/Sub connection for this client
    pubsub = redis_client.pubsub()
    channel = f"task:{task_id}:events"
    await pubsub.subscribe(channel)

    try:
        # Let client know which server instance accepted the socket
        await websocket.send_text(
            json.dumps({"type": "connected", "server": SERVER_NAME, "task_id": task_id})
        )

        async for message in pubsub.listen():
            if message["type"] == "message":
                await websocket.send_text(message["data"])
    except WebSocketDisconnect:
        print(f"[{SERVER_NAME}] WebSocket disconnected for task {task_id}")
    finally:
        await pubsub.unsubscribe(channel)
        await pubsub.aclose()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)