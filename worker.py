import asyncio
import json
import os

import asyncpg
import redis.asyncio as aioredis
from dotenv import load_dotenv
from openai import AsyncOpenAI

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL")
REDIS_URL = os.getenv("REDIS_URL")
DEEPSEEK_API_KEY = os.getenv("DEEPSEEK_API_KEY")

llm = AsyncOpenAI(
    api_key=DEEPSEEK_API_KEY,
    base_url="https://api.deepseek.com",
)


async def publish(redis_client: aioredis.Redis, task_id: str, event: dict):
    await redis_client.publish(f"task:{task_id}:events", json.dumps(event))


async def process_task(
    task_id: str, db_pool: asyncpg.Pool, redis_client: aioredis.Redis
):
    row = await db_pool.fetchrow(
        "SELECT prompt FROM tasks WHERE id = $1::uuid", task_id
    )
    if not row:
        print(f"[worker] Task {task_id} not found in DB, skipping.")
        return

    prompt = row["prompt"]

    # Mark task as running
    await db_pool.execute(
        "UPDATE tasks SET status = 'running', updated_at = now() WHERE id = $1::uuid",
        task_id,
    )
    await publish(redis_client, task_id, {"type": "status", "status": "running"})

    full_reply_parts: list[str] = []

    try:
        stream = await llm.chat.completions.create(
            model="deepseek-flash",
            messages=[
                {"role": "system", "content": "You are a concise, helpful assistant."},
                {"role": "user", "content": prompt},
            ],
            stream=True,
        )

        async for chunk in stream:
            delta = chunk.choices[0].delta
            if delta and delta.content:
                token = delta.content
                full_reply_parts.append(token)
                await publish(
                    redis_client,
                    task_id,
                    {"type": "token", "text": token},
                )

        final_reply = "".join(full_reply_parts)

        # Save final result in PostgreSQL
        await db_pool.execute(
            """
            UPDATE tasks
            SET status = 'completed', final_reply = $1, updated_at = now()
            WHERE id = $2::uuid
            """,
            final_reply,
            task_id,
        )
        await publish(redis_client, task_id, {"type": "status", "status": "completed"})
        print(f"[worker] Completed task {task_id}")

    except Exception as exc:
        await db_pool.execute(
            """
            UPDATE tasks
            SET status = 'failed', final_reply = $1, updated_at = now()
            WHERE id = $2::uuid
            """,
            str(exc),
            task_id,
        )
        await publish(
            redis_client, task_id, {"type": "error", "message": str(exc)}
        )
        print(f"[worker] Failed task {task_id}: {exc}")


async def main():
    db_pool = await asyncpg.create_pool(DATABASE_URL)
    redis_client = aioredis.from_url(REDIS_URL, decode_responses=True)
    print("[worker] Listening on Redis queue 'task_queue'...")

    try:
        while True:
            # Block until a task_id arrives in task_queue
            result = await redis_client.brpop("task_queue", timeout=0)
            if result:
                _, task_id = result
                print(f"[worker] Picked up task {task_id}")
                await process_task(task_id, db_pool, redis_client)
    finally:
        await redis_client.aclose()
        await db_pool.close()


if __name__ == "__main__":
    asyncio.run(main())