# Agent Workbench — Architecture & Code Guide

A hands-on learning project demonstrating how to build a **horizontally scalable, real-time AI streaming backend** using **FastAPI**, **Nginx**, **PostgreSQL**, **Redis (Lists + Pub/Sub)**, and a background **LLM worker**.

---

## High-Level Architecture

```mermaid
flowchart LR
    Browser["index.html (Browser)"]
    Nginx["nginx (:8080 -> :80)"]
    API1["api-1 (FastAPI :8000)"]
    API2["api-2 (FastAPI :8000)"]
    PG[("PostgreSQL (workbench)")]
    RedisList[("Redis List: task_queue")]
    RedisPubSub(("Redis Pub/Sub: task:<id>:events"))
    Worker["worker.py"]
    LLM["DeepSeek API"]

    Browser -- "POST /tasks & WS /ws/tasks/{id}" --> Nginx
    Nginx -- "Round-robin" --> API1
    Nginx -- "Round-robin" --> API2

    API1 & API2 -- "INSERT / SELECT tasks" --> PG
    API1 & API2 -- "LPUSH task_id" --> RedisList
    RedisPubSub -- "SUBSCRIBE (live events)" --> API1 & API2

    RedisList -- "BRPOP task_id" --> Worker
    Worker -- "Stream prompt" --> LLM
    LLM -- "Token stream" --> Worker
    Worker -- "UPDATE status & final_reply" --> PG
    Worker -- "PUBLISH status / token / error" --> RedisPubSub
```

### End-to-End Request Lifecycle

```mermaid
sequenceDiagram
    participant B as Browser (index.html)
    participant N as Nginx (:8080)
    participant A1 as api-1
    participant A2 as api-2
    participant DB as PostgreSQL
    participant R as Redis
    participant W as worker.py
    participant LLM as DeepSeek API

    B->>N: POST /tasks {"prompt": "..."}
    N->>A1: Forward HTTP request
    A1->>DB: INSERT task (status='queued')
    A1->>R: LPUSH task_queue <task_id>
    A1-->>B: 202 Accepted {task_id, handled_by: "api-1"}

    B->>N: WS /ws/tasks/<task_id>
    N->>A2: Upgrade WebSocket (different instance!)
    A2->>R: SUBSCRIBE task:<task_id>:events
    A2-->>B: {"type": "connected", "server": "api-2"}

    W->>R: BRPOP task_queue (receives task_id)
    W->>DB: UPDATE status='running'
    W->>R: PUBLISH {"type": "status", "status": "running"}
    R-->>A2: Deliver event
    A2-->>B: Forward via WebSocket

    W->>LLM: chat.completions.create(stream=True)
    loop For each streamed token
        LLM-->>W: token chunk
        W->>R: PUBLISH {"type": "token", "text": "..."}
        R-->>A2: Deliver token
        A2-->>B: Stream token to UI
    end

    W->>DB: UPDATE status='completed', final_reply=...
    W->>R: PUBLISH {"type": "status", "status": "completed"}
    R-->>A2: Deliver completion event
    A2-->>B: Forward via WebSocket
```

---

## Core Distributed-Systems Concepts Used Here

| Concept | Where It Is Used | Why It Matters |
| :--- | :--- | :--- |
| **Async Job Queue (Redis List)** | `LPUSH` in `api.py` + `BRPOP` in `worker.py` | LLM calls take seconds and shouldn't block HTTP handlers. A Redis List acts as a FIFO queue where **exactly one worker** pops each job. |
| **Event Broadcast (Redis Pub/Sub)** | `PUBLISH` in `worker.py` + `SUBSCRIBE` in `api.py` | Even if `api-1` created the task and `api-2` holds the user's WebSocket, Pub/Sub routes live tokens from the worker to whichever API instance (or multiple browser tabs!) is subscribed to `task:<id>:events`. |
| **Stateless API Replicas** | `api-1` & `api-2` behind `nginx` | Neither API instance stores task state or WebSocket routing tables in local memory; Postgres and Redis coordinate everything. |
| **Durable Storage vs. Ephemeral Messaging** | PostgreSQL vs. Redis Pub/Sub | Redis Pub/Sub is fire-and-forget (real-time delivery only). PostgreSQL stores the durable `prompt`, `status`, and `final_reply` so tasks can be queried anytime via `GET /tasks/{task_id}`. |

---

## File-by-File Breakdown

### 1. [`api.py`](./api.py) — FastAPI HTTP & WebSocket Gateway

The API server accepts tasks, serves task status from Postgres, and bridges Redis Pub/Sub events out to browser WebSockets.

| Lines | Section | What It Does |
| :--- | :--- | :--- |
| `1–19` | **Imports, Env & Globals** | Loads `.env` via `load_dotenv()`, reads `DATABASE_URL`, `REDIS_URL`, and `SERVER_NAME` (defaults to `"local-api"`, overridden to `api-1`/`api-2` in Docker Compose), and declares shared `db_pool` and `redis_client` placeholders. |
| `22–32` | **`lifespan` & App Init** | FastAPI lifecycle context manager. On startup, creates a PostgreSQL connection pool (`asyncpg.create_pool`) and an async Redis client (`decode_responses=True` so Redis returns Python `str` instead of `bytes`). On shutdown, cleanly closes both. |
| `35–36` | **`TaskCreate` Model** | Pydantic schema validating that `POST /tasks` receives JSON containing a `prompt: str`. |
| `39–41` | **`GET /health`** | Simple liveness endpoint returning `{"status": "ok", "server": SERVER_NAME}` — handy for verifying load balancing across `api-1` and `api-2`. |
| `44–55` | **`POST /tasks`** | Returns HTTP `202 Accepted` (meaning "queued for background processing"). Inserts a new row into `tasks` with `status='queued'`, pushes the generated UUID onto the `task_queue` Redis List (`lpush`), and returns `task_id`, `status`, and `handled_by` (`SERVER_NAME`). |
| `58–66` | **`GET /tasks/{task_id}`** | Fetches a task's durable record (`id`, `prompt`, `status`, `final_reply`, timestamps) from PostgreSQL by UUID, returning `404` if not found. |
| `69–92` | **`WS /ws/tasks/{task_id}`** | Accepts the browser's WebSocket connection, opens a **dedicated** Redis Pub/Sub subscriber on `task:{task_id}:events`, sends an initial `connected` event identifying which API server (`SERVER_NAME`) handled the socket, and forwards every incoming Redis `"message"` straight to the WebSocket. Cleans up (`unsubscribe` + `aclose`) in `finally`. |
| `94–99` | **`CORSMiddleware`** | Allows cross-origin browser requests (`*`) so `index.html` can be opened directly from disk (`file://`) or another port and still call `http://localhost:8080/tasks`. |

---

### 2. [`worker.py`](./worker.py) — Background LLM Worker

Runs as an independent process that pulls jobs off Redis, streams tokens from DeepSeek, broadcasts them over Pub/Sub, and saves the final result to PostgreSQL.

| Lines | Section | What It Does |
| :--- | :--- | :--- |
| `10–19` | **Config & LLM Client** | Loads `DATABASE_URL`, `REDIS_URL`, and `DEEPSEEK_API_KEY`. Configures `AsyncOpenAI` pointed at `https://api.deepseek.com` (DeepSeek exposes an OpenAI-compatible API). |
| `22–23` | **`publish()` Helper** | JSON-encodes an event dict and publishes it to Redis channel `task:{task_id}:events`. |
| `26–43` | **Start Task (`process_task`)** | Looks up the `prompt` in Postgres (skipping if missing), updates `status = 'running'`, and publishes `{"type": "status", "status": "running"}`. |
| `47–66` | **LLM Streaming Loop** | Calls `llm.chat.completions.create(..., stream=True)`. As each chunk arrives, appends `delta.content` to `full_reply_parts` and immediately publishes `{"type": "token", "text": token}` to Redis Pub/Sub so the browser renders tokens live. |
| `68–81` | **Persist Completion** | Joins all tokens into `final_reply`, updates PostgreSQL (`status = 'completed'`, `final_reply`, `updated_at`), and publishes `{"type": "status", "status": "completed"}`. |
| `83–96` | **Error Handling** | Catches any exception during LLM streaming, marks the task `status = 'failed'` in Postgres (saving the error text in `final_reply`), and publishes `{"type": "error", "message": ...}` to notify connected clients. |
| `99–118` | **Main Worker Loop** | Connects to Postgres and Redis, then loops forever on `await redis_client.brpop("task_queue", timeout=0)`. `BRPOP` **blocks** without busy-waiting until a `task_id` is pushed (paired with `LPUSH`, this creates a FIFO queue), then processes it. |

---

### 3. [`index.html`](./index.html) — Minimal Frontend Client

A single-file HTML/JS UI that talks to Nginx on `localhost:8080` to demonstrate HTTP submission and WebSocket streaming.

| Lines | Section | What It Does |
| :--- | :--- | :--- |
| `29–35` | **Endpoints & DOM Refs** | Points `BASE_HTTP` (`http://localhost:8080`) and `BASE_WS` (`ws://localhost:8080`) at Nginx, and tracks the single `activeSocket`. |
| `37–65` | **`connectWebSocket(taskId)`** | Closes any previous socket, opens `ws://localhost:8080/ws/tasks/{taskId}`, and handles four JSON message types: `connected` (displays which API server accepted the WS), `status` (`running`/`completed`), `token` (appends streamed text to `#output`), and `error`. |
| `67–81` | **Run Task Button** | Sends `POST /tasks` with `{ prompt }`, displays the returned `task_id` and `handled_by` API instance, and immediately connects the WebSocket for that `task_id`. |
| `83–88` | **Watch Existing Task ID** | Prompts for a `task_id` and subscribes to its live stream — useful for opening a **second browser tab** to watch the same running task simultaneously (Pub/Sub fan-out). |

---

### 4. [`nginx.conf`](./nginx.conf) — Reverse Proxy & Load Balancer

Sits in front of `api-1` and `api-2`, exposing a single entry point on port `80` (mapped to `8080` on your host).

| Lines | Section | What It Does |
| :--- | :--- | :--- |
| `4–7` | **`upstream fastapi_backend`** | Registers `api-1:8000` and `api-2:8000` in a load-balancing pool (defaults to round-robin). |
| `12–17` | **`location /`** | Proxies standard HTTP requests (`/health`, `/tasks`, `/tasks/{id}`) to `fastapi_backend` and forwards client IP/host headers. |
| `19–26` | **`location /ws/`** | Proxies WebSocket connections. Explicitly sets `proxy_http_version 1.1` plus `Upgrade` and `Connection "upgrade"` headers (required for the HTTP → WebSocket protocol switch), and raises `proxy_read_timeout 86400` (24 hours) so Nginx doesn't drop idle WebSockets after its default 60s timeout. |

---

### 5. [`init.sql`](./init.sql) — PostgreSQL Schema

Automatically executed by the Postgres Docker container the **first** time its `pgdata` volume is initialized (`/docker-entrypoint-initdb.d/init.sql`).

| Lines | Table | What It Does |
| :--- | :--- | :--- |
| `1–8` | **`tasks`** | Stores every task: auto-generated `UUID` primary key (`gen_random_uuid()`), `prompt`, `status` (`queued` → `running` → `completed`/`failed`), `final_reply`, and timestamps. |
| `10–16` | **`task_events`** | Prepared schema for storing granular task events (`JSONB`) linked to `tasks(id)` with `ON DELETE CASCADE`. Not yet written to by `api.py`/`worker.py`, but ready if you later want durable event replay/history. |

---

### 6. [`docker-compose.yml`](./docker-compose.yml) — Multi-Service Stack

Wires all 6 containers together on a shared Docker network where services reach each other by service name (`postgres`, `redis`, `api-1`, `api-2`, `worker`, `nginx`).

| Service | Role & Key Details |
| :--- | :--- |
| **`postgres`** | `postgres:16-alpine`, exposes `5432`, persists data in named volume `pgdata`, runs `init.sql` on first boot, includes `pg_isready` healthcheck. |
| **`redis`** | `redis:7-alpine`, maps host port `6380` → container `6379` (avoids colliding with any local Redis on 6379), includes `redis-cli ping` healthcheck. |
| **`api-1` & `api-2`** | Two identical FastAPI instances built from [`Dockerfile`](./Dockerfile), differentiated only by `SERVER_NAME: api-1` vs `api-2`. Wait for Postgres and Redis to be `service_healthy` before starting. |
| **`worker`** | Same image as the API containers, running `python worker.py`. You can scale workers independently (e.g., `docker compose up --scale worker=2`) and Redis `BRPOP` ensures each task is still processed once. |
| **`nginx`** | `nginx:1.27-alpine`, mounts `./nginx.conf` read-only, exposes port `8080` on the host, and load-balances across `api-1` and `api-2`. |

---

### 7. [`Dockerfile`](./Dockerfile) & [`pyproject.toml`](./pyproject.toml) — Packaging & Dependencies

- **`pyproject.toml`** declares the Python (`>=3.10`) dependencies: `fastapi`, `uvicorn[standard]` (includes WebSocket support), `asyncpg` (async Postgres driver), `redis` (async Redis client), `openai` (used to talk to DeepSeek), and `python-dotenv`.
- **`Dockerfile`** uses `python:3.12-slim` and copies the `uv` binary to install locked dependencies (`uv sync --frozen --no-dev`) **before** copying `api.py` and `worker.py` — so code edits reuse Docker's cached dependency layer. At runtime, `docker-compose.yml` runs `uv run --no-sync ...` to use the pre-built virtualenv directly without re-syncing.

---

## Fun Things to Try While Learning

1. **See cross-server WebSocket routing in action:** Open `index.html` and click **Run Task**. Notice the metadata line often shows `HTTP via: api-1 | WS connected via: api-2` (or vice versa) — yet tokens still stream smoothly because Redis Pub/Sub decouples the worker from whichever API instance holds the socket.
2. **Test Pub/Sub fan-out (1 → many):** Submit a task in one browser tab, copy the `Task ID`, and click **Watch Existing Task ID** in a second tab while it's streaming. Both tabs receive the same live tokens.
3. **Inspect durable state:** After a task finishes, visit `http://localhost:8080/tasks/<task_id>` in your browser to see the saved Postgres record.
4. **Scale workers:** Run `docker compose up --scale worker=2` and submit multiple prompts concurrently — Redis `LPUSH`/`BRPOP` distributes them across workers without duplicate execution.
