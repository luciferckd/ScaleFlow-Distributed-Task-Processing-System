# ScaleFlow

## Python MCP server

The Python Model Context Protocol (MCP) server lets an AI host submit ScaleFlow tasks, check their progress, and inspect queue health over Streamable HTTP. [MCP transport specification](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports)

| Tool | Adapter | Tool contract |
| --- | --- | --- |
| `submit_task` | Task adapter → Node.js API | Accept `title`, `payload` (any JSON value up to 256 KiB), `idempotency_key`, and optional `priority` (default 3). Return a decimal-string `task_id` and the initial `PENDING` status after the task and outbox event commit. |
| `get_task_status` | Status adapter → MySQL | Accept a decimal-string `task_id`. Return the caller's task status, retry count, and last update in UTC. |
| `get_queue_stats` | Queue adapter → Redis Streams | Take no arguments. Return `lag` and `pending` for the `scaleflow-workers` group and `dead_letter_count` for `scaleflow:tasks:dead`. Only operators can call this tool. Unknown values for lag or pending entries are `null`. |

The gateway stores submission keys per user in the same transaction as the task and outbox event. Retry with the same key and inputs to recover the original task ID after a timeout. Use a fresh key for each new task, such as a UUID. Reusing a key with changed inputs returns `CONFLICT`. The existing outbox publisher and worker handle delivery, execution, and retries.

### Run locally with Docker Compose

From the `scaleflow/` directory, add these settings to `.env`. Generate separate values for the gateway token, database password, and each client token with `python -c "import secrets; print(secrets.token_urlsafe(32))"`. Set each client's `user_id` to its ScaleFlow user ID and grant `operator` only to clients that should see queue-wide metrics.

```dotenv
MCP_GATEWAY_TOKEN=replace_with_gateway_token
MCP_DB_PASSWORD=replace_with_status_db_password
MCP_CLIENTS='{"replace_with_client_token":{"user_id":1,"operator":false}}'
```

```sh
docker compose --profile mcp up -d --build
```

The profile applies the submission migration and provisions a MySQL account with read access to task status columns on both new and existing volumes. Connect a Streamable HTTP client to `http://127.0.0.1:8000/mcp` with an `Authorization: Bearer <client token>` header. The port, per-call backend deadline, and per-user request limit are configurable through `MCP_PORT` (8000), `MCP_TIMEOUT_SECONDS` (5), and `MCP_RATE_LIMIT_PER_MINUTE` (60).

To run a separate local test stack alongside an existing ScaleFlow deployment, set these values in `.env`. A distinct Compose project uses its own containers and volumes.

```dotenv
COMPOSE_PROJECT_NAME=scaleflow-mcp-local
MYSQL_HOST_PORT=3307
REDIS_HOST_PORT=6380
API_HOST_PORT=5001
API_BIND_ADDRESS=127.0.0.1
```

### Test in a browser

1. With the MCP profile running, open `http://127.0.0.1:8000/test/`. Paste a token from `MCP_CLIENTS` and click **Connect**.
2. Click **Submit task** to send the sample payload. The console fills in the task ID. Submit again with the same key and inputs to verify that the same ID comes back.
3. Click **Check status** after the worker has run. A successful task reaches `COMPLETED`.
4. Connect with a token configured with `"operator":true` and click **Refresh queue** to read lag, pending entries, and dead letters.

The console calls the same authenticated `/mcp` endpoint as other clients. **Last response** shows the tool output or error.

Tool errors include `INVALID_ARGUMENT`, `TASK_NOT_FOUND` (including tasks outside the caller's account), `FORBIDDEN`, `CONFLICT`, `DEPENDENCY_UNAVAILABLE`, and `DEADLINE_EXCEEDED`. Match the MCP request ID in the gateway and use the task ID to follow execution in worker logs. [MCP tool error handling](https://modelcontextprotocol.io/specification/2026-07-28/server/tools#error-handling)

To run the protocol tests, install the dependencies from `mcp_server/requirements.txt` and `pytest`, then run `python -m pytest tests` from `mcp_server/`.

## Project Structure

```
scaleflow/
├── api_gateway/          # Express API Gateway (Routing, Auth, DB/Redis Client)
│   ├── src/
│   │   ├── config/       # Database & Redis configurations
│   │   ├── controllers/  # Request handlers
│   │   ├── middlewares/  # Error & authentication middlewares
│   │   ├── routes/       # API route definitions
│   │   ├── services/     # Core business & gateway logic
│   │   ├── utils/        # Utility helpers
│   │   ├── app.js        # Express app initialization
│   │   └── server.js     # Server entrypoint
│   ├── .env.example
│   └── package.json
├── worker_service/       # Background Worker Service (Async jobs & queues)
│   ├── src/
│   │   ├── config/       # Worker DB & Redis configs
│   │   ├── jobs/         # Job definitions
│   │   ├── workers/      # Queue consumers/workers
│   │   ├── utils/        # Utility helpers
│   │   └── index.js      # Worker entrypoint
│   ├── .env.example
│   └── package.json
├── mcp_server/           # Python MCP service and backend adapters
├── database/             # Database Schemas & Migrations
│   ├── migrations/       # SQL migration scripts
│   ├── seeds/            # Initial seed data
│   └── schema.sql        # Database schema definitions
└── tests/                # Automated Tests
    ├── unit/             # Unit tests
    └── integration/      # Integration tests
```
