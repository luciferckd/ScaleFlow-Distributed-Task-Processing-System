import json
import os
from datetime import UTC

import aiomysql
import httpx2
from redis.asyncio import Redis
from redis.exceptions import ResponseError

from contracts import QueueStats, Submission, SubmitInput, TaskStatus, ToolFailure

TASK_STREAM = "scaleflow:tasks"
WORKER_GROUP = "scaleflow-workers"
DEAD_LETTER_STREAM = "scaleflow:tasks:dead"


def database_options(timeout: float) -> dict:
    return {
        "host": os.getenv("DB_HOST", "mysql"),
        "port": int(os.getenv("DB_PORT", "3306")),
        "db": os.getenv("DB_NAME", "scaleflow"),
        "connect_timeout": timeout,
        "autocommit": True,
    }


class TaskAdapter:
    def __init__(self, client: httpx2.AsyncClient):
        self.client = client

    async def submit(self, args: SubmitInput, user_id: int, request_id: str) -> Submission:
        try:
            payload = json.dumps(args.payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
            args.title.encode("utf-8")
            size = len(payload.encode("utf-8"))
        except (ValueError, RecursionError) as exc:
            raise ToolFailure("INVALID_ARGUMENT", "The title and payload must be valid UTF-8 JSON values.") from exc
        if size > 256 * 1024:
            raise ToolFailure("INVALID_ARGUMENT", "The task payload exceeds 256 KiB.")

        response = await self.client.post(
            "/internal/mcp/tasks",
            headers={"X-Request-ID": request_id},
            json={
                "title": args.title,
                "payloadJson": payload,
                "userId": str(user_id),
                "idempotencyKey": args.idempotency_key,
                "priority": args.priority,
            },
        )
        if response.status_code == 409:
            raise ToolFailure("CONFLICT", "This idempotency key was already used with different inputs.")
        if response.status_code == 400:
            raise ToolFailure("INVALID_ARGUMENT", "The gateway rejected the task arguments.")
        response.raise_for_status()
        data = response.json()
        return Submission(task_id=data["taskId"], status=data["status"])


class StatusAdapter:
    def __init__(self, db_options: dict):
        self.db_options = db_options

    async def get(self, task_id: str, user_id: int) -> TaskStatus:
        connection = await aiomysql.connect(**self.db_options, init_command="SET time_zone = '+00:00'")
        try:
            async with connection.cursor() as cursor:
                await cursor.execute(
                    "SELECT status, COALESCE(retry_count, 0), updated_at FROM tasks "
                    "WHERE id = %s AND user_id = %s",
                    (int(task_id), user_id),
                )
                row = await cursor.fetchone()
        finally:
            connection.close()
        if row is None:
            raise ToolFailure("TASK_NOT_FOUND", "Task not found.")
        status, retries, updated_at = row
        return TaskStatus(
            task_id=task_id, status=status, retry_count=retries,
            updated_at=updated_at.replace(tzinfo=UTC) if updated_at else None,
        )


class QueueAdapter:
    def __init__(self, redis: Redis):
        self.redis = redis

    async def stats(self) -> QueueStats:
        try:
            groups = await self.redis.xinfo_groups(TASK_STREAM)
        except ResponseError as exc:
            if str(exc) != "no such key":
                raise
            groups = []

        workers = next((group for group in groups if group["name"] == WORKER_GROUP), {})
        return QueueStats(
            lag=workers.get("lag"),
            pending=workers.get("pending"),
            dead_letter_count=await self.redis.xlen(DEAD_LETTER_STREAM),
        )
