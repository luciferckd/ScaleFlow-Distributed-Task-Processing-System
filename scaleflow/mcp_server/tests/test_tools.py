import asyncio
import json
import re
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock

import httpx2
import pytest
from mcp import Client
from mcp.client.streamable_http import streamable_http_client
from redis.exceptions import ConnectionError, ResponseError

from adapters import QueueAdapter, StatusAdapter, TaskAdapter
from server import Principal, create_app

URL = "http://127.0.0.1/mcp"
USER_TOKEN = "u" * 43
OPERATOR_TOKEN = "o" * 43


@asynccontextmanager
async def connect(app, token, *, mode="auto"):
    async with httpx2.AsyncClient(
        transport=httpx2.ASGITransport(app=app), headers={"Authorization": f"Bearer {token}"}
    ) as http:
        async with Client(streamable_http_client(URL, http_client=http), mode=mode) as client:
            yield client


def make_app(gateway, status, redis, **kwargs):
    task = TaskAdapter(httpx2.AsyncClient(base_url="http://api:5000", transport=httpx2.MockTransport(gateway)))
    return create_app(
        {USER_TOKEN: Principal(user_id=17), OPERATOR_TOKEN: Principal(user_id=18, operator=True)},
        task, status, QueueAdapter(redis), **kwargs,
    )


@pytest.mark.parametrize("mode", ["auto", "legacy"])
def test_streamable_http_tools(monkeypatch, mode):
    def gateway(request):
        assert request.url.path == "/internal/mcp/tasks"
        assert re.fullmatch("[0-9a-f]{32}", request.headers["x-request-id"])
        assert json.loads(request.content) == {
            "title": "Example task", "payloadJson": '{"a":2,"b":1}',
            "userId": "17", "idempotencyKey": "submission-1", "priority": 3,
        }
        return httpx2.Response(201, json={"taskId": "9007199254740993", "status": "PENDING"})

    cursor = AsyncMock()
    cursor.__aenter__.return_value = cursor
    cursor.fetchone.side_effect = [("COMPLETED", 0, None), None]
    connection = AsyncMock()
    connection.cursor = lambda: cursor
    connection.close = lambda: None
    monkeypatch.setattr("adapters.aiomysql.connect", AsyncMock(return_value=connection))

    redis = AsyncMock()
    redis.xinfo_groups.return_value = [
        {"name": "scaleflow-workers", "lag": None, "pending": 2},
        {"name": "other", "lag": 10, "pending": 4},
    ]
    redis.xlen.return_value = 4
    app = make_app(gateway, StatusAdapter({}), redis)

    async def check():
        async with app.router.lifespan_context(app):
            async with httpx2.AsyncClient(transport=httpx2.ASGITransport(app=app)) as http:
                page = await http.get("http://127.0.0.1/test/")
                assert page.status_code == 200 and "MCP test console" in page.text
                assert (await http.get("http://127.0.0.1/test/console.js")).status_code == 200
                assert (await http.get(URL)).status_code == 401
            async with connect(app, USER_TOKEN, mode=mode) as user:
                assert {item.name for item in (await user.list_tools()).tools} == {"submit_task", "get_task_status"}
                submission = await user.call_tool("submit_task", {
                    "title": "Example task", "payload": {"b": 1, "a": 2}, "idempotency_key": "submission-1",
                })
                assert submission.structured_content == {"task_id": "9007199254740993", "status": "PENDING"}
                completed = await user.call_tool("get_task_status", {"task_id": "9007199254740993"})
                assert completed.structured_content == {
                    "task_id": "9007199254740993", "status": "COMPLETED", "retry_count": 0, "updated_at": None,
                }
                assert cursor.execute.await_args.args[1] == (9007199254740993, 17)
                invalid = await user.call_tool("get_task_status", {"task_id": "1", "user_id": 18})
                assert invalid.is_error and invalid.structured_content["code"] == "INVALID_ARGUMENT"
                forbidden = await user.call_tool("get_queue_stats")
                assert forbidden.is_error and forbidden.structured_content["code"] == "FORBIDDEN"
                redis.xinfo_groups.assert_not_called()

            async with connect(app, OPERATOR_TOKEN, mode=mode) as operator:
                assert "get_queue_stats" in {item.name for item in (await operator.list_tools()).tools}
                other_users_task = await operator.call_tool("get_task_status", {"task_id": "9007199254740993"})
                assert other_users_task.is_error and other_users_task.structured_content["code"] == "TASK_NOT_FOUND"
                assert cursor.execute.await_args.args[1] == (9007199254740993, 18)
                metrics = await operator.call_tool("get_queue_stats")
                assert metrics.structured_content == {"lag": None, "pending": 2, "dead_letter_count": 4}
                redis.xinfo_groups.assert_awaited_once_with("scaleflow:tasks")
                redis.xlen.assert_awaited_once_with("scaleflow:tasks:dead")

    asyncio.run(check())


def test_tool_errors_and_uninitialized_queue():
    async def gateway(_request):
        await asyncio.sleep(5)

    redis = AsyncMock()
    redis.xinfo_groups.side_effect = [ResponseError("no such key"), ConnectionError("offline")]
    redis.xlen.return_value = 0
    app = make_app(gateway, StatusAdapter({}), redis, timeout=0.1)

    async def check():
        async with app.router.lifespan_context(app), connect(app, OPERATOR_TOKEN) as operator:
            empty = await operator.call_tool("get_queue_stats")
            assert empty.structured_content == {"lag": None, "pending": None, "dead_letter_count": 0}
            offline = await operator.call_tool("get_queue_stats")
            assert offline.is_error and offline.structured_content["code"] == "DEPENDENCY_UNAVAILABLE"
            timeout = await operator.call_tool("submit_task", {"title": "Task", "payload": None, "idempotency_key": "k"})
            assert timeout.is_error and timeout.structured_content["code"] == "DEADLINE_EXCEEDED"

    asyncio.run(check())


def test_per_user_rate_limit():
    app = make_app(lambda _: None, StatusAdapter({}), AsyncMock(), rate_limit=1)

    async def check():
        async with app.router.lifespan_context(app):
            async with httpx2.AsyncClient(transport=httpx2.ASGITransport(app=app)) as http:
                headers = {"Authorization": f"Bearer {USER_TOKEN}"}
                await http.post(URL, headers=headers, json={})
                limited = await http.post(URL, headers=headers, json={})
                assert limited.status_code == 429 and int(limited.headers["Retry-After"]) > 0
                operator = await http.post(URL, headers={"Authorization": f"Bearer {OPERATOR_TOKEN}"}, json={})
                assert operator.status_code != 429

    asyncio.run(check())
