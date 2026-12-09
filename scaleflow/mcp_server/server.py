import asyncio
import hashlib
import logging
import math
import os
import re
from collections import defaultdict, deque
from contextlib import asynccontextmanager
from pathlib import Path
from time import monotonic
from uuid import uuid4

import aiomysql
import httpx2
from mcp import MCPError, types
from mcp.server.lowlevel import Server
from mcp.server.transport_security import TransportSecuritySettings
from pydantic import Field, TypeAdapter, ValidationError
from redis.asyncio import Redis
from redis.exceptions import RedisError, TimeoutError as RedisTimeout
from starlette.datastructures import Headers
from starlette.responses import JSONResponse
from starlette.staticfiles import StaticFiles

from adapters import QueueAdapter, StatusAdapter, TaskAdapter, database_options
from contracts import QueueStats, StatusInput, Submission, SubmitInput, TaskStatus, ToolFailure, ToolInput

logger = logging.getLogger("scaleflow.mcp")
TOKEN_PATTERN = re.compile(r"[A-Za-z0-9_-]{32,256}")
QUEUE_TOOL = "get_queue_stats"
INPUT_MODELS = {"submit_task": SubmitInput, "get_task_status": StatusInput, QUEUE_TOOL: ToolInput}


class Principal(ToolInput):
    user_id: int = Field(gt=0, le=2**63 - 1)
    operator: bool = False


def token_digest(token: str) -> bytes:
    return hashlib.sha256(token.encode("ascii")).digest()


class ClientAuth:
    def __init__(self, app, clients: dict[str, Principal], rate_limit: int):
        self.app = app
        self.clients = {token_digest(token): principal for token, principal in clients.items()}
        self.rate_limit = rate_limit
        self.recent_requests: dict[int, deque[float]] = defaultdict(deque)

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)

        path = scope["path"]
        if scope["method"] in {"GET", "HEAD"} and (path == "/test" or path.startswith("/test/")):
            return await self.app(scope, receive, send)

        scheme, _, token = Headers(scope=scope).get("authorization", "").partition(" ")
        principal = None
        if scheme.lower() == "bearer" and TOKEN_PATTERN.fullmatch(token):
            principal = self.clients.get(token_digest(token))
        if principal is None:
            response = JSONResponse(
                {"code": "UNAUTHENTICATED"}, status_code=401, headers={"WWW-Authenticate": "Bearer"}
            )
            return await response(scope, receive, send)

        now = monotonic()
        recent = self.recent_requests[principal.user_id]
        while recent and recent[0] <= now - 60:
            recent.popleft()
        if len(recent) >= self.rate_limit:
            response = JSONResponse(
                {"code": "RATE_LIMITED"}, status_code=429,
                headers={"Retry-After": str(max(1, math.ceil(recent[0] + 60 - now)))},
            )
            return await response(scope, receive, send)

        recent.append(now)
        scope.setdefault("state", {})["principal"] = principal
        return await self.app(scope, receive, send)


def tool(name, description, input_model, output_model, **annotations):
    return types.Tool(
        name=name, description=description,
        input_schema=input_model.model_json_schema(),
        output_schema=output_model.model_json_schema(),
        annotations=types.ToolAnnotations(open_world_hint=False, **annotations),
    )


TOOLS = {
    "submit_task": tool(
        "submit_task", "Submit a ScaleFlow task. Reuse the same key and inputs on a retry.",
        SubmitInput, Submission, destructive_hint=False, idempotent_hint=True,
    ),
    "get_task_status": tool(
        "get_task_status", "Read the status of a task owned by the authenticated user.",
        StatusInput, TaskStatus, read_only_hint=True,
    ),
    QUEUE_TOOL: tool(
        QUEUE_TOOL, "Read aggregate worker queue metrics. Requires operator permission.",
        ToolInput, QueueStats, read_only_hint=True,
    ),
}


def create_app(clients, task, status, queue, *, timeout=5.0, rate_limit=60):
    @asynccontextmanager
    async def lifespan(_server):
        try:
            yield {}
        finally:
            try:
                await task.client.aclose()
            finally:
                await queue.redis.aclose()

    async def list_tools(ctx, _params):
        principal = ctx.request.state.principal
        return types.ListToolsResult(
            tools=[definition for name, definition in TOOLS.items() if name != QUEUE_TOOL or principal.operator]
        )

    async def call_tool(ctx, params):
        name = params.name
        if name not in TOOLS:
            raise MCPError(types.ErrorData(code=types.INVALID_PARAMS, message="Unknown ScaleFlow tool"))

        principal = ctx.request.state.principal
        request_id = uuid4().hex
        started = monotonic()
        try:
            if name == QUEUE_TOOL and not principal.operator:
                raise ToolFailure("FORBIDDEN", "Operator permission is required.")
            try:
                args = INPUT_MODELS[name].model_validate(params.arguments or {})
            except ValidationError as exc:
                raise ToolFailure("INVALID_ARGUMENT", "Check the arguments against the tool input schema.") from exc

            async with asyncio.timeout(timeout):
                if name == "submit_task":
                    result = await task.submit(args, principal.user_id, request_id)
                elif name == "get_task_status":
                    result = await status.get(args.task_id, principal.user_id)
                else:
                    result = await queue.stats()
        except ToolFailure as exc:
            error = exc
        except (TimeoutError, httpx2.TimeoutException, RedisTimeout):
            error = ToolFailure("DEADLINE_EXCEEDED", "The backend request timed out.")
        except (httpx2.HTTPError, RedisError, aiomysql.Error, OSError):
            error = ToolFailure("DEPENDENCY_UNAVAILABLE", "The ScaleFlow backend is unavailable.")
        except Exception as exc:
            logger.error("Unexpected tool failure request_id=%s type=%s", request_id, type(exc).__name__)
            error = ToolFailure("DEPENDENCY_UNAVAILABLE", "The ScaleFlow backend could not complete the request.")
        else:
            logger.info(
                "tool=%s request_id=%s user_id=%s task_id=%s outcome=ok duration_ms=%.0f",
                name, request_id, principal.user_id, getattr(result, "task_id", None), (monotonic() - started) * 1000,
            )
            return types.CallToolResult(
                content=[types.TextContent(type="text", text=result.model_dump_json())],
                structured_content=result.model_dump(mode="json"),
            )

        logger.info(
            "tool=%s request_id=%s user_id=%s outcome=%s duration_ms=%.0f",
            name, request_id, principal.user_id, error.code, (monotonic() - started) * 1000,
        )
        details = {"code": error.code, "message": str(error), "request_id": request_id}
        return types.CallToolResult(
            is_error=True,
            content=[types.TextContent(type="text", text=f"{error.code}: {error} (request {request_id})")],
            structured_content=details,
        )

    server = Server("ScaleFlow", version="1.0.0", lifespan=lifespan, on_list_tools=list_tools, on_call_tool=call_tool)
    app = server.streamable_http_app(
        stateless_http=True, json_response=True, max_request_body_size=1024 * 1024,
        transport_security=TransportSecuritySettings(
            allowed_hosts=["127.0.0.1", "127.0.0.1:*", "localhost", "localhost:*", "mcp", "mcp:*"],
            allowed_origins=["http://127.0.0.1:*", "http://localhost:*"],
        ),
    )
    app.mount("/test", StaticFiles(directory=Path(__file__).with_name("static"), html=True))
    app.add_middleware(ClientAuth, clients=clients, rate_limit=rate_limit)
    return app


def app_from_env():
    try:
        clients = TypeAdapter(dict[str, Principal]).validate_json(os.environ["MCP_CLIENTS"])
        gateway_token = os.environ["MCP_GATEWAY_TOKEN"]
        db_password = os.environ["MCP_DB_PASSWORD"]
        timeout = float(os.getenv("MCP_TIMEOUT_SECONDS", "5"))
        rate_limit = int(os.getenv("MCP_RATE_LIMIT_PER_MINUTE", "60"))
        if not (
            clients and all(TOKEN_PATTERN.fullmatch(token) for token in clients)
            and TOKEN_PATTERN.fullmatch(gateway_token) and gateway_token not in clients
            and db_password and math.isfinite(timeout) and timeout > 0 and rate_limit > 0
        ):
            raise ValueError
    except (KeyError, ValueError):
        raise RuntimeError("Invalid MCP settings. Check the client, gateway, database and limit settings in the README.") from None

    logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logger.setLevel(logging.INFO)
    task = TaskAdapter(httpx2.AsyncClient(
        base_url=os.getenv("SCALEFLOW_API_URL", "http://api:5000"),
        headers={"Authorization": f"Bearer {gateway_token}"}, timeout=timeout, trust_env=False,
    ))
    status = StatusAdapter(dict(database_options(timeout), user="scaleflow_mcp", password=db_password))
    queue = QueueAdapter(Redis(
        host=os.getenv("REDIS_HOST", "redis"), port=int(os.getenv("REDIS_PORT", "6379")),
        username=os.getenv("REDIS_USERNAME") or None, password=os.getenv("REDIS_PASSWORD") or None,
        socket_connect_timeout=timeout, socket_timeout=timeout, decode_responses=True,
    ))
    return create_app(clients, task, status, queue, timeout=timeout, rate_limit=rate_limit)
