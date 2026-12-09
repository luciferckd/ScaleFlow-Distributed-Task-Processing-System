import asyncio
import os
from pathlib import Path

import aiomysql

from adapters import database_options


async def initialize(schema_path: Path = Path("/mcp-schema.sql")):
    password = os.environ.get("MCP_DB_PASSWORD")
    if not password:
        raise SystemExit("Set MCP_DB_PASSWORD before enabling the MCP profile.")

    async with asyncio.timeout(30):
        connection = await aiomysql.connect(
            **database_options(5.0), user="root", password=os.environ["DB_ADMIN_PASSWORD"],
        )
        try:
            async with connection.cursor() as cursor:
                await cursor.execute(schema_path.read_text(encoding="utf-8"))
                await cursor.execute("CREATE USER IF NOT EXISTS 'scaleflow_mcp'@'%%' IDENTIFIED BY %s", (password,))
                await cursor.execute("ALTER USER 'scaleflow_mcp'@'%%' IDENTIFIED BY %s", (password,))
                await cursor.execute(
                    "GRANT SELECT (id, user_id, status, retry_count, updated_at) "
                    "ON tasks TO 'scaleflow_mcp'@'%'"
                )
        finally:
            connection.close()


if __name__ == "__main__":
    try:
        asyncio.run(initialize())
    except (KeyError, aiomysql.Error, OSError, TimeoutError) as exc:
        raise SystemExit(f"MCP database setup failed ({type(exc).__name__}). Check the database settings.") from None
    print("MCP submission table and read-only status account are ready.")
