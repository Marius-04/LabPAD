from __future__ import annotations

from importlib import resources

from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool

MIGRATION_LOCK_ID = 4242


async def create_pool(database_url: str, max_size: int = 10) -> AsyncConnectionPool:
    pool = AsyncConnectionPool(database_url, min_size=1, max_size=max_size, open=False,
                               kwargs={"autocommit": True}, timeout=5)
    await pool.open(wait=True, timeout=30)
    return pool


async def run_migration(conn: AsyncConnection, package: str, filename: str) -> None:
    """Idempotent DDL guarded by an advisory lock so concurrent services don't race on CREATE IF NOT EXISTS."""
    sql = resources.files(package).joinpath(filename).read_text()
    async with conn.transaction():
        await conn.execute("SELECT pg_advisory_xact_lock(%s)", (MIGRATION_LOCK_ID,))
        await conn.execute(sql)
