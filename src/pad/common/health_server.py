"""Minimal HTTP server for health endpoints of non-HTTP workers (consumers). No framework needed:
it only answers GET <path> with a small JSON document, and never touches the database itself -
handlers read state the worker already maintains, so a probe is cheap and side-effect free."""
from __future__ import annotations

import asyncio
import json
from typing import Awaitable, Callable

Handler = Callable[[], Awaitable[tuple[int, dict]]]
REASONS = {200: "OK", 404: "Not Found", 503: "Service Unavailable"}


async def serve(port: int, routes: dict[str, Handler]) -> asyncio.base_events.Server:
    async def on_connection(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        try:
            request_line = await asyncio.wait_for(reader.readline(), timeout=2)
            while (await asyncio.wait_for(reader.readline(), timeout=2)) not in (b"\r\n", b"\n", b""):
                pass  # skip headers
            parts = request_line.decode(errors="replace").split()
            path = parts[1].split("?")[0] if len(parts) >= 2 else "/"
            handler = routes.get(path)
            status, body = await handler() if handler else (404, {"error": "not found"})
            payload = json.dumps(body).encode()
            writer.write(f"HTTP/1.1 {status} {REASONS.get(status, 'OK')}\r\nContent-Type: application/json\r\n"
                         f"Content-Length: {len(payload)}\r\nConnection: close\r\n\r\n".encode() + payload)
            await writer.drain()
        except Exception:  # noqa: BLE001 - a broken probe must never hurt the worker
            pass
        finally:
            writer.close()

    return await asyncio.start_server(on_connection, "0.0.0.0", port)
