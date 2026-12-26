"""The documented composition: connection options on the inner transport, admission around it.

Runs over a real `AsyncHTTPTransport` and a local HTTP proxy, on httpx and httpx2.
"""

from __future__ import annotations

import asyncio
import ssl
from types import ModuleType

import httpx
import httpx2
import pytest

import hyperlimit.httpx
import hyperlimit.httpx2
from hyperlimit import AdaptiveLimiter


@pytest.mark.parametrize(
    ("http", "limited"), [(httpx, hyperlimit.httpx), (httpx2, hyperlimit.httpx2)], ids=["httpx", "httpx2"]
)
def test_inner_proxy_and_wrapped_mounts_are_admitted_but_a_client_proxy_is_not(
    http: ModuleType, limited: ModuleType
) -> None:
    limiter = AdaptiveLimiter(initial=2, floor=1, cap=4)
    seen: list[tuple[str, bool, int]] = []

    async def proxy(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        head = (await reader.readuntil(b"\r\n\r\n")).decode().lower()
        seen.append((head.split()[1], "x-app: demo" in head, limiter.active))
        writer.write(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
        await writer.drain()
        writer.close()

    async def main() -> None:
        async with await asyncio.start_server(proxy, "127.0.0.1", 0) as server:
            proxy_url = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"

            def transport():
                inner = http.AsyncHTTPTransport(
                    verify=ssl.create_default_context(),
                    proxy=proxy_url,
                    limits=http.Limits(max_connections=2),
                )
                return limited.LimitedTransport(limiter=limiter, transport=inner)

            async with http.AsyncClient(
                transport=transport(),
                mounts={"http://mounted.test": transport()},
                headers={"x-app": "demo"},
                timeout=5.0,
            ) as client:
                assert limited.governing_limiter(client) is limiter
                await client.get("http://default.test/")
                await client.get("http://mounted.test/")

            async with http.AsyncClient(transport=transport(), proxy=proxy_url, timeout=5.0) as client:
                assert limited.governing_limiter(client) is limiter
                await client.get("http://bypass.test/")

    asyncio.run(main())
    assert seen == [
        ("http://default.test/", True, 1),
        ("http://mounted.test/", True, 1),
        ("http://bypass.test/", False, 0),
    ]
    assert limiter.active == 0
