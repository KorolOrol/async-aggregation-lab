import asyncio

import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer
from gateway import create_app


@pytest.mark.parametrize("strategy,peak", [("fixed", 2), ("timeout_race", 4), ("adaptive", 2)])
def test_aggregation_preserves_order_and_returns_partial_results(strategy, peak):
    async def upstream(request):
        endpoint = request.match_info["endpoint"]
        if endpoint == "slow":
            await asyncio.sleep(0.20)
        if endpoint == "failure":
            return web.Response(status=503)
        return web.json_response({"kind": endpoint})

    async def check():
        app = web.Application()
        app.router.add_get("/{endpoint}", upstream)
        async with (
            TestServer(app, handler_cancellation=True) as server,
            TestClient(TestServer(create_app())) as client,
        ):
            urls = [str(server.make_url(f"/{name}")) for name in ("slow", "ok", "failure", "ok")]
            response = await client.post("/aggregate", json={
                "urls": urls, "strategy": strategy, "max_concurrent": 2, "timeout_sec": 0.10,
            })
            assert response.status == 200
            body = await response.json()
            assert [result["url"] for result in body["results"]] == urls
            slow, ok, failed, repeated = body["results"]
            assert slow["timeout"] is True
            assert ok["data"] == repeated["data"] == {"kind": "ok"}
            assert failed["status"] == 503
            assert body["summary"]["successful"] == body["summary"]["failed"] == 2
            assert body["summary"]["concurrent_used"] == peak
            if strategy == "adaptive":
                assert body["adaptive_stats"][urls[0]]["adjusted_concurrency"] == 1
                assert body["adaptive_stats"][urls[1]]["success_rate"] == 1

    asyncio.run(check())


@pytest.mark.parametrize("payload", [[], {}, {"urls": ["file:///tmp/file"]},
                                    {"urls": ["http://localhost"], "max_concurrent": 0}])
def test_invalid_payload_returns_400(payload):
    async def check():
        async with TestClient(TestServer(create_app())) as client:
            response = await client.post("/aggregate", json=payload)
            assert response.status == 400
            assert "error" in await response.json()

    asyncio.run(check())
