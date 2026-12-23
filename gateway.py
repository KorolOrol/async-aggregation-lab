import asyncio
import json
import math
from time import perf_counter
from uuid import uuid4

from adaptation import AdaptiveLimiter
from aiohttp import ClientError, ClientSession, ClientTimeout, TCPConnector, web
from yarl import URL

STRATEGIES = ("fixed", "timeout_race", "adaptive")
HTTP = web.AppKey("http", ClientSession)
LIMITER = web.AppKey("limiter", AdaptiveLimiter)


def parse_request(body: object) -> tuple[list[str], list[str], str, int, float]:
    if not isinstance(body, dict):
        raise TypeError("Expected a JSON object")
    urls = body.get("urls")
    if not isinstance(urls, list):
        raise TypeError("urls must be a nonempty list of HTTP(S) URLs")
    if not urls:
        raise ValueError("urls must be a nonempty list of HTTP(S) URLs")
    keys = []
    for url in urls:
        if not isinstance(url, str):
            raise TypeError("Each URL must be a string")
        parsed = URL(url)
        if parsed.scheme not in {"http", "https"} or not parsed.host or parsed.user is not None:
            raise ValueError("Each URL must use HTTP(S) and include a hostname without credentials")
        keys.append(str(parsed.with_fragment(None)))
    strategy = body.get("strategy", "fixed")
    if strategy not in STRATEGIES:
        raise ValueError("Unknown strategy")
    max_concurrent = body.get("max_concurrent", 3)
    if type(max_concurrent) is not int or max_concurrent < 1:
        raise ValueError("max_concurrent must be a positive integer")
    timeout = body.get("timeout_sec", 5)
    if type(timeout) not in (int, float) or not math.isfinite(timeout) or timeout <= 0:
        raise ValueError("timeout_sec must be a positive finite number")
    return urls, keys, strategy, max_concurrent, float(timeout)


async def fetch(
    http: ClientSession, url: str, key: str, timeout: ClientTimeout
) -> tuple[dict, tuple[bool, float]]:
    started = perf_counter()
    result = {"url": url}
    success = False
    try:
        async with http.get(key, timeout=timeout, allow_redirects=False) as response:
            result["status"] = response.status
            if 200 <= response.status < 300:
                text = await response.text(errors="replace")
                try:
                    result["data"] = json.loads(text) if text else None
                except ValueError:
                    result["data"] = text
                success = True
            else:
                result["error"] = response.reason or f"HTTP {response.status}"
    except asyncio.TimeoutError:
        result["timeout"] = True
    except (ClientError, ValueError) as error:
        result["error"] = str(error)
    elapsed_ms = (perf_counter() - started) * 1000
    result["elapsed_ms"] = round(elapsed_ms, 2)
    return result, (success, elapsed_ms)


async def aggregate(request: web.Request) -> web.Response:
    try:
        urls, keys, strategy, initial_limit, seconds = parse_request(await request.json())
    except (TypeError, ValueError, OverflowError) as error:
        return web.json_response({"error": str(error)}, status=400)

    started = perf_counter()
    http = request.app[HTTP]
    timeout = ClientTimeout(total=seconds, ceil_threshold=math.inf)
    peak = 0
    active = 0
    limiter = request.app[LIMITER]
    batch = limiter.new_batch(keys, initial_limit) if strategy == "adaptive" else None
    slots = asyncio.Semaphore(initial_limit if strategy == "fixed" else len(urls))

    async def run(url: str, key: str) -> tuple[dict, tuple[bool, float]]:
        nonlocal peak, active
        if batch is not None:
            endpoint = batch.endpoints[key]
            await limiter.acquire(batch, endpoint)
            sample = None
            try:
                result, sample = await fetch(http, url, key, timeout)
                return result, sample
            finally:
                await limiter.release(batch, endpoint, sample)
        async with slots:
            active += 1
            peak = max(peak, active)
            try:
                return await fetch(http, url, key, timeout)
            finally:
                active -= 1

    outcomes = await asyncio.gather(*(run(url, key) for url, key in zip(urls, keys)))
    successful = sum(success for _, (success, _) in outcomes)
    response = {
        "request_id": str(uuid4()),
        "results": [result for result, _ in outcomes],
        "summary": {
            "total": len(urls),
            "successful": successful,
            "failed": len(urls) - successful,
            "total_time_ms": round((perf_counter() - started) * 1000, 2),
            "strategy_used": strategy,
            "concurrent_used": batch.peak if batch is not None else peak,
        },
    }
    if batch is not None:
        response["adaptive_stats"] = {
            key: endpoint.snapshot() for key, endpoint in batch.endpoints.items()
        }
    return web.json_response(response)


async def http_session(app: web.Application):
    async with ClientSession(connector=TCPConnector(limit=0)) as http:
        app[HTTP] = http
        yield


def create_app() -> web.Application:
    app = web.Application()
    app[LIMITER] = AdaptiveLimiter()
    app.cleanup_ctx.append(http_session)
    app.router.add_post("/aggregate", aggregate)
    return app
