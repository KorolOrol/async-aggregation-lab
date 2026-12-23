import asyncio
import csv
import json
from collections import defaultdict
from contextlib import asynccontextmanager
from pathlib import Path
from random import Random
from statistics import mean

from aiohttp import ClientSession, ClientTimeout, web
from gateway import STRATEGIES, create_app
from matplotlib import pyplot as plt
from matplotlib.ticker import MaxNLocator

SCENARIOS = ("A", "B", "C")
ENDPOINTS = ("profile", "inventory", "delivery")
DELAYS = (0.055, 0.085, 0.125)
PAYLOADS = (
    {"customer_id": 42, "name": "Alex"},
    {"item": "A17", "in_stock": 8},
    {"destination": "Tomsk", "eta_days": 2},
)
INITIAL_LIMIT = 3
TIMEOUT = 4


class Emulator:
    def __init__(self, scenario: str, seed: int) -> None:
        self.scenario = scenario
        self.random = [Random(seed + index) for index in range(len(ENDPOINTS))]

    async def respond(self, request: web.Request) -> web.Response:
        endpoint = request.match_info["endpoint"]
        if endpoint not in ENDPOINTS:
            raise web.HTTPNotFound()
        index = ENDPOINTS.index(endpoint)
        rng = self.random[index]
        delay = DELAYS[index] + rng.uniform(0, 0.025)
        status = 200
        if self.scenario == "B" and endpoint == "delivery":
            delay = rng.uniform(3.2, 4.8)
        if self.scenario == "C":
            if endpoint == "inventory" and rng.random() < 0.35:
                status = 503
            if endpoint == "delivery" and rng.random() < 0.50:
                status = 500
        await asyncio.sleep(delay)
        return web.json_response(PAYLOADS[index] if status == 200 else {"mock_error": status}, status=status)

    def app(self) -> web.Application:
        app = web.Application()
        app.router.add_get("/{endpoint}", self.respond)
        return app


@asynccontextmanager
async def local_server(app: web.Application):
    runner = web.AppRunner(app, handler_cancellation=True)
    await runner.setup()
    try:
        await web.TCPSite(runner, "127.0.0.1", 0).start()
        _, port = runner.addresses[0]
        yield f"http://127.0.0.1:{port}"
    finally:
        await runner.cleanup()


async def run_series(scenario: str, strategy: str, repeats: int, seed: int) -> list[dict]:
    rows = []
    async with (
        local_server(Emulator(scenario, seed).app()) as upstream,
        local_server(create_app()) as gateway,
        ClientSession(timeout=ClientTimeout(total=None)) as http,
    ):
        urls = {endpoint: f"{upstream}/{endpoint}" for endpoint in ENDPOINTS}
        payload = {
            "urls": list(urls.values()) * 2,
            "strategy": strategy,
            "max_concurrent": INITIAL_LIMIT,
            "timeout_sec": TIMEOUT,
        }
        for repeat in range(1, repeats + 1):
            async with http.post(f"{gateway}/aggregate", json=payload) as response:
                response.raise_for_status()
                body = await response.json()
            summary = body["summary"]
            stats = body.get("adaptive_stats", {})
            rows.append({
                "scenario": scenario,
                "strategy": strategy,
                "repeat": repeat,
                "total_ms": summary["total_time_ms"],
                "successful": summary["successful"],
                "failed": summary["failed"],
                "timeouts": sum(result.get("timeout", False) for result in body["results"]),
                "concurrent_used": summary["concurrent_used"],
                "adaptive_stats": {name: stats[url] for name, url in urls.items() if url in stats},
                "results": body["results"],
            })
    return rows


def save_results(output: Path, rows: list[dict], seed: int, repeats: int) -> None:
    output.mkdir(parents=True, exist_ok=True)
    with (output / "results.json").open("w", encoding="utf-8") as file:
        json.dump({
            "seed": seed,
            "repeats": repeats,
            "max_concurrent": INITIAL_LIMIT,
            "timeout_sec": TIMEOUT,
            "runs": rows,
        }, file, ensure_ascii=False, indent=2)

    fields = [key for key in rows[0] if key not in {"adaptive_stats", "results"}]
    limit_fields = [f"limit_{endpoint}" for endpoint in ENDPOINTS]
    with (output / "results.csv").open("w", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(file, fields + limit_fields)
        writer.writeheader()
        for row in rows:
            limits = {
                f"limit_{name}": stats["adjusted_concurrency"]
                for name, stats in row["adaptive_stats"].items()
            }
            writer.writerow({key: row[key] for key in fields} | limits)


def save_figure(fig, output: Path, filename: str) -> None:
    fig.savefig(output / filename, dpi=170, bbox_inches="tight")
    plt.close(fig)


def plot_results(output: Path, rows: list[dict]) -> None:
    groups = defaultdict(list)
    for row in rows:
        groups[row["scenario"], row["strategy"]].append(row)
    scenarios = tuple(scenario for scenario in SCENARIOS if (scenario, "fixed") in groups)
    colors = ("#35648a", "#009680", "#b45e35")

    fig, axes = plt.subplots(1, len(scenarios), figsize=(3.5 * len(scenarios), 3.4), squeeze=False)
    for scenario, ax in zip(scenarios, axes[0]):
        times = [mean(row["total_ms"] for row in groups[scenario, strategy]) for strategy in STRATEGIES]
        bars = ax.bar(STRATEGIES, times, color=colors)
        ax.bar_label(bars, fmt="%.1f", padding=3)
        ax.set(title=f"Сценарий {scenario}", ylabel="Среднее время, мс", ylim=(0, max(times) * 1.20))
        ax.grid(axis="y", alpha=0.25)
    fig.tight_layout()
    save_figure(fig, output, "mean_time.png")

    labels = [f"{scenario}\n{strategy}" for scenario, strategy in groups]
    successful = [sum(row["successful"] for row in series) for series in groups.values()]
    failures = [sum(row["failed"] for row in series) for series in groups.values()]
    fig, ax = plt.subplots(figsize=(max(5, 1.15 * len(labels)), 3.4))
    ax.bar(labels, successful, label="Успешные", color=colors[1])
    ax.bar(labels, failures, bottom=successful, label="Неудачные (вкл. таймауты)", color=colors[2])
    ax.set_ylabel("Число запросов")
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, 1.17), ncol=2)
    ax.grid(axis="y", alpha=0.25)
    save_figure(fig, output, "outcomes.png")

    adaptive = groups.get(("C", "adaptive"))
    if adaptive:
        fig, ax = plt.subplots(figsize=(7.7, 3.5))
        for endpoint, color, line_style in zip(ENDPOINTS, colors, ("-", "--", ":")):
            limits = [row["adaptive_stats"][endpoint]["adjusted_concurrency"] for row in adaptive]
            ax.step(range(len(adaptive) + 1), [INITIAL_LIMIT, *limits], where="post",
                    label=f"/{endpoint}", color=color, linestyle=line_style, linewidth=2)
        ax.set(xlabel="Номер повтора (0 — до запуска)", ylabel="Лимит одновременных запросов")
        ax.xaxis.set_major_locator(MaxNLocator(integer=True))
        ax.yaxis.set_major_locator(MaxNLocator(integer=True))
        ax.legend()
        ax.grid(alpha=0.25)
        save_figure(fig, output, "concurrency_c.png")


async def run_benchmark(scenario: str, repeats: int, output: Path, seed: int) -> None:
    rows = []
    for selected in SCENARIOS if scenario == "ALL" else (scenario,):
        for strategy in STRATEGIES:
            series = await run_series(selected, strategy, repeats, seed)
            rows.extend(series)
            average = mean(row["total_ms"] for row in series)
            print(f"Сценарий {selected}, {strategy:12s}: {repeats} повторов, {average:.1f} мс", flush=True)
    save_results(output, rows, seed, repeats)
    plot_results(output, rows)
    print(f"Данные и графики: {output.resolve()}")
