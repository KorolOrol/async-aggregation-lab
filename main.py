import argparse
import asyncio
from pathlib import Path

from aiohttp import web
from gateway import create_app


def positive_int(value: str) -> int:
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("expected a positive integer")
    return number


def main() -> None:
    parser = argparse.ArgumentParser(description="Асинхронный шлюз агрегации данных")
    commands = parser.add_subparsers(dest="command")
    serve = commands.add_parser("serve", help="запустить HTTP-шлюз (команда по умолчанию)")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8000)
    test = commands.add_parser("test", help="сравнить стратегии на локальных эмуляторах")
    test.add_argument("--scenario", type=str.upper, choices=("A", "B", "C", "ALL"), default="ALL")
    test.add_argument("--repeats", type=positive_int, default=10)
    test.add_argument("--output", type=Path, default=Path("report"))
    test.add_argument("--seed", type=int, default=426)
    args = parser.parse_args()

    if args.command == "test":
        from benchmark import run_benchmark

        asyncio.run(run_benchmark(args.scenario, args.repeats, args.output, args.seed))
    else:
        web.run_app(create_app(), host=getattr(args, "host", "127.0.0.1"), port=getattr(args, "port", 8000))


if __name__ == "__main__":
    main()
