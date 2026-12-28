from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path

import duckdb

from . import chaos
from .config import load
from .lake import Lake
from .sink import Sink
from .stack import KAFKA, ROOT


def _sink(args, config) -> int:
    lake = Lake(args.lake, config.tables, always_merge=args.per_table)
    Sink(
        config, lake, args.brokers, per_table=args.per_table, interval=args.interval
    ).run()
    return 0


def _query(args, config) -> int:
    lake = Lake(args.lake, config.tables)
    ids = lake.commit_ids()
    if not ids or args.commit not in (None, *ids):
        have = f"it has commits {ids[0]} to {ids[-1]}" if ids else "it is empty"
        print(f"no such commit in {args.lake}: {have}", file=sys.stderr)
        return 1
    commit = lake.commit(args.commit)
    with duckdb.connect() as db:
        for table in config.tables:
            db.register(table, lake.read(table, commit))
        print(f"commit {commit.id}, source LSN {commit.lsn}")
        db.sql(args.sql).show()
    return 0


def _chaos(args, config) -> int:
    report = chaos.run(
        config, args.config, seconds=args.seconds, seed=args.seed,
        accounts=args.accounts, rate=args.rate, workdir=args.work,
        victims=tuple(args.kill), compare=not args.no_compare, keep=args.keep,
    )  # fmt: skip
    for name in ("tidemark", "per_table"):
        if name in report:
            report[name].pop("timeline")
    print(json.dumps(report, indent=2))
    ours = report["tidemark"]
    good = not ours["wrong_versions"] and not ours["rows_different_at_end"]
    print("PASS" if good else "FAIL", file=sys.stderr)
    return 0 if good else 1


def main() -> int:
    parser = argparse.ArgumentParser(prog="tidemark")
    parser.add_argument("--config", type=Path, default=ROOT / "tidemark.toml")
    commands = parser.add_subparsers(required=True)

    def command(name: str, handler, text: str) -> argparse.ArgumentParser:
        sub = commands.add_parser(name, help=text)
        sub.add_argument("--config", type=Path, default=argparse.SUPPRESS)
        sub.set_defaults(handler=handler)
        return sub

    p = command("sink", _sink, "copy changes from Kafka to the lake")
    p.add_argument("--lake", type=Path, default=ROOT / "work/lake")
    p.add_argument("--brokers", default=KAFKA)
    p.add_argument(
        "--interval", type=float, default=0.5, help="seconds between commits"
    )
    p.add_argument(
        "--per-table", action="store_true", help="ignore transactions, for comparison"
    )

    p = command("query", _query, "run SQL on one consistent version of the lake")
    p.add_argument("sql")
    p.add_argument("--lake", type=Path, default=ROOT / "work/lake")
    p.add_argument("--commit", type=int, help="an older commit; the newest by default")

    p = command("chaos", _chaos, "move money, kill services, audit every version")
    p.add_argument("--seconds", type=float, default=45)
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--accounts", type=int, default=1000)
    p.add_argument("--rate", type=float, default=200, help="transactions per second")
    p.add_argument("--work", type=Path, default=chaos.default_workdir())
    p.add_argument(
        "--kill", nargs="*", default=chaos.VICTIMS, choices=sorted(set(chaos.VICTIMS)),
        help="services to kill; none if the list is empty",
    )  # fmt: skip
    p.add_argument("--no-compare", action="store_true", help="skip the per-table sink")
    p.add_argument("--keep", action="store_true", help="leave the services running")

    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    return args.handler(args, load(args.config))


if __name__ == "__main__":
    sys.exit(main())
