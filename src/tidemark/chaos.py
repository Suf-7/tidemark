"""Move money while killing things, then check every version of the lake."""

from __future__ import annotations

import json
import os
import random
import signal
import statistics
import subprocess
import sys
import time
from dataclasses import asdict, dataclass
from pathlib import Path

from . import bank
from .audit import audit, differences
from .config import Config
from .lake import Lake
from .stack import (
    PG_DSN,
    READY,
    ROOT,
    deploy_connector,
    get_stack,
    restart_failed_tasks,
    wait_for,
)

VICTIMS = ("sink", "sink", "connect", "connect", "kafka", "postgres")


@dataclass
class Kill:
    at_ms: int
    service: str
    down_ms: int = 0


class SinkProcess:
    """The sink in its own process, so that it can be killed for real."""

    def __init__(self, lake: Path, config: Path, per_table: bool = False):
        flags = ["--per-table"] if per_table else []
        self.command = [
            sys.executable, "-m", "tidemark.cli", "sink",
            "--lake", str(lake), "--config", str(config), "--interval", "0.25", *flags,
        ]  # fmt: skip
        self.log = lake.with_suffix(".log")
        self.process: subprocess.Popen | None = None

    def start(self) -> None:
        with self.log.open("ab") as log:
            self.process = subprocess.Popen(self.command, stdout=log, stderr=log)

    def kill(self) -> None:
        self.process.send_signal(signal.SIGKILL)
        self.process.wait()

    def ensure(self) -> None:
        if self.process.poll() is not None:
            tail = self.log.read_text()[-3000:]
            raise RuntimeError(f"the sink stopped by itself:\n{tail}")

    def stop(self) -> None:
        self.process.terminate()
        self.process.wait(30)


def _summary(lake: Lake, accounts: int, since_ms: int) -> dict:
    findings = audit(lake, accounts, since_ms)
    bad = [f for f in findings if not f.ok]
    commit = lake.commit()
    return {
        "versions": len(findings),
        "wrong_versions": len(bad),
        "worst_error_cents": max((abs(f.total - f.expected) for f in findings), default=0),
        "most_wrong_accounts": max((f.wrong_accounts for f in findings), default=0),
        "transactions": commit.transactions,
        "events": commit.events,
        "timeline": [(f.written_ms, f.total - f.expected, f.wrong_accounts) for f in findings],
    }  # fmt: skip


def _freshness(lake: Lake) -> dict:
    """Seconds from commit in Postgres to visible in the lake."""
    commits = [lake.commit(i) for i in lake.commit_ids()]
    lags = [(c.written_ms - c.source_ms) / 1000 for c in commits if c.source_ms]
    if len(lags) < 2:
        return {}
    return {
        "median_s": round(statistics.median(lags), 2),
        "p95_s": round(statistics.quantiles(lags, n=20)[-1], 2),
    }


def run(
    config: Config,
    config_path: Path,
    *,
    seconds: float,
    seed: int,
    accounts: int,
    rate: float,
    workdir: Path,
    kills: bool = True,
    compare: bool = True,
    keep: bool = False,
) -> dict:
    rng = random.Random(seed)
    stack = get_stack()
    stack.destroy()
    workdir.mkdir(parents=True, exist_ok=True)
    clock = time.monotonic()

    def say(text: str) -> None:
        print(f"{time.monotonic() - clock:6.1f}s  {text}", file=sys.stderr, flush=True)

    say("starting Postgres, Kafka and Kafka Connect")
    try:
        stack.up()
        bank.create(PG_DSN, accounts)
        lakes = {"tidemark": Lake(workdir / "tidemark", config.tables)}
        if compare:
            lakes["per_table"] = Lake(workdir / "per_table", config.tables)
        sinks = {
            name: SinkProcess(lake.path, config_path, name == "per_table")
            for name, lake in lakes.items()
        }
        load = bank.Workload(PG_DSN, accounts, rate)
        load.start()
        try:
            # The snapshot is taken while money is already moving.
            time.sleep(1)
            deploy_connector()
            for sink in sinks.values():
                sink.start()
            wait_for(lambda: lakes["tidemark"].commit().id > 0, "the first commit")
            begun = time.time_ns() // 1_000_000
            events = _havoc(stack, sinks, rng, seconds, kills, say)
            ended = time.time_ns() // 1_000_000
        finally:
            load.stop()
        say(f"stopped the load after {load.done} transactions, catching up")
        final = _settle(lakes, sinks)
        for sink in sinks.values():
            sink.stop()
        say("caught up, auditing every version")
        report = {
            "seed": seed,
            "started_ms": begun,
            "ended_ms": ended,
            "accounts": accounts,
            "source_transactions": load.done,
            "kills": [asdict(k) for k in events],
            "freshness": _freshness(lakes["tidemark"]),
        }
        # The per-table lake is incomplete during the first load. That is expected,
        # so neither lake is judged until Tidemark has published the whole load.
        loaded_ms = lakes["tidemark"].commit(1).written_ms
        for name, lake in lakes.items():
            report[name] = _summary(lake, accounts, loaded_ms) | {
                "rows_different_at_end": final[name]
            }
        (workdir / "report.json").write_text(json.dumps(report))
        return report
    except BaseException:
        for service in READY:
            (workdir / f"{service}.log").write_text(stack.logs(service))
        raise
    finally:
        for sink in locals().get("sinks", {}).values():
            if sink.process and sink.process.poll() is None:
                sink.kill()
        if not keep:
            stack.destroy()


def _havoc(stack, sinks, rng, seconds, kills, say) -> list[Kill]:
    done: list[Kill] = []
    deadline = time.monotonic() + seconds
    # Go through every kind of victim before repeating, in a random order.
    queue: list[str] = []
    while (left := deadline - time.monotonic()) > 0:
        time.sleep(min(left, rng.uniform(1.0, 4.0) if kills else 0.5))
        for sink in sinks.values():
            sink.ensure()
        restart_failed_tasks()
        if not kills or time.monotonic() > deadline:
            continue
        if not queue:
            queue = rng.sample(VICTIMS, len(VICTIMS))
        victim = queue.pop()
        kill = Kill(time.time_ns() // 1_000_000, victim)
        say(f"kill -9 {victim}")
        if victim == "sink":
            for sink in sinks.values():
                sink.kill()
            time.sleep(rng.uniform(0, 1))
            for sink in sinks.values():
                sink.start()
        else:
            stack.kill(victim)
            time.sleep(rng.uniform(0, 1.5))
            stack.start(victim)
            wait_for(READY[victim], victim)
        kill.down_ms = time.time_ns() // 1_000_000 - kill.at_ms
        say(f"          {victim} is back after {kill.down_ms / 1000:.1f}s")
        done.append(kill)
    return done


def _settle(lakes: dict[str, Lake], sinks: dict[str, SinkProcess]) -> dict[str, int]:
    """Wait until the lakes match Postgres, and report what still differs."""
    left: dict[str, int] = {}

    def equal() -> bool:
        restart_failed_tasks()
        for sink in sinks.values():
            sink.ensure()
        for name, lake in lakes.items():
            left[name] = sum(differences(lake, PG_DSN).values())
        return not any(left.values())

    deadline = time.monotonic() + 60
    while not equal() and time.monotonic() < deadline:
        time.sleep(0.5)
    return left


def default_workdir() -> Path:
    return Path(os.environ.get("TIDEMARK_WORK", ROOT / "work"))
