"""A pretend Postgres, Debezium and Kafka, small enough to run thousands of times."""

from __future__ import annotations

import json
import random
from collections import defaultdict

from tidemark.lake import TableSpec

SPECS = {
    "accounts": TableSpec("accounts", ("id",), {"id": "bigint", "balance": "bigint"}),
    "transfers": TableSpec("transfers", ("id",), {"id": "bigint", "amount": "bigint"}),
}
ACCOUNTS = 6


class Source:
    """Commits random transfers and publishes them the way Debezium does."""

    def __init__(self, seed: int):
        self.random = random.Random(seed)
        self.tables = {
            "accounts": {n: {"id": n, "balance": 100} for n in range(ACCOUNTS)},
            "transfers": {},
        }
        self.topics: dict[tuple[str, int], list] = defaultdict(list)
        self.ends_at: dict[int, dict] = {}
        self.lsn = 1000
        self.xid = 1
        self.history: list[tuple[int, dict]] = []  # state after every commit
        self.sent: list[list[tuple]] = []  # messages of each transaction

    def _put(self, topic: str, key: dict, value: dict) -> None:
        partition = 0
        if ".public." in topic:
            partition = key["id"] % 3
        log = self.topics[topic, partition]
        log.append((json.dumps(key).encode(), json.dumps(value).encode()))
        if value.get("status") == "END":
            # The least that Kafka can show to someone who can read this marker.
            self.ends_at[len(log) - 1] = {p: len(m) for p, m in self.topics.items()}

    def _remember(self, lsn: int) -> None:
        state = {
            t: {k: dict(r) for k, r in rs.items()} for t, rs in self.tables.items()
        }
        self.history.append((lsn, state))

    def note(self, kind: str, **data) -> None:
        value = {"type": kind, "aggregate_type": "Initial Snapshot"}
        self._put("bank.notifications", {}, value | {"additional_data": data})

    def snapshot(self, cut_short: bool = False) -> None:
        self.lsn += 1
        self.note("STARTED")
        for table, rows in self.tables.items():
            for n, row in enumerate(rows.values()):
                if cut_short and n == 3:
                    return
                source = {"table": table, "lsn": self.lsn, "txId": 0}
                value = {"op": "r", "after": row, "source": source, "transaction": None}
                self._put(f"bank.public.{table}", {"id": row["id"]}, value)
            self.note(
                "TABLE_SCAN_COMPLETED",
                scanned_collection=f"public.{table}",
                total_rows_scanned=str(len(rows)),
            )
        self.note("COMPLETED")
        self._remember(self.lsn)

    def _change(self, events: list, table: str, op: str, row: dict) -> None:
        self.lsn += 1
        if op == "d":
            del self.tables[table][row["id"]]
        else:
            self.tables[table][row["id"]] = row
        source = {"table": table, "lsn": self.lsn, "txId": self.xid}
        order = {"id": f"{self.xid}:{self.lsn}", "total_order": len(events) + 1}
        after = None if op == "d" else row
        value = {"op": op, "after": after, "source": source, "transaction": order}
        events.append((f"bank.public.{table}", {"id": row["id"]}, value))

    def transact(self) -> None:
        self.xid += 1
        events: list[tuple] = []
        for _ in range(self.random.choice([1, 1, 1, 2, 5])):
            accounts = self.tables["accounts"]
            a, b = self.random.sample(sorted(accounts), 2)
            amount = self.random.randint(1, 50)
            for account, change in ((a, -amount), (b, amount)):
                row = {"id": account, "balance": accounts[account]["balance"] + change}
                self._change(events, "accounts", "u", row)
            row = {"id": self.lsn, "amount": amount}
            self._change(events, "transfers", "c", row)
        transfers = self.tables["transfers"]
        if transfers and self.random.random() < 0.3:
            victim = transfers[self.random.choice(sorted(transfers))]
            self._change(events, "transfers", "d", victim)
        self.lsn += 1
        end = {
            "status": "END",
            "id": f"{self.xid}:{self.lsn}",
            "event_count": len(events),
            "ts_ms": self.lsn,
        }
        begin = {"status": "BEGIN", "id": f"{self.xid}:0"}
        messages = [("bank.transaction", {}, begin), *events]
        messages.append(("bank.transaction", {}, end))
        self.sent.append(messages)
        for message in messages:
            self._put(*message)
        self._remember(self.lsn)

    def connector_crash(self) -> None:
        """Repeat recent messages from an arbitrary point, as Debezium does.

        Half of the time the newest transaction had only been partly sent.
        """
        recent = [m for messages in self.sent[-4:] for m in messages]
        if recent:
            for message in recent[self.random.randrange(len(recent)) :]:
                self._put(*message)

    def partial_then_crash(self) -> None:
        """Send part of a new transaction, crash, then finish it.

        Debezium either sends it all again, or carries on from where it was. In
        the second case its END marker may count only the events after the crash.
        """
        before = {p: len(log) for p, log in self.topics.items()}
        self.transact()
        for partition, log in self.topics.items():
            del log[before.get(partition, 0) :]
        kept = len(self.topics["bank.transaction", 0])
        self.ends_at = {o: e for o, e in self.ends_at.items() if o < kept}
        messages = self.sent[-1]
        cut = self.random.randrange(1, len(messages))
        for message in messages[:cut]:
            self._put(*message)
        if self.random.random() < 0.5:
            cut = 0
        else:
            topic, key, end = messages[-1]
            end = end | {"event_count": len(messages) - 1 - cut}
            messages[-1] = topic, key, end
        for message in messages[cut:]:
            self._put(*message)


class Reader:
    """Reads partitions in a random interleaving, starting from given positions."""

    def __init__(self, source: Source, seed: int, positions: dict):
        self.source = source
        self.random = random.Random(seed)
        self.at = defaultdict(int, positions)
        self.barrier = None

    def settle(self, assembler) -> None:
        """What Sink._settle does, with the earliest answer Kafka could give."""
        if self.barrier is None:
            marker = self.at["bank.transaction", 0] - 1
            while marker >= 0 and marker not in self.source.ends_at:
                marker -= 1
            ends = self.source.ends_at.get(marker, {})
            self.barrier = assembler.newest_marker(), ends
        lsn, ends = self.barrier
        if all(self.at[p] >= end for p, end in ends.items()):
            assembler.settle(lsn)
            self.barrier = None

    def feed(self, assembler, limit: int) -> int:
        fed = 0
        while fed < limit:
            ready = [
                p for p, log in self.source.topics.items() if self.at[p] < len(log)
            ]
            if not ready:
                break
            partition = self.random.choice(ready)
            for _ in range(self.random.randint(1, 12)):
                offset = self.at[partition]
                if offset >= len(self.source.topics[partition]):
                    break
                key, value = self.source.topics[partition][offset]
                assembler.add(*partition, offset, key, value)
                self.at[partition] = offset + 1
                fed += 1
        self.settle(assembler)
        self.settle(assembler)
        return fed


def build(seed: int, transactions: int = 25) -> Source:
    source = Source(seed)
    pick = source.random
    if pick.random() < 0.3:
        source.snapshot(cut_short=True)
    source.snapshot()
    for _ in range(transactions):
        source.transact()
        if pick.random() < 0.15:
            source.connector_crash()
        if pick.random() < 0.10:
            source.partial_then_crash()
    return source
