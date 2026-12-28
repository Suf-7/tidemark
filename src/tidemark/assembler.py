"""Rebuild whole source transactions from Debezium events.

Debezium spreads a transaction over one topic per table, and Kafka spreads each
topic over partitions. Nothing arrives together. What it does guarantee:

* events enter each partition in the order their transactions committed;
* an END marker, on a single-partition topic, gives a transaction's commit LSN,
  and cannot be read before that transaction's events can be;
* after a crash, events are repeated, never lost.

The marker also has an event count, but it can be too low: if the connector
restarts inside a transaction, it may count only what came after. So the count
can show that something is missing, never that everything is here. For that, the
caller reads every partition up to where it ended when the marker was seen, and
then calls ``settle``.

The assembler releases transactions strictly in commit order. It does no I/O.
"""

from __future__ import annotations

import json
from collections import defaultdict, deque
from collections.abc import Iterable
from dataclasses import dataclass, field

Partition = tuple[str, int]


class SourceReset(RuntimeError):
    """The connector lost its place and took another snapshot."""


class MissingEvents(RuntimeError):
    """Kafka does not hold every event of a transaction."""


@dataclass(frozen=True, slots=True)
class Change:
    table: str
    key: tuple
    op: str  # c, u, d, or r for a snapshot row
    row: dict | None
    lsn: int
    order: int
    source: Partition
    offset: int

    @property
    def identity(self) -> tuple:
        # Rows of one multi-row insert share an LSN, so the LSN is not enough.
        return self.lsn, self.table, self.key, self.op


@dataclass(slots=True)
class Batch:
    """A run of consecutive transactions, ready to be written as one."""

    lsn: int
    transactions: int = 0
    changes: list[Change] = field(default_factory=list)
    committed_ms: int | None = None  # source commit time of the last transaction


@dataclass(slots=True)
class _End:
    xid: int
    lsn: int
    count: int
    ts_ms: int
    offset: int


def _parse_change(topic, partition, offset, key, value) -> Change:
    source = value["source"]
    return Change(
        table=source["table"],
        key=tuple(json.loads(key).values()),
        op=value["op"],
        row=value["after"],
        lsn=source["lsn"],
        order=(value.get("transaction") or {}).get("total_order", 0),
        source=(topic, partition),
        offset=offset,
    )


class Assembler:
    def __init__(self, prefix: str, applied_lsn: int = 0, snapshot_done: bool = False):
        self.tx_topic = f"{prefix}.transaction"
        self.note_topic = f"{prefix}.notifications"
        self.applied_lsn = applied_lsn
        self.snapshot_done = snapshot_done
        self._settled_lsn = 0
        self._next: dict[Partition, int] = {}
        self._open: dict[int, dict[tuple, Change]] = defaultdict(dict)
        self._ends: deque[_End] = deque()
        self._snapshot: dict[int, dict[tuple, Change]] = defaultdict(dict)
        self._snapshot_counts: dict[str, int] = {}
        self._snapshot_complete = False
        self._note_hold: int | None = None

    def add(self, topic: str, partition: int, offset: int, key, value) -> None:
        self._next[topic, partition] = offset + 1
        value = json.loads(value)
        if topic == self.tx_topic:
            self._add_marker(offset, value)
        elif topic == self.note_topic:
            self._add_notification(offset, value)
        else:
            change = _parse_change(topic, partition, offset, key, value)
            if change.op != "r":
                xid = value["source"]["txId"]
                self._open[xid].setdefault(change.identity, change)
            elif not self.snapshot_done:
                self._snapshot[change.lsn][change.table, change.key] = change

    def _add_marker(self, offset: int, value: dict) -> None:
        if value["status"] != "END":
            return
        # The id is "<xid>:<lsn>", and its LSN differs on every event of the
        # transaction. Only the xid links them; END carries the commit LSN.
        xid, lsn = map(int, value["id"].split(":"))
        if lsn <= self.applied_lsn:
            self._open.pop(xid, None)  # a replay of something already applied
        elif not self._ends or lsn > self._ends[-1].lsn:
            end = _End(xid, lsn, value["event_count"], value["ts_ms"], offset)
            self._ends.append(end)

    def _add_notification(self, offset: int, value: dict) -> None:
        if value["aggregate_type"] != "Initial Snapshot":
            return
        if self.snapshot_done:
            if value["type"] == "STARTED":
                # Changes made before the new snapshot may never be sent, so
                # carrying on would quietly build on incomplete data.
                raise SourceReset(
                    "the connector took a second snapshot: rebuild the lake"
                )
            return
        data = value.get("additional_data") or {}
        if value["type"] == "STARTED":  # also sent when a snapshot starts over
            self._snapshot_counts = {}
            self._snapshot_complete = False
            self._note_hold = offset
        elif value["type"] == "TABLE_SCAN_COMPLETED":
            table = data["scanned_collection"].rsplit(".", 1)[-1]
            self._snapshot_counts[table] = int(data["total_rows_scanned"])
        elif value["type"] == "COMPLETED":
            self._snapshot_complete = True

    def _take_snapshot(self) -> Batch | None:
        if not self._snapshot_complete:
            return None
        lsn = max(self._snapshot, default=0)
        rows = self._snapshot.get(lsn, {})
        seen: dict[str, int] = defaultdict(int)
        for table, _ in rows:
            seen[table] += 1
        if any(seen[t] != n for t, n in self._snapshot_counts.items()):
            return None
        self.snapshot_done = True
        self.applied_lsn = lsn
        self._snapshot.clear()
        self._note_hold = None
        while self._ends and self._ends[0].lsn <= lsn:
            self._open.pop(self._ends.popleft().xid, None)
        return Batch(lsn, 1, list(rows.values()))

    def newest_marker(self) -> int:
        """The LSN of the last END marker read, or 0 if none is waiting."""
        return self._ends[-1].lsn if self._ends else 0

    def settle(self, lsn: int) -> None:
        """Every event of every transaction up to this LSN has been added."""
        self._settled_lsn = max(self._settled_lsn, lsn)

    def take(self, max_events: int = 50_000) -> Batch | None:
        """Return the next complete transactions, or None if there are none."""
        if not self.snapshot_done:
            return self._take_snapshot()
        batch = Batch(self.applied_lsn)
        while self._ends and len(batch.changes) < max_events:
            end = self._ends[0]
            if end.lsn > self._settled_lsn:
                break
            events = self._open.get(end.xid, {})
            if len(events) < end.count:
                raise MissingEvents(
                    f"transaction {end.xid} has {len(events)} events, "
                    f"but its END marker counts {end.count}"
                )
            self._ends.popleft()
            self._open.pop(end.xid, None)
            ordered = sorted(events.values(), key=lambda c: (c.lsn, c.order))
            batch.changes += ordered
            batch.transactions += 1
            batch.lsn = self.applied_lsn = end.lsn
            batch.committed_ms = end.ts_ms
        if not batch.transactions:
            return None
        self._drop_leftovers(batch.changes)
        return batch

    def _drop_leftovers(self, applied: Iterable[Change]) -> None:
        """Forget replayed events whose END marker was read before they were.

        Partitions are in commit order. So an event that sits before an applied
        one, and has no END marker waiting, belongs to a transaction whose END
        has already gone by. It must be a repeat.
        """
        reached: dict[Partition, int] = {}
        for change in applied:
            last = reached.get(change.source, -1)
            reached[change.source] = max(last, change.offset)
        waiting = {end.xid for end in self._ends}
        for xid in [x for x in self._open if x not in waiting]:
            events = self._open[xid]
            for identity, c in list(events.items()):
                if c.offset < reached.get(c.source, -1):
                    del events[identity]
            if not events:
                del self._open[xid]

    def positions(self) -> dict[Partition, int]:
        """Where to resume reading so that nothing still buffered is missed."""
        positions = dict(self._next)

        def hold(partition: Partition, offset: int) -> None:
            positions[partition] = min(positions[partition], offset)

        for group in (*self._open.values(), *self._snapshot.values()):
            for change in group.values():
                hold(change.source, change.offset)
        for end in self._ends:
            hold((self.tx_topic, 0), end.offset)
        if self._note_hold is not None:
            hold((self.note_topic, 0), self._note_hold)
        return positions


class PerTableAssembler(Assembler):
    """The usual approach, kept for comparison: ignore transaction boundaries.

    Every event is released as soon as it is read. Repeated and out-of-date
    events are skipped by comparing LSNs per row, as a careful per-table sink
    would do.
    """

    def __init__(self, prefix: str, applied_lsn: int = 0, snapshot_done: bool = False):
        super().__init__(prefix, applied_lsn, snapshot_done)
        self._ready: list[Change] = []
        self._latest: dict[tuple, int] = {}

    def add(self, topic: str, partition: int, offset: int, key, value) -> None:
        self._next[topic, partition] = offset + 1
        if topic in (self.tx_topic, self.note_topic):
            return
        change = _parse_change(topic, partition, offset, key, json.loads(value))
        row = change.table, change.key
        if change.lsn > self._latest.get(row, -1):
            self._latest[row] = change.lsn
            self._ready.append(change)

    def take(self, max_events: int = 50_000) -> Batch | None:
        if not self._ready:
            return None
        changes, self._ready = self._ready, []
        self.applied_lsn = max(self.applied_lsn, *(c.lsn for c in changes))
        return Batch(self.applied_lsn, 0, changes)
