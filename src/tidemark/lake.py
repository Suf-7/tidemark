"""Write batches to several Delta tables as one atomic step.

Delta Lake makes a write to one table atomic. It has nothing for two tables. So
each batch ends by creating one small file in the commit log, which records the
version of every table, the source LSN and the Kafka positions. Readers open
the tables at the versions in the newest commit file. Until that file exists,
the batch does not.
"""

from __future__ import annotations

import json
import os
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from datetime import datetime
from pathlib import Path

import pyarrow as pa
from deltalake import CommitProperties, DeltaTable, write_deltalake

from .assembler import Batch, Partition

TYPES = {
    "bigint": pa.int64(),
    "text": pa.string(),
    "boolean": pa.bool_(),
    "double": pa.float64(),
    "timestamptz": pa.timestamp("us", tz="UTC"),
}
OP = "_op"


class Fenced(RuntimeError):
    """Another writer has touched the lake, so this one must stop."""


@dataclass(frozen=True)
class TableSpec:
    name: str
    key: tuple[str, ...]
    columns: dict[str, str]

    @property
    def schema(self) -> pa.Schema:
        return pa.schema([(c, TYPES[t]) for c, t in self.columns.items()])

    def convert(self, row: dict) -> dict:
        if row.keys() != self.columns.keys():
            changed = sorted(row.keys() ^ self.columns.keys())
            raise ValueError(f"columns of {self.name} changed at the source: {changed}")
        return {
            c: datetime.fromisoformat(v)
            if v is not None and self.columns[c] == "timestamptz"
            else v
            for c, v in row.items()
        }


@dataclass(frozen=True)
class Commit:
    id: int = 0
    lsn: int = 0
    transactions: int = 0
    events: int = 0
    versions: dict[str, int] = field(default_factory=dict)
    positions: list[tuple[str, int, int]] = field(default_factory=list)
    snapshot_done: bool = False
    source_ms: int | None = None
    written_ms: int = 0


def fold(batch: Batch, spec: TableSpec) -> tuple[list[dict], bool]:
    """Reduce a batch to one final action per row.

    Returns the rows, each with an ``_op`` of i, u or d, and whether all of them
    are new. New rows can be appended, which is far cheaper than a merge.
    """
    first: dict[tuple, str] = {}
    last: dict[tuple, dict | None] = {}
    for change in batch.changes:
        if change.table == spec.name:
            first.setdefault(change.key, change.op)
            last[change.key] = change.row
    rows = []
    for key, row in last.items():
        created = first[key] in "cr"
        if row is not None:
            rows.append({**spec.convert(row), OP: "i" if created else "u"})
        elif not created:  # created and deleted in one batch leaves no trace
            blank = dict.fromkeys(spec.columns)
            rows.append({**blank, **dict(zip(spec.key, key, strict=True)), OP: "d"})
    return rows, all(r[OP] == "i" for r in rows)


class Lake:
    def __init__(
        self,
        path: str | Path,
        specs: dict[str, TableSpec],
        *,
        compact_every: int = 100,
        step: Callable[[str], None] = lambda name: None,
        always_merge: bool = False,
    ):
        self.path = Path(path)
        self.specs = specs
        self.log = self.path / "_commits"
        self.compact_every = compact_every
        self.step = step  # tests use this to crash between any two writes
        self.always_merge = always_merge
        self.head = Commit()
        self._live: dict[str, int] = {}

    # Reading

    def commit_ids(self) -> list[int]:
        return sorted(int(p.stem) for p in self.log.glob("*.json"))

    def commit(self, commit_id: int | None = None) -> Commit:
        """Read one commit, or the newest."""
        if commit_id is None:
            ids = self.commit_ids()
            if not ids:
                return Commit()
            commit_id = ids[-1]
        data = json.loads((self.log / f"{commit_id:020}.json").read_text())
        data["positions"] = [tuple(p) for p in data["positions"]]
        return Commit(**data)

    def read(self, table: str, commit: Commit | None = None) -> pa.Table:
        commit = commit or self.commit()
        version = commit.versions[table]
        data = self._delta(table, version).to_pyarrow_table(engine="datafusion")
        return data.cast(self.specs[table].schema)

    def _delta(self, table: str, version: int | None = None) -> DeltaTable:
        return DeltaTable(str(self.path / table), version=version)

    # Writing

    def recover(self) -> Commit:
        """Undo whatever a crashed writer left unfinished, and take over."""
        self.log.mkdir(parents=True, exist_ok=True)
        for leftover in self.log.glob("*.tmp"):
            leftover.unlink(missing_ok=True)
        self.head = self.commit()
        for name, spec in self.specs.items():
            where = str(self.path / name)
            if not DeltaTable.is_deltatable(where):
                DeltaTable.create(where, schema=spec.schema, name=name)
            table = DeltaTable(where)
            wanted = self.head.versions.get(name, 0)
            if table.version() != wanted and not self._same(table, wanted):
                # Replaying on top of a half-written batch is not enough: the
                # next batch may end at a different transaction, and then the
                # tables would disagree.
                table.restore(wanted)
                self.step(f"restored {name}")
            self._live[name] = DeltaTable(where).version()
        return self.head

    def _same(self, table: DeltaTable, version: int) -> bool:
        """True if a restore already brought the table back to this version."""
        old = self._delta(table.metadata().name, version)
        return set(table.file_uris()) == set(old.file_uris())

    def write(self, batch: Batch, positions: dict[Partition, int]) -> Commit:
        commit_id = self.head.id + 1
        for spec in self.specs.values():
            rows, all_new = fold(batch, spec)
            if rows:
                self._write_table(spec, rows, all_new and not self.always_merge)
                self.step(f"wrote {spec.name}")
        if commit_id % self.compact_every == 0:
            for name in self.specs:
                table = self._delta(name)
                self._check(name, table.version())
                table.optimize.compact()
                self._live[name] = table.version()
                self.step(f"compacted {name}")
        commit = Commit(
            id=commit_id,
            lsn=batch.lsn,
            transactions=self.head.transactions + batch.transactions,
            events=self.head.events + len(batch.changes),
            versions=dict(self._live),
            positions=sorted((t, p, o) for (t, p), o in positions.items()),
            snapshot_done=True,
            source_ms=batch.committed_ms,
            written_ms=time.time_ns() // 1_000_000,
        )
        self._publish(commit)
        self.step("committed")
        self.head = commit
        return commit

    def _write_table(self, spec: TableSpec, rows: list[dict], append: bool) -> None:
        name = spec.name
        table = self._delta(name)
        self._check(name, table.version())
        source = pa.Table.from_pylist(
            rows, schema=spec.schema.append(pa.field(OP, pa.string()))
        )
        if append:
            write_deltalake(table, source.drop_columns([OP]), mode="append")
        else:
            (
                table.merge(
                    source,
                    predicate=" and ".join(f"t.{k} = s.{k}" for k in spec.key),
                    source_alias="s",
                    target_alias="t",
                    commit_properties=CommitProperties(max_commit_retries=0),
                )
                .when_matched_delete(predicate=f"s.{OP} = 'd'")
                .when_matched_update({c: f"s.{c}" for c in spec.columns})
                .when_not_matched_insert(
                    {c: f"s.{c}" for c in spec.columns}, predicate=f"s.{OP} <> 'd'"
                )
                .execute()
            )
        version = self._delta(name).version()
        self._check(name, version - 1)
        self._live[name] = version

    def _check(self, name: str, version: int) -> None:
        if version != self._live[name]:
            raise Fenced(
                f"{name} is at version {version}, expected {self._live[name]}: "
                "another writer is active"
            )

    def _publish(self, commit: Commit) -> None:
        """Create the commit file whole, or fail if that number is taken."""
        final = self.log / f"{commit.id:020}.json"
        temporary = self.log / f"{commit.id:020}.{os.getpid()}.tmp"
        with temporary.open("w") as f:
            json.dump(asdict(commit), f)
            f.flush()
            os.fsync(f.fileno())
        self.step("staged commit")
        try:
            os.link(temporary, final)
        except FileExistsError:
            raise Fenced(f"commit {commit.id} was written by someone else") from None
        finally:
            temporary.unlink(missing_ok=True)
