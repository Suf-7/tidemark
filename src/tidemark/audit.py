"""Check the books in every version of the lake that a reader could have seen."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

import duckdb
import psycopg
import pyarrow as pa

from .bank import OPENING
from .lake import Commit, Lake

# Two rules that hold after every transaction in the source.
# 1. Transfers only move money, so the total never changes.
# 2. Every balance equals the opening balance plus what came in, less what went out.
CHECK = """
with moves as (
    select to_account as id, amount from transfers where status = 'done'
    union all
    select from_account, -amount from transfers where status = 'done'
), net as (select id, sum(amount) as amount from moves group by id)
select
    (select coalesce(sum(balance), 0) from accounts)::bigint,
    (select count(*) from accounts a left join net using (id)
     where a.balance <> a.opening + coalesce(net.amount, 0))
"""


@dataclass(frozen=True)
class Finding:
    commit: int
    written_ms: int
    total: int
    wrong_accounts: int
    expected: int

    @property
    def ok(self) -> bool:
        return self.total == self.expected and self.wrong_accounts == 0


def check(lake: Lake, commit: Commit, expected: int) -> Finding:
    with duckdb.connect() as db:
        for table in ("accounts", "transfers"):
            db.register(table, lake.read(table, commit))
        total, wrong = db.execute(CHECK).fetchall()[0]
    return Finding(commit.id, commit.written_ms, total, wrong, expected)


def audit(lake: Lake, accounts: int, since_ms: int = 0) -> list[Finding]:
    commits = [lake.commit(i) for i in lake.commit_ids()]
    commits = [c for c in commits if c.written_ms >= since_ms]
    with ThreadPoolExecutor(6) as pool:
        return list(pool.map(lambda c: check(lake, c, accounts * OPENING), commits))


def differences(lake: Lake, dsn: str) -> dict[str, int]:
    """Count rows that differ between Postgres and the newest lake commit."""
    commit = lake.commit()
    result = {}
    with psycopg.connect(dsn) as conn, duckdb.connect() as db:
        for name, spec in lake.specs.items():
            columns = ", ".join(spec.columns)
            rows = conn.execute(f"select {columns} from {name}").fetchall()
            source = pa.Table.from_pylist(
                [dict(zip(spec.columns, r, strict=True)) for r in rows], spec.schema
            )
            if name not in commit.versions:
                result[name] = len(rows)
                continue
            db.register("source", source)
            db.register("target", lake.read(name, commit))
            result[name] = db.execute(
                "select count(*) from ("
                "(select * from source except all select * from target) union all "
                "(select * from target except all select * from source))"
            ).fetchall()[0][0]
    return result
