"""The demo source: a small bank whose books must always balance."""

from __future__ import annotations

import random
import threading
import time

import psycopg

OPENING = 100_000  # every account opens with this many cents

SCHEMA = """
create table accounts (
    id         bigint primary key,
    owner      text not null,
    opening    bigint not null,
    balance    bigint not null,
    updated_at timestamptz not null default clock_timestamp()
);
create table transfers (
    id           bigint generated always as identity primary key,
    from_account bigint not null,
    to_account   bigint not null,
    amount       bigint not null check (amount > 0),
    status       text not null default 'done',
    created_at   timestamptz not null default clock_timestamp()
);
alter table accounts replica identity full;
alter table transfers replica identity full;
"""


def create(dsn: str, accounts: int) -> None:
    with psycopg.connect(dsn) as conn:
        conn.execute("drop table if exists accounts, transfers")
        conn.execute(SCHEMA)
        conn.execute(
            "insert into accounts (id, owner, opening, balance) "
            "select n, 'Customer ' || n, %s, %s from generate_series(1, %s) n",
            (OPENING, OPENING, accounts),
        )


def move(cur, source: int, target: int, amount: int) -> None:
    # Lock in id order, so that two opposite transfers cannot deadlock.
    cur.execute(
        "select id from accounts where id in (%s, %s) order by id for update",
        (source, target),
    )
    if len(cur.fetchall()) < 2:
        return  # one of them has been closed
    change = "update accounts set balance = balance + %s, updated_at = clock_timestamp() where id = %s"
    cur.execute(change, (-amount, source))
    cur.execute(change, (amount, target))
    cur.execute(
        "insert into transfers (from_account, to_account, amount) values (%s, %s, %s)",
        (source, target, amount),
    )


def reverse(cur) -> None:
    """Undo a recent transfer: updates three rows in two tables."""
    cur.execute(
        "select id, from_account, to_account, amount from transfers "
        "where status = 'done' order by id desc limit 1 offset %s",
        (random.randrange(50),),
    )
    if not (found := cur.fetchone()):
        return
    transfer, source, target, amount = found
    cur.execute(
        "select id from accounts where id in (%s, %s) order by id for update",
        (source, target),
    )
    if len(cur.fetchall()) < 2:
        return
    cur.execute(
        "update transfers set status = 'reversed' where id = %s and status = 'done'",
        (transfer,),
    )
    if cur.rowcount:
        change = "update accounts set balance = balance + %s where id = %s"
        cur.execute(change, (amount, source))
        cur.execute(change, (-amount, target))


def close(cur, account: int, heir: int) -> None:
    """Close an account: move what is left to another, then delete the row."""
    cur.execute(
        "select id, balance from accounts where id in (%s, %s) order by id for update",
        (account, heir),
    )
    rows = dict(cur.fetchall())
    if len(rows) == 2:
        if rows[account] > 0:
            move(cur, account, heir, rows[account])
        elif rows[account] < 0:
            move(cur, heir, account, -rows[account])
        cur.execute("delete from accounts where id = %s", (account,))


def payroll(cur, accounts: int) -> None:
    """One employer pays fifty people in a single transaction."""
    people = random.sample(range(1, accounts + 1), 51)
    cur.execute(
        "select id from accounts where id = any(%s) order by id for update", (people,)
    )
    for person in people[1:]:
        move(cur, people[0], person, random.randint(1, 500))


class Workload:
    """Clients that keep moving money, and reconnect when the database dies."""

    def __init__(self, dsn: str, accounts: int, rate: float, clients: int = 4):
        self.dsn = dsn
        self.accounts = accounts
        self.pause = clients / rate
        self.done = 0
        self._stop = threading.Event()
        self._threads = [threading.Thread(target=self._run) for _ in range(clients)]

    def _one(self, conn) -> None:
        kind = random.random()
        with conn.transaction(), conn.cursor() as cur:
            a, b = random.sample(range(1, self.accounts + 1), 2)
            if kind < 0.02:
                payroll(cur, self.accounts)
            elif kind < 0.10:
                reverse(cur)
            elif kind < 0.103:
                close(cur, a, b)
            else:
                move(cur, a, b, random.randint(1, 5000))
            if kind > 0.95:
                raise psycopg.Rollback  # must never reach the lake

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                with psycopg.connect(
                    self.dsn, connect_timeout=2, autocommit=True
                ) as conn:
                    while not self._stop.is_set():
                        started = time.monotonic()
                        try:
                            self._one(conn)
                            self.done += 1
                        except psycopg.errors.DeadlockDetected:
                            pass
                        spent = time.monotonic() - started
                        self._stop.wait(max(0.0, self.pause - spent))
            except psycopg.Error:
                self._stop.wait(0.3)

    def start(self) -> None:
        for thread in self._threads:
            thread.start()

    def stop(self) -> None:
        self._stop.set()
        for thread in self._threads:
            thread.join()
