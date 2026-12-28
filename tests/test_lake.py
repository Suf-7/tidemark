"""Crash the writer between any two steps. Readers must never notice."""

import random

import pytest
from simulator import SPECS, Reader, Source, build

from tidemark.assembler import Assembler, Batch, Change
from tidemark.lake import Fenced, Lake, fold


class Crash(Exception):
    pass


def contents(lake: Lake, commit=None) -> dict:
    return {t: {r["id"]: r for r in lake.read(t, commit).to_pylist()} for t in SPECS}


def crash_on(number: int):
    """A step hook that raises on the nth step."""
    steps = []

    def step(name: str) -> None:
        steps.append(name)
        if len(steps) == number:
            raise Crash(name)

    return step


def session(lake: Lake, source: Source, rng: random.Random) -> None:
    """One life of the sink: recover, then write until everything is applied."""
    head = lake.recover()
    assembler = Assembler("bank", head.lsn, head.snapshot_done)
    start = {(t, p): o for t, p, o in head.positions}
    reader = Reader(source, rng.random(), start)
    while True:
        fed = reader.feed(assembler, rng.randint(20, 120))
        if batch := assembler.take(rng.randint(10, 60)):
            lake.write(batch, start | assembler.positions())
        elif not fed:
            return


@pytest.mark.parametrize("seed", range(12))
def test_crashes_at_every_step_are_invisible(tmp_path, seed):
    source = build(seed, transactions=20)
    history = dict(source.history)
    rng = random.Random(seed)
    places = set()
    # Each life gets a little further before it dies: step 1, 2, 3 and so on.
    for life in range(1, 200):
        lake = Lake(tmp_path, SPECS, compact_every=4, step=crash_on(1 + life % 7))
        try:
            session(lake, source, rng)
            break
        except Crash as crash:
            places.add(str(crash))
            if lake.commit().id:
                assert contents(lake) == history[lake.commit().lsn]
    assert lake.commit().lsn == source.history[-1][0]
    for commit_id in lake.commit_ids():
        commit = lake.commit(commit_id)
        assert contents(lake, commit) == history[commit.lsn], f"commit {commit_id}"
    assert {"wrote accounts", "wrote transfers", "staged commit"} <= places


def test_a_crash_during_recovery_is_recovered_too(tmp_path):
    lake = Lake(tmp_path, SPECS)
    lake.recover()
    a, t = {"id": 1, "balance": 100}, {"id": 1, "amount": 5}
    lake.write(batch(1, ("accounts", "c", a), ("transfers", "c", t)), {})
    before = contents(lake)
    lake.step = crash_on(3)  # both tables written, commit not published
    after = [("accounts", "u", a | {"balance": 1}), ("transfers", "c", t | {"id": 2})]
    with pytest.raises(Crash, match="staged commit"):
        lake.write(batch(2, *after), {})
    with pytest.raises(Crash, match="restored accounts"):
        Lake(tmp_path, SPECS, step=crash_on(1)).recover()
    fresh = Lake(tmp_path, SPECS)
    fresh.recover()
    assert contents(fresh) == before
    fresh.write(batch(2, *after), {})
    assert len(contents(fresh)["transfers"]) == 2


def batch(lsn: int, *changes: tuple) -> Batch:
    made = [
        Change(table, (row["id"],), op, None if op == "d" else row, lsn, n, ("t", 0), n)
        for n, (table, op, row) in enumerate(changes)
    ]
    return Batch(lsn, 1, made)


def test_replay_without_restore_would_mix_two_moments(tmp_path):
    """Why recovery restores tables, even though merges can be repeated."""
    lake = Lake(tmp_path, SPECS)
    lake.recover()
    a = {"id": 1, "balance": 100}
    lake.write(batch(1, ("accounts", "c", a)), {})
    lake.step = crash_on(1)
    big = batch(
        3,
        ("accounts", "u", a | {"balance": 70}),
        ("transfers", "c", {"id": 2, "amount": 30}),
    )
    with pytest.raises(Crash):
        lake.write(big, {})
    fresh = Lake(tmp_path, SPECS)
    fresh.recover()
    small = batch(2, ("transfers", "c", {"id": 1, "amount": 0}))
    fresh.write(small, {})
    assert contents(fresh)["accounts"][1]["balance"] == 100


def test_a_second_writer_is_stopped(tmp_path):
    old = Lake(tmp_path, SPECS)
    old.recover()
    old.write(batch(1, ("accounts", "c", {"id": 1, "balance": 1})), {})
    new = Lake(tmp_path, SPECS)
    new.recover()
    new.write(batch(2, ("accounts", "u", {"id": 1, "balance": 2})), {})
    with pytest.raises(Fenced):
        old.write(batch(2, ("accounts", "u", {"id": 1, "balance": 9})), {})
    with pytest.raises(Fenced):
        old.write(batch(2, ("transfers", "c", {"id": 1, "amount": 9})), {})
    assert contents(new)["accounts"][1]["balance"] == 2


def test_fold_keeps_only_the_final_effect():
    row = {"id": 1, "balance": 1}
    spec = SPECS["accounts"]
    assert fold(batch(1, ("accounts", "c", row), ("accounts", "d", row)), spec) == (
        [],
        True,
    )
    rows, new = fold(batch(1, ("accounts", "d", row), ("accounts", "c", row)), spec)
    assert rows[0]["_op"] == "u" and not new
    rows, new = fold(batch(1, ("accounts", "c", row), ("accounts", "u", row)), spec)
    assert rows[0]["_op"] == "i" and new


def test_a_new_source_column_stops_the_sink():
    row = {"id": 1, "balance": 1, "surprise": True}
    with pytest.raises(ValueError, match="surprise"):
        fold(batch(1, ("accounts", "c", row)), SPECS["accounts"])


def test_a_rival_that_never_publishes_is_noticed(tmp_path):
    """The commit file cannot catch this one: only the table version gives it away."""
    ours, rival = Lake(tmp_path, SPECS), Lake(tmp_path, SPECS, step=crash_on(1))
    ours.recover()
    rival.recover()
    with pytest.raises(Crash):
        rival.write(batch(9, ("accounts", "c", {"id": 9, "balance": 9})), {})
    with pytest.raises(Fenced):
        ours.write(batch(1, ("accounts", "c", {"id": 1, "balance": 1})), {})
