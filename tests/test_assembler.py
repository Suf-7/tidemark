"""Every prefix the assembler releases must be a state the source really had."""

import copy
import json
import random

import pytest
from simulator import Reader, Source, build

from tidemark.assembler import (
    Assembler,
    MissingEvents,
    PerTableAssembler,
    SourceReset,
)


def apply(state: dict, batch) -> None:
    for c in batch.changes:
        if c.op == "d":
            del state[c.table][c.key[0]]
        else:
            state[c.table][c.key[0]] = c.row


def run(source: Source, seed: int, kind=Assembler, restarts: bool = True):
    """Consume everything, restarting from the last saved position at random."""
    rng = random.Random(seed)
    state = {"accounts": {}, "transfers": {}}
    seen, positions, assembler = [], {}, kind("bank")
    reader = Reader(source, seed, positions)
    while True:
        fed = reader.feed(assembler, rng.randint(1, 60))
        if batch := assembler.take(rng.randint(1, 40)):
            apply(state, batch)
            positions = positions | assembler.positions()
            seen.append((batch.lsn, copy.deepcopy(state)))
        elif not fed:
            return seen, assembler
        if restarts and rng.random() < 0.15:
            assembler = kind("bank", assembler.applied_lsn, assembler.snapshot_done)
            reader = Reader(source, rng.random(), positions)


@pytest.mark.parametrize("block", range(10))
def test_every_batch_ends_on_a_real_source_state(block):
    for seed in range(block * 40, block * 40 + 40):
        source = build(seed)
        history = dict(source.history)
        seen, _ = run(source, seed)
        for lsn, state in seen:
            assert state == history[lsn], f"seed {seed}, lsn {lsn}"
        assert seen[-1][0] == source.history[-1][0], f"seed {seed} stopped early"


def test_the_per_table_approach_fails_the_same_check():
    """Guards the tests: if this passed, they would prove nothing."""
    broken = 0
    for seed in range(20):
        source = Source(seed)
        source.snapshot()
        for _ in range(25):
            source.transact()
        seen, _ = run(source, seed, PerTableAssembler, restarts=False)
        real = [state for _, state in source.history]
        broken += any(state not in real for _, state in seen)
        assert seen[-1][1] == real[-1]  # it does get there in the end
    assert broken == 20


def test_leftovers_of_a_replay_do_not_hold_the_position_back():
    source = Source(1)
    source.snapshot()
    for _ in range(5):
        source.transact()
    # Read the repeated END marker before the repeated events it belongs to.
    assembler = Assembler("bank")
    Reader(source, 1, {}).feed(assembler, 10**6)
    while assembler.take():
        pass
    for message in source.sent[-1]:
        source._put(*message)
    marker = len(source.topics["bank.transaction", 0]) - 1
    key, value = source.topics["bank.transaction", 0][marker]
    assembler.add("bank.transaction", 0, marker, key, value)
    reader = Reader(source, 2, assembler.positions())
    reader.feed(assembler, 10**6)
    assert assembler._open
    for _ in range(12):
        source.transact()
    reader.feed(assembler, 10**6)
    while assembler.take():
        pass
    assert not assembler._open
    ends = {p: len(log) for p, log in source.topics.items()}
    assert assembler.positions() == ends


def test_a_low_count_does_not_release_part_of_a_transaction():
    """Found by the chaos test: a marker said 47 for a transaction of 150."""
    source = Source(1)
    source.snapshot()
    source.transact()
    marker = source.topics["bank.transaction", 0]
    key, value = marker[-1]
    marker[-1] = key, json.dumps(json.loads(value) | {"event_count": 1}).encode()
    assembler = Assembler("bank")
    for partition, log in source.topics.items():
        if partition[0] != "bank.public.transfers":
            for offset, (key, value) in enumerate(log):
                assembler.add(*partition, offset, key, value)
    reader = Reader(source, 1, {p: len(m) for p, m in source.topics.items()})
    missing = next(p for p in source.topics if p[0] == "bank.public.transfers")
    reader.at[missing] = 0
    assembler.take()
    reader.settle(assembler)
    assert assembler.take() is None
    reader.feed(assembler, 100)
    assert len(assembler.take().changes) == len(source.sent[0]) - 2


def test_a_lost_event_is_an_error_not_a_guess():
    source = Source(1)
    source.snapshot()
    source.transact()
    source.topics["bank.public.transfers", source.sent[0][3][1]["id"] % 3].pop()
    source.ends_at = {k: dict.fromkeys(v, 0) for k, v in source.ends_at.items()}
    assembler = Assembler("bank")
    Reader(source, 1, {}).feed(assembler, 10**6)
    assembler.take()
    with pytest.raises(MissingEvents, match="END marker counts"):
        assembler.take()


def test_empty_tables_do_not_block_the_snapshot():
    source = Source(1)
    source.tables = {"accounts": {}, "transfers": {}}
    source.snapshot()
    assembler = Assembler("bank")
    Reader(source, 1, {}).feed(assembler, 100)
    batch = assembler.take()
    assert batch.changes == [] and assembler.snapshot_done


def test_a_second_snapshot_stops_the_sink():
    """Found by the chaos test: the connector was killed before it saved its place."""
    source = Source(1)
    source.snapshot()
    assembler = Assembler("bank")
    reader = Reader(source, 1, {})
    reader.feed(assembler, 100)
    assembler.take()
    source.snapshot()
    with pytest.raises(SourceReset):
        reader.feed(assembler, 100)


def test_rows_of_one_insert_can_share_an_lsn():
    source = Source(1)
    source.snapshot()
    messages = [
        (
            "bank.public.transfers",
            {"id": n},
            {
                "op": "c",
                "after": {"id": n, "amount": 1},
                "source": {"table": "transfers", "lsn": 5000, "txId": 77},
                "transaction": {"id": "77:5000", "total_order": n},
            },
        )
        for n in (1, 2, 3)
    ]
    end = {"status": "END", "id": "77:5001", "event_count": 3, "ts_ms": 1}
    for message in [*messages, messages[1], ("bank.transaction", {}, end)]:
        source._put(*message)
    assembler = Assembler("bank")
    Reader(source, 1, {}).feed(assembler, 100)
    assembler.take()
    assert [c.key for c in assembler.take().changes] == [(1,), (2,), (3,)]
