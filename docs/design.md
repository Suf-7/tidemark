# Design

## The path of a change

```mermaid
flowchart LR
  PG[(Postgres)] -->|logical replication| D[Debezium]
  D --> K1[accounts topic]
  D --> K2[transfers topic]
  D --> K3[transaction markers]
  D --> K4[snapshot notifications]
  K1 & K2 & K3 & K4 --> A[Assembler]
  A -->|whole transactions,<br/>in commit order| W[Lake writer]
  W --> T1[(accounts<br/>Delta)]
  W --> T2[(transfers<br/>Delta)]
  W -->|last| C[Commit file]
  C --> R[Readers]
```

## Rebuilding a transaction

With `provide.transaction.metadata`, Debezium sends an END marker for each transaction, holding its commit LSN and event count. [`assembler.py`](../src/tidemark/assembler.py) buffers events until a transaction is complete, then releases transactions in commit order.

**Knowing that a transaction is complete.** Waiting for the event count looks obvious, and the first version did that. It is wrong. In CI, a marker said 47 for a transaction of 150 events, after the connector had restarted in the middle of it. Had exactly 47 events arrived at that point, the sink would have published a third of a transaction.

So the count is only used to detect loss. Completeness comes from Kafka instead. With exactly-once mode on, a marker cannot be read before the events that precede it. After reading a marker, [`sink.py`](../src/tidemark/sink.py) asks Kafka where every partition ends. Once it has read that far everywhere, nothing up to that marker can be missing.

**The transaction id is not the same on every event.** It looks like `758:29037736`, a transaction number and an LSN. The LSN is that of the event, so it changes within one transaction. Grouping by the whole id would never complete anything. Only the first part links events together.

**Repeated events.** Debezium repeats events after a crash. In a probe with two crashes, 145 of 2,031 transactions had repeats. Exactly-once mode makes this rare, but killing the broker still caused some. An event is identified by its LSN, table, key and operation. The LSN alone is not enough, because the rows of one multi-row insert can share it.

**Leftovers.** The END marker is on another topic, so a repeated marker can be read before the repeated events it belongs to. Those events would then wait forever and hold the resume position back. Each partition is in commit order. So if an event sits before one that has been applied, and no END marker is waiting for it, its marker has already gone by and it can be dropped.

**The first snapshot** has no transaction markers. Debezium's notifications say how many rows each table had, and the snapshot is released when that many have arrived. An empty table reports zero, so it does not block.

## Publishing several tables at once

Delta Lake makes a write to one table atomic, but not a write to two. [`lake.py`](../src/tidemark/lake.py) writes each table, then creates one file in `_commits/`:

```json
{"id": 42, "lsn": 33113304, "versions": {"accounts": 57, "transfers": 44}, "positions": [["bank.transaction", 0, 9120], "..."]}
```

Readers open each table at the version in the newest file. The file is written under a temporary name and hard-linked into place, so it appears complete or not at all, and two writers cannot both create the same number. Delta's own log works in a similar way.

The Kafka positions are in the same file as the versions they belong to. Kafka's own committed offsets are not used, so data and position cannot disagree.

## Recovering from a crash

A crash can leave some tables written and no commit file. On startup, any table that is ahead of the last commit is restored to the version the commit names.

It is tempting to skip that, since merging the same rows twice gives the same result. That is not enough. After a restart, the next batch may end at a different transaction. One table would then be ahead of the other, inside a published commit.

## A second snapshot

This is another failure the chaos test found. One run stopped making progress. Kafka Connect had been killed seconds after the first snapshot, before it had saved its position. On restart it found no position, took a second snapshot and streamed from there. Changes made between the two snapshots were never sent as events. A sink that ignored the second snapshot would keep going on incomplete data.

Two things changed:

1. Kafka Connect now runs with `exactly.once.source.support`. Events and the connector's position are committed in one Kafka transaction, so one cannot survive without the other.
2. The position can still be lost in other ways, such as someone resetting the connector. The check for complete transactions covers the notifications topic too, so the sink reads about a second snapshot before it applies anything after it. If a second snapshot has started, it stops with an error.

## A pipeline that stops

Killing the Kafka broker over and over sometimes stopped the pipeline for good. Kafka's transaction coordinator said the connector had no open transaction, while the partitions still held one open. Such a hanging transaction never times out, consumers cannot read past it, and restarting Kafka Connect does not help.

Nothing wrong is published when this happens. The lake stays at its last good version and falls behind. The way out is to abort the transaction with Kafka's own `kafka-transactions.sh`. That is safe here, because the connector's position was part of the same transaction, so the events are sent again.

The chaos test does this when a transaction has been open for 15 seconds, three times its timeout, and counts it in the report as `hanging_transactions_cleared`. I have not found the cause inside Kafka. The test has a single broker without replicas, which is not how Kafka is meant to be run.

In production this needs an alert on how far the lake is behind.

## Limits

- **One sink process.** Transactions are applied in a single order, so there is nothing to scale out. If a second sink starts by mistake, the version checks stop one of them. Those checks catch mistakes; they are not a lock.
- **Local or network disk only.** The commit file relies on hard links. Object storage would need a conditional write instead.
- **Memory.** A transaction is held in memory until it is complete, as is the first snapshot.
- **Readers must use the commit file.** Something that opens a Delta table directly gets the newest version of that table, without the guarantee.
- **No schema changes.** If a column is added or removed at the source, the sink stops and says which.
- **No `TRUNCATE`.** Debezium skips it by default.
- **Killed processes, not lost disks.** The chaos test uses SIGKILL. It does not cut the power or corrupt files, and Kafka has one broker with no replicas.
