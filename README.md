# Tidemark

Change data capture from Postgres to Delta Lake, through Debezium and Kafka, that keeps every source transaction whole.

**[See a recorded run: suf-7.github.io/tidemark](https://suf-7.github.io/tidemark/)**

[![CI](https://github.com/Suf-7/tidemark/actions/workflows/ci.yml/badge.svg)](https://github.com/Suf-7/tidemark/actions/workflows/ci.yml)

![Error in the bank's total over time. The table-by-table pipeline drifts from zero; Tidemark stays on it](docs/images/run.png)

## The problem

A bank transfer lowers one balance, raises another and adds a record of the transfer. In Postgres that is one transaction. Debezium then sends it as separate events, on separate Kafka topics, and most pipelines copy each table on its own. They get there in the end. Until then, a report can show money that has left one account and not arrived in the other.

Tidemark puts the transactions back together and publishes all tables at once. Every version of the lake is a state the database was really in.

## Does it work?

The test is a small bank whose books must always balance. While clients move money, `tidemark chaos` kills Postgres, Kafka, Kafka Connect and the sink with SIGKILL. Then it checks **every version of the lake that a reader could have seen**:

1. The total across all accounts never changes.
2. Each balance equals its opening balance plus transfers in, less transfers out.
3. At the end, every row matches Postgres.

Six runs in CI on 28 December 2026, about a minute each:

| | Table by table | Tidemark |
|---|---:|---:|
| Versions published | 211 | 142 |
| Versions that did not balance | **77** | **0** |
| Worst error in the total | $2,641 | $0 |
| Rows that differ from Postgres at the end | 0 | 0 |

They cover 69,364 transactions and 51 kills.

The table-by-table pipeline is there for comparison. It reads the same topics and also skips repeated events. It is only judged once its first load is complete.

With nothing being killed, a change is visible in the lake a median of 1.2 seconds after it commits in Postgres. That is at about 150 transactions a second on a laptop.

## Run it

You need Python 3.11 or later and Docker. It takes about two minutes, plus the first image download.

```bash
git clone https://github.com/Suf-7/tidemark && cd tidemark
pip install -e .
tidemark chaos --seconds 60 --seed 1
```

Then query any version the run published:

```bash
tidemark query --lake work/tidemark --commit 20 "select count(*), sum(balance) from accounts"
```

There is also a way to run it [without Docker](docs/without-docker.md).

## How it works

```mermaid
flowchart LR
  PG[(Postgres)] --> D[Debezium] --> K[Kafka] --> A[Assembler]
  A -->|whole transactions| W[Lake writer]
  W --> T[(Delta tables)]
  W -->|last| C[Commit file]
```

- **Rebuild.** Debezium can mark where each transaction ends. The assembler holds events until Kafka shows that nothing is missing, then releases transactions in commit order.
- **Publish.** Delta Lake commits one table at a time. After writing the tables, Tidemark creates one small file that names the version of each. Readers follow that file.
- **Recover.** The same file holds the Kafka positions. After a crash, tables are restored to the versions it names, and reading resumes from those positions.

[docs/design.md](docs/design.md) covers the details, the limits, and two failures the chaos test found. Kafka Connect, killed seconds after its first snapshot, forgot its position and skipped changes. And after a restart, a marker counted 47 events for a transaction that had 150.

## Tests

- **Simulated streams.** 400 random histories with repeated, partial and reordered messages. Every batch must match a state the source really had. The table-by-table approach has to fail this test, which shows that the test can fail.
- **A crash after every write.** The writer is stopped between any two steps, including during recovery.
- **Chaos in CI.** Six runs against real services on every push, one of them with a new seed.

## Layout

| Path | Purpose |
|---|---|
| [`assembler.py`](src/tidemark/assembler.py) | Rebuilds transactions. No I/O |
| [`lake.py`](src/tidemark/lake.py) | Writes, publishes and restores the Delta tables |
| [`sink.py`](src/tidemark/sink.py) | Reads Kafka and connects the two |
| [`bank.py`](src/tidemark/bank.py), [`chaos.py`](src/tidemark/chaos.py), [`audit.py`](src/tidemark/audit.py) | The demo bank, the killing and the checking |

Built with Python, PostgreSQL, Debezium, Apache Kafka, Delta Lake and DuckDB. MIT licensed.
