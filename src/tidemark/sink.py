"""Move changes from Kafka to the lake."""

from __future__ import annotations

import logging
import signal
import time

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from .assembler import Assembler, PerTableAssembler
from .config import Config
from .lake import Lake

log = logging.getLogger("tidemark")
RETRIABLE = {
    KafkaError._ALL_BROKERS_DOWN,
    KafkaError._TRANSPORT,
    KafkaError._TIMED_OUT,
    KafkaError._RESOLVE,
}


class Sink:
    def __init__(
        self,
        config: Config,
        lake: Lake,
        brokers: str,
        *,
        per_table: bool = False,
        interval: float = 0.5,
    ):
        self.config = config
        self.lake = lake
        self.interval = interval
        head = lake.recover()
        kind = PerTableAssembler if per_table else Assembler
        self.assembler = kind(config.prefix, head.lsn, head.snapshot_done)
        self.start = {(t, p): offset for t, p, offset in head.positions}
        self.reached: dict[tuple[str, int], int] = {}
        self.barrier: tuple[int, dict[tuple[str, int], int]] | None = None
        self.running = True
        self.consumer = Consumer(
            {
                "bootstrap.servers": brokers,
                # Positions live in the lake, next to the data they describe.
                # Kafka's own committed offsets are never used.
                "group.id": "tidemark",
                "enable.auto.commit": False,
                "isolation.level": "read_committed",
                "enable.partition.eof": True,
                # If Kafka deleted events we still need, stop. Do not skip them.
                "auto.offset.reset": "error",
                "reconnect.backoff.max.ms": 1000,
                "fetch.wait.max.ms": 50,
            }
        )
        log.info("resuming after commit %d, lsn %d", head.id, head.lsn)

    def _assign_new_partitions(self) -> None:
        """Debezium creates a table's topic only when its first event arrives."""
        topics = self.consumer.list_topics(timeout=2).topics
        prefix = self.config.prefix
        wanted = {f"{prefix}.transaction", f"{prefix}.notifications"}
        for name, topic in topics.items():
            table = name.rsplit(".", 1)[-1]
            is_table = name.startswith(f"{prefix}.") and table in self.config.tables
            if name not in wanted and not is_table:
                continue
            new = [p for p in topic.partitions if (name, p) not in self.reached]
            starts = {(name, p): self.start.get((name, p), 0) for p in new}
            if new:
                self.consumer.incremental_assign(
                    [TopicPartition(t, p, offset) for (t, p), offset in starts.items()]
                )
                self.reached |= starts

    def _poll(self) -> None:
        for message in self.consumer.consume(5000, timeout=0.1):
            partition = message.topic(), message.partition()
            if error := message.error():
                if error.code() == KafkaError._PARTITION_EOF:
                    # Kafka's own transaction markers take up offsets but are never
                    # delivered, so this is the only sign that they were passed.
                    self._reach(partition, message.offset())
                    continue
                if error.code() in RETRIABLE or error.retriable():
                    continue
                raise KafkaException(error)
            self._reach(partition, message.offset() + 1)
            self.assembler.add(
                *partition, message.offset(), message.key(), message.value()
            )

    def _reach(self, partition: tuple[str, int], offset: int) -> None:
        self.reached[partition] = max(self.reached.get(partition, 0), offset)

    def _settle(self) -> None:
        """Tell the assembler which transactions have arrived in full.

        Kafka shows an END marker only once it also shows the events before it.
        So note where every partition ends after reading a marker. When all of
        them have been read that far, nothing up to that marker is missing. The
        notifications are included, so a second snapshot is noticed in time.
        """
        if self.barrier is None:
            lsn = self.assembler.newest_marker()
            try:
                self._assign_new_partitions()
                ends = {
                    p: self.consumer.get_watermark_offsets(
                        TopicPartition(*p), timeout=2
                    )[1]
                    for p in self.reached
                }
            except KafkaException:
                return  # the broker is away; try again on the next round
            self.barrier = lsn, ends
        lsn, ends = self.barrier
        if all(self.reached[p] >= end for p, end in ends.items()):
            self.assembler.settle(lsn)
            self.barrier = None

    def run(self) -> None:
        signal.signal(signal.SIGTERM, lambda *_: setattr(self, "running", False))
        last_write = 0.0
        while self.running:
            self._poll()
            self._settle()
            if time.monotonic() - last_write < self.interval:
                continue
            if batch := self.assembler.take():
                last_write = time.monotonic()
                # Positions the consumer has not reached yet keep their start.
                positions = self.start | self.assembler.positions()
                commit = self.lake.write(batch, positions)
                log.info(
                    "commit %d: %d transactions, %d events, lsn %d",
                    commit.id, batch.transactions, len(batch.changes), commit.lsn,
                )  # fmt: skip
        self.consumer.close()
