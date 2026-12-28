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
        self.assigned: set[tuple[str, int]] = set()
        self.running = True
        self.notes_read = 0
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
        try:
            topics = self.consumer.list_topics(timeout=2).topics
        except KafkaException:
            return
        prefix = self.config.prefix
        wanted = {f"{prefix}.transaction", f"{prefix}.notifications"}
        for name, topic in topics.items():
            table = name.rsplit(".", 1)[-1]
            is_table = name.startswith(f"{prefix}.") and table in self.config.tables
            if name not in wanted and not is_table:
                continue
            new = [p for p in topic.partitions if (name, p) not in self.assigned]
            if new:
                self.consumer.incremental_assign(
                    [TopicPartition(name, p, self.start.get((name, p), 0)) for p in new]
                )
                self.assigned |= {(name, p) for p in new}

    def _poll(self) -> None:
        for message in self.consumer.consume(5000, timeout=0.1):
            is_note = message.topic() == self.assembler.note_topic
            if error := message.error():
                if error.code() == KafkaError._PARTITION_EOF:
                    if is_note:
                        self.notes_read = max(self.notes_read, message.offset())
                    continue
                if error.code() in RETRIABLE or error.retriable():
                    continue
                raise KafkaException(error)
            if is_note:
                self.notes_read = message.offset() + 1
            self.assembler.add(
                message.topic(),
                message.partition(),
                message.offset(),
                message.key(),
                message.value(),
            )

    def _notes_are_current(self) -> bool:
        """True if every notification older than the events read so far is known.

        A second snapshot is announced before any event that follows it, but on
        another topic. Without this check those events could be applied first.
        """
        partition = TopicPartition(self.assembler.note_topic, 0)
        try:
            _, end = self.consumer.get_watermark_offsets(partition, timeout=2)
        except KafkaException:
            return False
        return self.notes_read >= end

    def run(self) -> None:
        signal.signal(signal.SIGTERM, lambda *_: setattr(self, "running", False))
        last_write = last_refresh = 0.0
        while self.running:
            now = time.monotonic()
            if now - last_refresh > 1:
                self._assign_new_partitions()
                last_refresh = now
            self._poll()
            if time.monotonic() - last_write < self.interval:
                continue
            if not self._notes_are_current():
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
