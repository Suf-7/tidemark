"""Start, stop and kill the services Tidemark depends on.

Two backends run the same Postgres, Kafka and Kafka Connect: Docker Compose,
and plain processes for machines without Docker.
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import psycopg
from confluent_kafka import Consumer, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient

ROOT = Path(__file__).resolve().parents[2]
PG_DSN = os.environ.get(
    "TIDEMARK_PG", "postgresql://postgres:postgres@127.0.0.1:55432/bank"
)
KAFKA = os.environ.get("TIDEMARK_KAFKA", "127.0.0.1:29092")
CONNECT = os.environ.get("TIDEMARK_CONNECT", "http://127.0.0.1:28083")
SERVICES = ("postgres", "kafka", "connect")


def wait_for(check, what: str, timeout: float = 90) -> None:
    deadline = time.monotonic() + timeout
    error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            if check():
                return
        except Exception as exc:  # the service is still starting
            error = exc
        time.sleep(0.25)
    raise TimeoutError(f"{what} was not ready after {timeout:.0f}s: {error}")


def postgres_ready() -> bool:
    with psycopg.connect(PG_DSN, connect_timeout=2) as conn:
        return conn.execute("select 1").fetchone() == (1,)


def kafka_ready() -> bool:
    admin = AdminClient({"bootstrap.servers": KAFKA, "log_level": 0})
    return bool(admin.list_topics(timeout=2).brokers)


def request(method: str, path: str, body: dict | None = None):
    req = urllib.request.Request(
        CONNECT + path,
        method=method,
        data=None if body is None else json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=10) as response:
        raw = response.read()
        return json.loads(raw) if raw else None


def connect_ready() -> bool:
    return isinstance(request("GET", "/connectors"), list)


READY = {"postgres": postgres_ready, "kafka": kafka_ready, "connect": connect_ready}


class Stack:
    def start(self, service: str) -> None:
        raise NotImplementedError

    def kill(self, service: str) -> None:
        """Stop a service with SIGKILL, so it gets no chance to clean up."""
        raise NotImplementedError

    def destroy(self) -> None:
        raise NotImplementedError

    def up(self) -> None:
        for service in SERVICES:
            self.start(service)
        for service in SERVICES:
            wait_for(READY[service], service)

    def logs(self, service: str) -> str:
        raise NotImplementedError

    def kafka_transactions(self, *args: str) -> bool:
        """Run Kafka's own kafka-transactions.sh. Returns True if it succeeds."""
        raise NotImplementedError


class ComposeStack(Stack):
    def _run(self, *args: str, check: bool = True) -> str:
        done = subprocess.run(
            ["docker", "compose", *args], cwd=ROOT, capture_output=True, text=True
        )
        if check and done.returncode:
            raise RuntimeError(done.stderr)
        return done.stdout + done.stderr

    def start(self, service: str) -> None:
        self._run("up", "-d", "--no-deps", service)

    def kill(self, service: str) -> None:
        self._run("kill", "-s", "SIGKILL", service)

    def destroy(self) -> None:
        self._run("down", "-v", "--remove-orphans")

    def logs(self, service: str) -> str:
        return self._run("logs", "--no-color", "--tail", "3000", service, check=False)

    def kafka_transactions(self, *args: str) -> bool:
        tool = "/opt/kafka/bin/kafka-transactions.sh"
        server = ["--bootstrap-server", "localhost:9092"]
        try:
            self._run("exec", "-T", "kafka", tool, *server, *args)
        except RuntimeError:
            return False
        return True


class LocalStack(Stack):
    """Runs the services from unpacked archives. See docs/without-docker.md."""

    def __init__(self) -> None:
        self.tools = Path(os.environ.get("TIDEMARK_TOOLS", "/opt/tidemark-tools"))
        self.state = Path(os.environ.get("TIDEMARK_STATE", "/tmp/tidemark-stack"))
        self.env = {
            **os.environ,
            "JAVA_HOME": str(self.tools / "jre"),
            "PATH": f"{self.tools / 'jre/bin'}:{os.environ['PATH']}",
            "KAFKA_HEAP_OPTS": "-Xms128m -Xmx512m",
        }
        # Postgres refuses to run as root.
        self.as_user = ["runuser", "-u", "nobody", "--"] if os.geteuid() == 0 else []

    def _prepare(self) -> None:
        if (self.state / "ready").exists():
            return
        self.destroy()
        self.state.mkdir(parents=True)
        self.state.chmod(0o777)
        pg = self.tools / "pg/bin"
        data = self.state / "pgdata"
        password = self.state / "pw"
        password.write_text("postgres")
        subprocess.run(
            [*self.as_user, str(pg / "initdb"), "-D", str(data), "-U", "postgres",
             "--auth=scram-sha-256", f"--pwfile={password}", "-E", "UTF8"],
            check=True, capture_output=True, cwd="/",
        )  # fmt: skip
        with (data / "postgresql.conf").open("a") as conf:
            conf.write(
                "\nport=55432\nwal_level=logical\nlisten_addresses='127.0.0.1'\n"
                "unix_socket_directories='/tmp'\n"
            )
        (self.state / "kafka.properties").write_text(
            "process.roles=broker,controller\nnode.id=1\n"
            "controller.quorum.voters=1@127.0.0.1:29093\n"
            "listeners=PLAINTEXT://127.0.0.1:29092,CONTROLLER://127.0.0.1:29093\n"
            "advertised.listeners=PLAINTEXT://127.0.0.1:29092\n"
            "controller.listener.names=CONTROLLER\n"
            "listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT\n"
            f"log.dirs={self.state}/kafka\noffsets.topic.replication.factor=1\n"
            "transaction.state.log.replication.factor=1\n"
            "transaction.state.log.min.isr=1\n"
            "offsets.topic.num.partitions=1\n"
            "transaction.state.log.num.partitions=1\n"
            "transaction.abort.timed.out.transaction.cleanup.interval.ms=1000\n"
            "group.initial.rebalance.delay.ms=0\n"
        )
        json_converter = "org.apache.kafka.connect.json.JsonConverter"
        (self.state / "connect.properties").write_text(
            "bootstrap.servers=127.0.0.1:29092\ngroup.id=tidemark-connect\n"
            f"key.converter={json_converter}\nvalue.converter={json_converter}\n"
            "key.converter.schemas.enable=false\nvalue.converter.schemas.enable=false\n"
            "offset.storage.topic=connect-offsets\nconfig.storage.topic=connect-configs\n"
            "status.storage.topic=connect-status\noffset.storage.replication.factor=1\n"
            "config.storage.replication.factor=1\nstatus.storage.replication.factor=1\n"
            "offset.storage.partitions=1\nstatus.storage.partitions=1\n"
            "offset.flush.interval.ms=5000\nlisteners=http://127.0.0.1:28083\n"
            "exactly.once.source.support=enabled\n"
            "plugin.discovery=service_load\nsession.timeout.ms=6000\n"
            "heartbeat.interval.ms=2000\nscheduled.rebalance.max.delay.ms=0\n"
            f"plugin.path={self.tools}/plugins\n"
        )
        subprocess.run(
            [str(self.tools / "kafka/bin/kafka-storage.sh"), "format", "-t",
             "dGlkZW1hcmstY2x1c3Rlcg", "-c", str(self.state / "kafka.properties")],
            check=True, capture_output=True, env=self.env,
        )  # fmt: skip
        (self.state / "ready").touch()

    def _spawn(self, service: str, command: list[str]) -> None:
        with (self.state / f"{service}.log").open("ab") as log:
            process = subprocess.Popen(
                command, stdout=log, stderr=log, cwd="/", start_new_session=True,
                env={**self.env, "LOG_DIR": str(self.state / f"{service}-logs")},
            )  # fmt: skip
        (self.state / f"{service}.pid").write_text(str(process.pid))

    def start(self, service: str) -> None:
        self._prepare()
        kafka = self.tools / "kafka/bin"
        if service == "postgres":
            (self.state / "pgdata/postmaster.pid").unlink(missing_ok=True)
            binary = str(self.tools / "pg/bin/postgres")
            command = [*self.as_user, binary, "-D", str(self.state / "pgdata")]
        elif service == "kafka":
            command = [str(kafka / "kafka-server-start.sh"),
                       str(self.state / "kafka.properties")]  # fmt: skip
        else:
            wait_for(kafka_ready, "kafka")
            command = [str(kafka / "connect-distributed.sh"),
                       str(self.state / "connect.properties")]  # fmt: skip
        self._spawn(service, command)
        if service == "postgres":
            self._create_database()

    def _create_database(self) -> None:
        server = PG_DSN.rsplit("/", 1)[0] + "/postgres"

        def ensure() -> bool:
            with psycopg.connect(server, autocommit=True, connect_timeout=2) as conn:
                found = conn.execute("select 1 from pg_database where datname='bank'")
                if not found.fetchone():
                    conn.execute("create database bank")
            return True

        wait_for(ensure, "postgres")

    def kill(self, service: str) -> None:
        pidfile = self.state / f"{service}.pid"
        if not pidfile.exists():
            return
        pgid = int(pidfile.read_text())
        pidfile.unlink()
        # Postgres puts each backend in its own session, so find those as children.
        children = subprocess.run(
            ["ps", "-eo", "pid=,ppid="], capture_output=True, text=True
        ).stdout.split()
        parent = dict(zip(children[::2], children[1::2], strict=True))
        family = {str(pgid)}
        while more := {p for p, pp in parent.items() if pp in family} - family:
            family |= more
        for pid in family:
            try:
                os.kill(int(pid), signal.SIGKILL)
            except ProcessLookupError:
                pass
        wait_for(lambda: not any(Path(f"/proc/{p}/fd").exists() and
                                 _alive(p) for p in family), f"{service} to die")  # fmt: skip

    def destroy(self) -> None:
        for service in SERVICES:
            self.kill(service)
        shutil.rmtree(self.state, ignore_errors=True)

    def logs(self, service: str) -> str:
        path = self.state / f"{service}.log"
        return path.read_text(errors="replace")[-400000:] if path.exists() else ""

    def kafka_transactions(self, *args: str) -> bool:
        tool = str(self.tools / "kafka/bin/kafka-transactions.sh")
        env = {**self.env, "LOG_DIR": str(self.state / "tool-logs")}
        command = [tool, "--bootstrap-server", KAFKA, *args]
        return subprocess.run(command, capture_output=True, env=env).returncode == 0


def _alive(pid: str) -> bool:
    try:
        return Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0] != "Z"
    except (FileNotFoundError, ProcessLookupError):
        return False


def get_stack() -> Stack:
    backend = os.environ.get("TIDEMARK_BACKEND")
    if backend is None:
        backend = "compose" if shutil.which("docker") else "local"
    return ComposeStack() if backend == "compose" else LocalStack()


def connector_config() -> dict:
    return json.loads((ROOT / "docker/connector.json").read_text())


def deploy_connector() -> None:
    config = connector_config()
    if isinstance(get_stack(), LocalStack):
        config |= {"database.hostname": "127.0.0.1", "database.port": "55432"}

    def put() -> bool:
        request("PUT", "/connectors/bank/config", config)
        return True

    wait_for(put, "connector")


def restart_failed_tasks() -> bool:
    """Restart a failed connector task. Returns True if everything is running."""
    try:
        status = request("GET", "/connectors/bank/status")
    except (urllib.error.URLError, OSError):
        return False
    tasks = status["tasks"]
    if any(t["state"] == "FAILED" for t in [status["connector"], *tasks]):
        try:
            path = "/connectors/bank/restart?includeTasks=true&onlyFailed=true"
            request("POST", path)
        except (urllib.error.URLError, OSError):
            pass
        return False
    return bool(tasks) and all(t["state"] == "RUNNING" for t in tasks)


class Operator:
    """Does what someone on call would do. It never touches the lake.

    It restarts failed connector tasks, and it clears hanging transactions. When
    a lone broker is killed, Kafka can forget a transaction that its partitions
    still hold open. It then never times out, and nobody can read past it.
    """

    # The connector's transactions time out after 5 seconds.
    HANGING_AFTER = 15

    def __init__(self, stack: Stack):
        self.stack = stack
        self.aborted = 0
        self._stuck: dict[tuple[str, int], tuple[int, float]] = {}
        self._checked = 0.0

    def tend(self) -> None:
        restart_failed_tasks()
        now = time.monotonic()
        if now - self._checked < 2:
            return
        self._checked = now
        try:
            open_now = self._open_transactions()
        except KafkaException:
            self._stuck.clear()  # the broker is away
            return
        self._stuck = {
            p: self._stuck[p]
            if self._stuck.get(p, (None,))[0] == start
            else (start, now)
            for p, start in open_now.items()
        }
        hanging = {
            p: start
            for p, (start, since) in self._stuck.items()
            if now - since > self.HANGING_AFTER
        }

        def abort(item: tuple[tuple[str, int], int]) -> bool:
            (topic, partition), start = item
            where = ["--topic", topic, "--partition", str(partition)]
            return self.stack.kafka_transactions(
                "abort", *where, "--start-offset", str(start)
            )

        # An abort is refused if the transaction has closed by itself by now.
        with ThreadPoolExecutor(8) as pool:
            cleared = list(pool.map(abort, hanging.items()))
        if hanging:
            self.aborted += any(cleared)
            self._stuck.clear()

    def _open_transactions(self) -> dict[tuple[str, int], int]:
        """The offset at which each partition's oldest open transaction starts."""
        ends = []
        for level in ("read_committed", "read_uncommitted"):
            consumer = Consumer(
                {
                    "bootstrap.servers": KAFKA,
                    "group.id": "tidemark-operator",
                    "isolation.level": level,
                    "log_level": 0,
                }
            )
            try:
                ends.append(
                    {
                        (name, p): consumer.get_watermark_offsets(
                            TopicPartition(name, p), timeout=2
                        )[1]
                        for name, topic in consumer.list_topics(
                            timeout=2
                        ).topics.items()
                        if not name.startswith("__")
                        for p in topic.partitions
                    }
                )
            finally:
                consumer.close()
        committed, written = ends
        return {p: o for p, o in committed.items() if o < written.get(p, o)}
