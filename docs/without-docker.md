# Running without Docker

On Linux or WSL, the chaos test can run Postgres, Kafka and Kafka Connect as plain processes. It uses this path when `docker` is not installed, or when `TIDEMARK_BACKEND=local`.

Unpack these into one folder, `/opt/tidemark-tools` unless `TIDEMARK_TOOLS` says otherwise:

| Folder | Contents |
|---|---|
| `jre` | [Eclipse Temurin](https://adoptium.net) JRE 21 |
| `kafka` | [Apache Kafka](https://kafka.apache.org/downloads) 4.4 |
| `plugins` | The [Debezium Postgres connector](https://debezium.io/releases/) 3.8 plugin archive |
| `pg` | Postgres 18, for example the [embedded binaries](https://github.com/zonkyio/embedded-postgres-binaries) |

Data goes in `/tmp/tidemark-stack`, or the folder in `TIDEMARK_STATE`. It is deleted at the start and end of every run.
