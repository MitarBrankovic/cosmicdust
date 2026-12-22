# Reference

What the [README](../README.md) leaves out: how the parts work, what is guaranteed and what is not, the query API,
every setting, the metrics, embedding the agent in another program, the layout of the repository and how to work on
it.

- [How it works](#how-it-works)
- [Guarantees and limits](#guarantees-and-limits)
- [Running it](#running-it)
- [Query API](#query-api)
- [Configuration](#configuration): [agent](#agent), [server](#server), [retention](#retention)
- [Metrics](#metrics)
- [Embedding the agent](#embedding-the-agent)
- [Repository layout](#repository-layout)
- [Development](#development)

## How it works

**On the node.** Lifecycle events come from both runtimes and are merged into one state per container; after every
reconnect the state is reconciled with a listing, and an out-of-memory kill is confirmed from the kernel's counters.
Logs are read from the files the runtime writes (json-file and CRI), by one scheduler for all files, which follows
rotations and backs off on quiet files. Lines and events go to a write-ahead log together with the position reading
resumes from, and from there into Parquet files by hour, sorted and compressed with zstd, each line with its
container, its application and the container's state at that moment.

**Between them.** At intervals (10 s by default) the finished files are sent whole, in chunks, after a probe that
tells whether the receiver already has the file or a part of it, so a broken upload is continued and not started over.
A container that died with an error or was killed for memory is also reported at once, on a connection of its own. The
protocol is in [`pkg/api`](../pkg/api/proto/sync.proto); it travels over gRPC or, as an option, over NATS.

**On the control plane.** The server acknowledges a file once it is complete, checked and durable, and only then
archives and indexes it, so a slow Elasticsearch never holds files on the nodes. The archive is plain Parquet split by
application; each application has its own retention for the index and for the archive.

## Guarantees and limits

| | |
|---|---|
| The agent is killed (`kill -9`, power loss) | A line and the position its reading resumes from become durable in the same `fsync`, so reading continues exactly after the last stored line: no gap, no duplicate. |
| The server or the link is away | Finished files wait on the node, within the quota. When the connection is back the backlog goes at once, and an upload that broke off continues where it stopped. |
| A file is sent twice | The server knows a file by node, table, partition, name, size and CRC-32C and stores it once; it answers `duplicate` to the second copy, also after its own restart. |
| A line is indexed twice | A document's id is derived from where the line starts in its log file, and documents are created, not overwritten: Elasticsearch keeps one copy. |
| The node's disk fills | Synced files go first. Then, by `-when-full`, either the oldest unsynced logs are dropped and a `logs_dropped` event records how many and from when (`evict`), or reading stops until there is room (`block`). Lifecycle events are never dropped. |
| Elasticsearch is away | Nothing reaches the nodes: files are acknowledged and archived as before, and the indexer catches up from the archive. |

What it does not do:

- Lines the runtime rotated away while the agent was stopped are gone. The agent counts them, and
  `cosmicdust_agent_tail_retention_seconds` says how long the shortest log on the node is kept.
- Only json-file and CRI log files are read. Containers with another log driver are counted and left unread.
- The immediate report of a failed container is a shortcut. While the server is away the reports wait on the node, at
  most 256 of them and each for at most ten minutes; the event itself always arrives with the events table.
- There is no encryption or authentication on the nodes' connections yet.
- Over NATS, one server instance per NATS server.
- If a data stream rolls over between two attempts to index the same file, that file's documents are indexed twice.
  It takes a crash of the server in that window.

## Running it

The commands to start the server and the agent are in the [README](../README.md#quick-start). Beyond them:

- **containerd's socket is root-only.** Without root, `-containerd=false` follows Docker alone.
- **The agent in a container** mounts the runtimes' log directories and sockets read-only and runs in the host's
  cgroup namespace, where the kernel's out-of-memory counters of the other containers are
  ([`deploy/agent/docker-compose.yml`](../deploy/agent/docker-compose.yml)).
- **Kibana** (<http://localhost:5601> with the compose file of the server) shows what arrives once it has data views
  for `cosmicdust-logs-*`, `cosmicdust-events-*` and `cosmicdust-urgent`, with `@timestamp` as the time field.
- **A line that is a JSON object** - what a program writes when it logs in JSON, in a container or in a plain file -
  is searchable by its keys as well: `fields.level: error`, `fields.req.path: "/a"`. The line stays the `message` as
  it was; its keys go to one `flattened` field, so no program can add fields to the mapping. A line Elasticsearch
  would refuse as fields (a key twice in an object, nested more than 20 deep) and one over 64 KiB are a message only;
  a value over 4,096 characters is kept but not searchable. Streams made before the field existed get it when the
  server starts.
- **NATS instead of gRPC:** start the server's compose file with `NATS_ADDRESS=nats:4222` and `--profile nats`, and
  give the agent `-sync-url nats://<server>:4222`.
- **The files on the node** are under `<data-dir>/store/{logs,events}/dt=…/hour=…/` and readable with anything that
  reads Parquet:

  ```sh
  duckdb -c "SELECT app, state, count(*) FROM read_parquet('/var/lib/cosmicdust/store/logs/*/*/*.parquet', hive_partitioning=true) GROUP BY ALL"
  ```

- **The archive on the server** is Parquet with Hive partitions, `archive/<table>/app=<app>/dt=<day>/hour=<hour>/`:

  ```sh
  duckdb -c "SELECT app, count(*) FROM read_parquet('data/archive/logs/*/*/*/*.parquet', hive_partitioning=true) GROUP BY app"
  ```

## Query API

Other services read what the nodes sent through the server's query API, the gRPC service `cosmicdust.v1.Query`
([`pkg/api/proto/query.proto`](../pkg/api/proto/query.proto)), on the address the nodes send to:

| Call | Returns |
|---|---|
| `ListNodes` | the nodes that sent logs or events in a period, with their counts and the first and the last time |
| `ListContainers` | the containers seen on a node in a period, the most recently active first |
| `GetLogs` | log lines of a node, oldest first; filters: application, container (ID or name), stream, words of the line |
| `GetEvents` | lifecycle events of a node, oldest first; filters: container, kind (`start`, `exit`, `oom`, ...) |

`GetLogs` and `GetEvents` answer a page at a time (100 rows by default, at most 1,000). A full page comes with a
`next_page_token`; sent back as `page_token`, it continues after the last row, without skipping or repeating one.

The server answers gRPC reflection, so `grpcurl` needs no proto files:

```sh
grpcurl -plaintext localhost:50051 cosmicdust.v1.Query/ListNodes
grpcurl -plaintext -d '{"node": "<node>"}' localhost:50051 cosmicdust.v1.Query/ListContainers
grpcurl -plaintext -d '{"node": "<node>", "container": "web", "contains": "error", "page_size": 50}' \
    localhost:50051 cosmicdust.v1.Query/GetLogs
grpcurl -plaintext -d '{"node": "<node>", "kind": "exit"}' localhost:50051 cosmicdust.v1.Query/GetEvents
```

The API answers from the search index: it needs Elasticsearch, and it reaches as far back as each application's search
retention. What is older is in the archive, as Parquet.

## Configuration

### Agent

Every flag can also be set through the environment, as `COSMICDUST_` and the flag's name in upper case with
underscores: `-data-dir` is `COSMICDUST_DATA_DIR`. A flag on the command line wins over the environment.

| Flag | Default | |
|---|---|---|
| `-node` | from `<data-dir>/node-id` | node identity stored with every row; made on first start |
| `-data-dir` | `/var/lib/cosmicdust` | node identity, container state, WAL, local store |
| `-listen` | `:9101` | `/metrics`, `/healthz` |
| `-pprof` | `false` | `/debug/pprof/` on the same address |
| `-memory-limit` | `64MiB` | soft limit for the Go runtime; `GOMEMLIMIT`, if set, wins |
| `-shutdown-timeout` | `30s` | longest a clean stop may take |
| `-log-level`, `-log-format` | `info`, `text` | `debug` logs every lifecycle event |
| `-docker`, `-docker-host` | `true`, from `DOCKER_HOST` | follow dockerd |
| `-docker-reconcile` | `0` | periodic listing through Docker (costly: ~10 ms of CPU per container in each daemon) |
| `-containerd`, `-containerd-address` | `true`, `/run/containerd/containerd.sock` | follow containerd |
| `-containerd-namespaces` | `moby,default` | Docker's and nerdctl's |
| `-containerd-reconcile` | `5m` | periodic listing through containerd |
| `-app-labels` | none | label keys naming the application; else the Compose service, else the image |
| `-files` | none | plain log files to follow, comma separated: absolute paths with `*`, `?`, `[...]`, each with `=<app>` or the file's name as application, e.g. `/var/log/vm/*.log=edge` |
| `-files-every` | `10s` | look for files that came or went this often |
| `-cgroup-root` | `/sys/fs/cgroup` | where the kernel's out-of-memory counters are watched and read |
| `-snapshot-every` | `10s` | how often the container state is written when it changed |
| `-poll`, `-poll-max` | `250ms`, `5s` | check a file with recent data / a quiet one this often |
| `-read-buf` | `16KiB` | the read buffer, shared by every followed file |
| `-max-line`, `-max-message` | `1MiB`, `256KiB` | longer physical lines are skipped, longer messages cut |
| `-skip-exited` | `false` | leave what containers not running when first seen left unread |
| `-wal-segment-bytes`, `-wal-segment-age` | `8MiB`, `5s` | seal a WAL segment at this size or age |
| `-convert-every`, `-compact-every` | `10s`, `30s` | turn sealed segments into Parquet; merge the small files that pile up unsynced, a few at a time |
| `-convert-bytes` | `32MiB` | log text one conversion takes; a backlog goes in pieces this size |
| `-sort-bytes` | `4MiB` | log text sorted at a time while converting |
| `-parquet-page-bytes` | `1MiB` | Parquet page size; a file being written keeps a buffer this size per column |
| `-disk-reserve` | `64MiB` | keep free on the store's disk, besides room to convert the WAL |
| `-store-quota` | `2GiB` | most the store may hold, WAL included |
| `-when-full` | `evict` | out of room: drop the oldest unsynced logs (each a `logs_dropped` event), or `block` reading |
| `-sync-url` | none | the server: `grpc://host:port` or `nats://host:4222`; without it nothing is sent |
| `-sync-every` | `10s` | send the finished files this often |
| `-sync-chunk-bytes`, `-sync-window` | `256KiB`, `32` | chunk size; NATS chunks in flight |
| `-sync-ack-timeout` | `30s` | NATS: the longest wait for the next ack |
| `-sync-rate` | `0` | cap on file bytes per second; urgent events are never held back |
| `-sync-urgent` | `separate` | urgent events on their own connection, `shared` with the files, or `off` |

### Plain files

Logs that are not a container's - a program outside any runtime, the console of a virtual machine or a unikernel,
an extractor that writes what it gathered as lines - are followed with `-files`. Every file a pattern matches is kept
as a container of runtime `file` that runs while the file exists: named by its path, with an ID from the path, and
with the pattern's application or the file's name without its extension. It needs no Docker or containerd:

```sh
cosmicdust-agent -docker=false -containerd=false -files '/var/log/vm/*.log=edge' -sync-url grpc://<server>:50051
```

Every line is one message, as written (a JSON line stays a line), with the time it was read. A file is read the way
a container's log is: across rotations by renaming (`name.1`, `name.2`, ...), after a truncation in place, and from
where it stopped after a restart, each line stored once. Names a rotation gives (`name.1`, `name.2.gz`,
`name.20261218-093000`) are read as part of their file, not as logs of their own; compressed ones are not read.
A file that appears is found within `-files-every`, one that goes is read to its end. Lines written to a file
truncated while the agent was not running may be read again or missed: truncation in place leaves no trace of
where the agent was.

### Server

The server is configured from the environment.

| Variable | Default | |
|---|---|---|
| `GRPC_ADDRESS` | `:50051` | gRPC listen address; empty: no gRPC |
| `NATS_ADDRESS` | | NATS server, `nats:4222` or a URL; empty: no NATS |
| `SUBJECT_PREFIX` | `cosmicdust` | the nodes' NATS subjects: `<prefix>.files.<node>`, `<prefix>.urgent.<node>` |
| `HTTP_ADDRESS` | `:8080` | `/metrics` and `/healthz` |
| `DATA_DIR` | `data` | `inbox/`, `archive/`, `quarantine/`, `state/` (ledger, urgent spool) |
| `ES_ADDRESS` | | Elasticsearch, e.g. `http://elasticsearch:9200`; empty: archive only |
| `ES_USERNAME`, `ES_PASSWORD` / `ES_API_KEY` | | credentials, if Elasticsearch asks for them |
| `ES_INDEX_PREFIX` | `cosmicdust` | the data streams' prefix |
| `ES_REPLICAS` | cluster default | replicas of the data streams' indices (0 on a single node) |
| `RETENTION_FILE` | built-in | retention per application, see below |
| `PARTIAL_IDLE` | `10m` | drop an upload nobody continued for this long |
| `CLEANUP_EVERY` | `1h` | how often the archive is swept for expired hours |
| `DEDUP_WINDOW` | `7d` | how long a received file is remembered, to recognise it when a node sends it again |
| `COMPACT_AFTER`, `COMPACT_EVERY` | `2h`, `10m` | merge an application's hour of the archive into one file once it ended this long ago and is all indexed; look this often (`0`: never) |
| `MAX_UPLOADS` | `64` | uploads in progress at once; more are answered busy (`0`: no limit) |
| `MAX_BACKLOG` | `1GiB` | bytes waiting for the archive and the index; at it new uploads are answered busy, under three quarters of it they are taken again (`0`: no limit) |
| `MIN_FREE_DISK` | `1GiB` | free space the data directory keeps; under it new uploads and urgent events are answered busy (`0`: no limit) |
| `BUSY_RETRY` | `5s` | how long a node answered busy is asked to wait |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn` or `error` |

A received file that is not a Parquet file of its table goes to `quarantine/` instead of holding up the files behind
it.

### Backpressure

When the server has more to do than it allows, it answers a new upload busy, with the time to come back
(`BUSY_RETRY`), instead of taking it. The node keeps the file and offers it again after that time, plus up to half
again so that nodes refused together do not return together; meanwhile its files wait in its store, within
`-store-quota` and under `-when-full`. Uploads already under way finish, and a file the server already has is still
answered as a duplicate. Urgent events are refused only when the disk is nearly full. A node that does not know the
answer sees a refusal and sends the file again at its next round.

Without `MAX_BACKLOG` the archive absorbs what the index cannot take yet, until `MIN_FREE_DISK`; with it the wait moves
to the nodes, which then drop or hold their own data as `-when-full` says.

### Retention

Each application has two periods per table: `search`, how long Elasticsearch keeps its rows, and `archive`, how long
the archive does. Without a file it is 7 and 30 days for logs, 30 and 90 for events.
[`deploy/server/retention.example.yaml`](../deploy/server/retention.example.yaml) shows the file `RETENTION_FILE`
names: a default, and what each application sets differently. The application of a line is what the node puts in its
`app` column: a container label named with `-app-labels`, else the Compose service, else the image.

## Metrics

The agent's own metrics are `cosmicdust_agent_*`, on `/metrics` of `-listen`.

The server's are `cosmicdust_server_*`, on `/metrics` of `HTTP_ADDRESS`: what arrived, what waits for the archive and
the index (`cosmicdust_server_archive_backlog_files`, `cosmicdust_server_index_backlog_files`), documents by outcome,
`cosmicdust_server_elasticsearch_up`, and the backpressure: `cosmicdust_server_busy`,
`cosmicdust_server_backlog_bytes`, `cosmicdust_server_disk_free_bytes` and `cosmicdust_server_uploads_busy_total` by
reason. On a node, `cosmicdust_agent_sync_files_total{result="busy"}` counts the busy answers.

## Embedding the agent

A program that already runs on every node can run the node side itself, with package `node`; `cosmicdust-agent` is
that package plus flags.

```go
n, err := node.New(node.Options{
	DataDir:    "/var/lib/cosmicdust",
	Docker:     &node.DockerOptions{},
	Containerd: &node.ContainerdOptions{},
	CgroupRoot: "/sys/fs/cgroup",
	Sync:       &node.SyncOptions{URL: "grpc://control-plane:50051"},
	Registerer: registry, // the cosmicdust_agent_* metrics, served by the program's own endpoint
})
if err != nil {
	return err
}
return n.Run(ctx) // until ctx ends; then every part stops in order
```

`SyncOptions.Transport` takes any `cosmicdust.Transport` instead of a URL, such as one over a connection the program
already holds. Zero option values take the agent's defaults; negative ones turn a feature off. The memory limit is
the process's, so the program sets it (`debug.SetMemoryLimit` or `GOMEMLIMIT`).

## Repository layout

```
cmd/agent/                    the agent: flags into node options, HTTP endpoint, memory limit, signals
cmd/server/                   the server: receives the nodes' files, archives, indexes, deletes by retention
cmd/walcat/                   prints what a WAL directory holds, as JSON Lines
pkg/cosmicdust/               public API: data model, interfaces, the component runner
pkg/node/                     public API: the node side assembled from options, for the agent and for embedding
pkg/api/                      the protocols, proto/ and generated code: sync (node to server) and query (reading)
internal/runtime/docker/      event source for dockerd: events, list and inspect
internal/runtime/containerd/  event source for containerd: events, list, describe
internal/lifecycle/           container state: views per runtime, merge, reconciliation, history, snapshot, OOM
internal/tail/                log files: json-file and CRI decoding, rotation, positions, one scheduler for all files
internal/store/wal/           write-ahead log: binary s2 blocks with resume positions, segments, recovery
internal/store/               Parquet by hour, manifests, one commit point, compaction, reserve and quota
internal/syncer/              the sync engine (rounds, claims, backoff) and the urgent channel
internal/transport/           gRPC and NATS transports: probe, chunks, continuing a broken upload, rate limit
internal/server/              the server's parts: configs, ledger, receiver, urgent spool, archive, Elasticsearch
                              client, indexer, retention, query API, servers, metrics, startup
internal/servertest/          a minimal receiving side of the protocol, for tests
internal/{metrics,nodeid,fsutil,retry}/   self-metrics endpoint, node identity, atomic writes, reconnect backoff
deploy/agent/, deploy/server/ Dockerfiles and compose files
experiments/                  the system on one machine, with several nodes, run N times: statistics and charts
docs/                         this reference
```

## Development

```sh
make test             # go vet and the unit tests under the race detector
make lint             # gofmt, staticcheck, golangci-lint
make integration      # lifecycle and tailer scenarios against the node's dockerd and containerd (sudo)
ES_ADDRESS=http://localhost:9200 make integration-es   # the indexer and the query API against Elasticsearch
make build            # bin/cosmicdust-{agent,server}-{amd64,arm64}
make proto            # regenerate pkg/api from pkg/api/proto
make experiments N=5   # every scenario of experiments/ five times, then statistics and charts
```

The crash tests kill the process that reads and stores with `SIGKILL` again and again while the log keeps growing,
and then compare what was written with what was stored, line by line. The NATS tests start a `nats-server` from
`PATH` and are skipped without one.

The experiments have a description of their own: [`experiments/README.md`](../experiments/README.md).
