# cosmicdust

Log collection for containers on edge nodes.

An **agent** on every node follows Docker and containerd, collects the logs of the containers and the events of their
lifecycle, and plain log files if asked to, and keeps them on the node's disk until the control plane has
acknowledged them. A **server** on the
control plane receives them, archives them by application, indexes them in Elasticsearch, deletes them after each
application's retention, and answers queries for them.

```
 node                                                             control plane

 dockerd, containerd ──events──▶ lifecycle ──┐
                                             ├─▶ WAL ─▶ Parquet ─▶ sync ══ gRPC ══▶ receiver ─▶ inbox + ledger ─▶ ack
 container log files ────────────▶ tailer ───┘         by hour                         │
                                                                                       ▼
                                                                         archive, split by application (Parquet)
                                                                                       │
                                                                                       ▼
                                                                         Elasticsearch, a data stream per application
```

It is built for nodes with little CPU and memory to spare, on links that are slow or go away, with disks that fill:

- what a container wrote survives a crash of the agent, of the node or of the server, and a link that is down for
  hours;
- every line is stored and indexed once, however many times it had to be sent;
- the agent's cost is bounded: one process, a soft memory limit, a disk quota, a rate limit for the link;
- a server with more to do than it allows answers busy, and the nodes keep their data until it asks for more;
- when the disk does fill, the agent records what it dropped instead of stopping.

## Quick start

It takes Docker with Compose; building the agent's binary also takes Go and `make`.

**1. The control plane** on one machine: the server, Elasticsearch and Kibana.

```sh
docker compose -f deploy/server/docker-compose.yml up -d --build
```

**2. The agent** on a node, next to the containers it follows. `127.0.0.1` is a server on the same machine.

```sh
make build
sudo bin/cosmicdust-agent-amd64 -data-dir /var/lib/cosmicdust -sync-url grpc://127.0.0.1:50051
```

or in a container:

```sh
COSMICDUST_SYNC_URL=grpc://<server>:50051 docker compose -f deploy/agent/docker-compose.yml up -d --build
```

**3. Read what arrived**, with [grpcurl](https://github.com/fullstorydev/grpcurl). `ListNodes` shows the identity each
node gave itself; the other calls take it as `<node>`.

```sh
grpcurl -plaintext localhost:50051 cosmicdust.v1.Query/ListNodes
grpcurl -plaintext -d '{"node": "<node>"}' localhost:50051 cosmicdust.v1.Query/ListContainers
grpcurl -plaintext -d '{"node": "<node>", "contains": "error"}' localhost:50051 cosmicdust.v1.Query/GetLogs
grpcurl -plaintext -d '{"node": "<node>", "kind": "exit"}' localhost:50051 cosmicdust.v1.Query/GetEvents
```

Kibana is on <http://localhost:5601>; the data views it needs are in the [reference](docs/reference.md#running-it).

**Stop** the control plane; `-v` also deletes what it stored.

```sh
docker compose -f deploy/server/docker-compose.yml down
```

## The settings to know first

The agent takes flags, or the same names in the environment: `-data-dir` is `COSMICDUST_DATA_DIR`.

| Flag | Default | |
|---|---|---|
| `-sync-url` | none | the server, `grpc://host:port`; without it nothing is sent |
| `-data-dir` | `/var/lib/cosmicdust` | the node's identity, the write-ahead log and the stored files |
| `-app-labels` | none | container labels that name the application; else the Compose service, else the image |
| `-files` | none | plain log files to follow as well, e.g. `/var/log/vm/*.log=edge`: [plain files](docs/reference.md#plain-files) |
| `-sync-every` | `10s` | how often the finished files are sent |
| `-store-quota` | `2GiB` | the most the agent keeps on the disk |
| `-when-full` | `evict` | out of room: drop the oldest unsynced logs and record it, or `block` reading |
| `-memory-limit` | `64MiB` | soft memory limit of the process |

The server is configured from the environment.

| Variable | Default | |
|---|---|---|
| `GRPC_ADDRESS` | `:50051` | where the nodes send and queries are answered |
| `ES_ADDRESS` | | Elasticsearch; empty: archive only, no search and no query API |
| `DATA_DIR` | `data` | what was received, the archive and the server's state |
| `RETENTION_FILE` | built-in | how long each application's logs are kept: [`retention.example.yaml`](deploy/server/retention.example.yaml) |

Every setting: [docs/reference.md](docs/reference.md#configuration).

## Development

```sh
make test              # go vet and the unit tests, under the race detector
make lint              # gofmt, staticcheck, golangci-lint
make integration       # against the node's dockerd and containerd (sudo)
make build             # bin/cosmicdust-{agent,server}-{amd64,arm64}
make experiments N=5   # the whole system on one machine with several nodes, five times
```

## More

- [docs/reference.md](docs/reference.md): how the parts work, what is guaranteed and what is not, the query API, every
  setting, the metrics, embedding the agent in another program, the layout of the repository.
- [experiments/README.md](experiments/README.md): the experiments, what they measure and how to run them.
- [pkg/api/proto](pkg/api/proto): the two protocols, from a node to the server and the query API.

## License

[MIT](LICENSE)
