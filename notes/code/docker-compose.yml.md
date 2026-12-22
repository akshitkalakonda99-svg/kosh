# `docker-compose.yml`

Describes the 9-node cluster (plus helpers). YAML: indentation shows nesting, `-` or `[...]` make lists, `#` starts a comment.

## Lines 1–8

```yaml
# A whole Kosh cluster on one machine: 2 shards x 3 replicas, plus 3
# coordinator replicas. Every node is its own container with its own volume.
#
#   docker compose up -d --build --wait
#   docker compose run --rm cli status
#
# Plain-text gRPC and no authentication: for local use only.

```

Header comment: how to run it, and the warning that there is no security.

## Lines 9–17

```yaml
x-node: &node
  image: kosh:local
  pull_policy: never # built locally by the "image" service
  restart: unless-stopped
  healthcheck:
    test: ["CMD", "wget", "-qO-", "http://127.0.0.1:9000/readyz"]
    interval: 2s
    timeout: 2s
    retries: 30
```

`x-node` is a reusable block, named `node` with `&node`: every node uses the locally built image, never pulls it from a registry, restarts after a crash, and is "healthy" when `/readyz` on port 9000 answers (checked every 2 s, up to 30 times).

## Lines 18–29

```yaml

services:
  # Builds the image that every other service reuses.
  image:
    build:
      context: .
      args:
        GO_IMAGE: ${GO_IMAGE:-golang:1.26-alpine}
        RUN_IMAGE: ${RUN_IMAGE:-alpine:3.22}
    image: kosh:local
    command: ["true"]

```

`services:` starts the list. `image` is a helper that only builds the image (`context: .` = this folder) and then exits by running `true`. `${VAR:-default}` uses an environment variable if set.

## Lines 30–50

```yaml
  s0n0:
    <<: *node
    depends_on: {image: {condition: service_completed_successfully}}
    command: [shardd, -id, n0, -dir, /data, -http-bind, ":9000",
      -raft-peers, "n0=s0n0:7000,n1=s0n1:7000,n2=s0n2:7000"]
    volumes: ["s0n0:/data"]

  s0n1:
    <<: *node
    depends_on: {image: {condition: service_completed_successfully}}
    command: [shardd, -id, n1, -dir, /data, -http-bind, ":9000",
      -raft-peers, "n0=s0n0:7000,n1=s0n1:7000,n2=s0n2:7000"]
    volumes: ["s0n1:/data"]

  s0n2:
    <<: *node
    depends_on: {image: {condition: service_completed_successfully}}
    command: [shardd, -id, n2, -dir, /data, -http-bind, ":9000",
      -raft-peers, "n0=s0n0:7000,n1=s0n1:7000,n2=s0n2:7000"]
    volumes: ["s0n2:/data"]

```

Shard 0's three replicas. `<<: *node` merges the shared block in. `depends_on ... service_completed_successfully` waits for the build. Each runs `shardd` with its Raft id and the list of all three peers. Raft uses port 7000 and gRPC 8000 (the programs' defaults). Each has its own named volume on `/data`, so it keeps its data across restarts. Container names work as host names.

## Lines 51–71

```yaml
  s1n0:
    <<: *node
    depends_on: {image: {condition: service_completed_successfully}}
    command: [shardd, -id, n0, -dir, /data, -http-bind, ":9000",
      -raft-peers, "n0=s1n0:7000,n1=s1n1:7000,n2=s1n2:7000"]
    volumes: ["s1n0:/data"]

  s1n1:
    <<: *node
    depends_on: {image: {condition: service_completed_successfully}}
    command: [shardd, -id, n1, -dir, /data, -http-bind, ":9000",
      -raft-peers, "n0=s1n0:7000,n1=s1n1:7000,n2=s1n2:7000"]
    volumes: ["s1n1:/data"]

  s1n2:
    <<: *node
    depends_on: {image: {condition: service_completed_successfully}}
    command: [shardd, -id, n2, -dir, /data, -http-bind, ":9000",
      -raft-peers, "n0=s1n0:7000,n1=s1n1:7000,n2=s1n2:7000"]
    volumes: ["s1n2:/data"]

```

Shard 1's three replicas: the same, with their own peer list. The ids `n0..n2` repeat because each shard is a separate Raft group.

## Lines 72–101

```yaml
  c0:
    <<: *node
    depends_on: {image: {condition: service_completed_successfully}}
    command: [coordd, -id, n0, -dir, /data, -http-bind, ":9000",
      -raft-peers, "n0=c0:7100,n1=c1:7100,n2=c2:7100",
      -shard, "n0=s0n0:8000,n1=s0n1:8000,n2=s0n2:8000",
      -shard, "n0=s1n0:8000,n1=s1n1:8000,n2=s1n2:8000"]
    ports: ["127.0.0.1:8100:8100", "127.0.0.1:9100:9000"]
    volumes: ["c0:/data"]

  c1:
    <<: *node
    depends_on: {image: {condition: service_completed_successfully}}
    command: [coordd, -id, n1, -dir, /data, -http-bind, ":9000",
      -raft-peers, "n0=c0:7100,n1=c1:7100,n2=c2:7100",
      -shard, "n0=s0n0:8000,n1=s0n1:8000,n2=s0n2:8000",
      -shard, "n0=s1n0:8000,n1=s1n1:8000,n2=s1n2:8000"]
    ports: ["127.0.0.1:8101:8100", "127.0.0.1:9101:9000"]
    volumes: ["c1:/data"]

  c2:
    <<: *node
    depends_on: {image: {condition: service_completed_successfully}}
    command: [coordd, -id, n2, -dir, /data, -http-bind, ":9000",
      -raft-peers, "n0=c0:7100,n1=c1:7100,n2=c2:7100",
      -shard, "n0=s0n0:8000,n1=s0n1:8000,n2=s0n2:8000",
      -shard, "n0=s1n0:8000,n1=s1n1:8000,n2=s1n2:8000"]
    ports: ["127.0.0.1:8102:8100", "127.0.0.1:9102:9000"]
    volumes: ["c2:/data"]

```

The three coordinators, `c0..c2` (container names), whose Raft ids are `n0..n2`. `-shard` is given once per shard, **in order**: the first is shard 0. That order matters because hash routing refers to shards by number. Ports: gRPC 8100-8102 and HTTP 9100-9102, bound to `127.0.0.1` so only your own machine can reach them.

## Lines 102–108

```yaml
  cli:
    image: kosh:local
    pull_policy: never
    profiles: [tools]
    depends_on: {image: {condition: service_completed_successfully}}
    entrypoint: [kosh, -coord, "n0=c0:8100,n1=c1:8100,n2=c2:8100"]

```

`cli` runs the `kosh` client inside the network. `profiles: [tools]` keeps it from starting with `up`; you call it with `docker compose run`.

## Lines 109–118

```yaml
volumes:
  s0n0:
  s0n1:
  s0n2:
  s1n0:
  s1n1:
  s1n2:
  c0:
  c1:
  c2:
```

The named volumes, one per node. `docker compose down -v` deletes them.
