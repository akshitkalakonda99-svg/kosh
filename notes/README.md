# Kosh notes

Explanations of every file, from zero, plus interview preparation.

## Read in this order

1. [00-go-and-concepts.md](00-go-and-concepts.md): the Go syntax and the distributed-systems ideas used.
2. [../DESIGN.md](../DESIGN.md): the whole system on one page.
3. The code notes below, in order.
4. [interview-qa.md](interview-qa.md): answer each question aloud **before** reading the answer.

Each note in `code/` shows the source in blocks, with an explanation under each
block. Together the blocks cover every line. Explanations are per block, not a
sentence per line. The line numbers match the code at the time of writing; if
you change the code, the notes do not update themselves.

## Code notes, in learning order

**The ledger (start here)**
- [ledger.go](code/internal/ledger/ledger.go.md) · [twopc.go](code/internal/ledger/twopc.go.md) · [tests](code/internal/ledger/ledger_test.go.md)

**Sharding and two-phase commit**
- [router.go](code/internal/shard/router.go.md) · [local.go](code/internal/shard/local.go.md) · [coordinator.go](code/internal/shard/coordinator.go.md) · [declog.go](code/internal/shard/declog.go.md)
- Tests: [shard_test.go](code/internal/shard/shard_test.go.md) · [declog_test.go](code/internal/shard/declog_test.go.md)

**Raft**
- [fsm.go](code/internal/raftshard/fsm.go.md) · [group.go](code/internal/raftshard/group.go.md) · [group_test.go](code/internal/raftshard/group_test.go.md)
- [replica.go](code/internal/replica/replica.go.md) · [flags.go](code/internal/replica/flags.go.md) · [transport.go](code/internal/replica/transport.go.md)
- [coordlog.go](code/internal/coordlog/coordlog.go.md) · [coordlog_test.go](code/internal/coordlog/coordlog_test.go.md)

**Network layer**
- [export.go](code/internal/raftshard/export.go.md) · [json.go](code/internal/raftshard/json.go.md) · [rpc.go](code/internal/rpc/rpc.go.md) · [shard.go](code/internal/rpc/shard.go.md) · [coord.go](code/internal/rpc/coord.go.md)
- [validate.go](code/internal/rpc/validate.go.md) · [validate_test.go](code/internal/rpc/validate_test.go.md) · [rpc_test.go](code/internal/rpc/rpc_test.go.md)
- [obs.go](code/internal/obs/obs.go.md) · [obs_test.go](code/internal/obs/obs_test.go.md)

**Programs**
- [shardd](code/cmd/shardd/main.go.md) · [coordd](code/cmd/coordd/main.go.md)
- [kosh](code/cmd/kosh/main.go.md) · [its test](code/cmd/kosh/main_test.go.md)
- [koshbench](code/cmd/koshbench/main.go.md) · [its test](code/cmd/koshbench/main_test.go.md)

**End-to-end tests**
- [harness](code/e2e/harness_test.go.md) · [recovery](code/e2e/recovery_test.go.md) · [CLI](code/e2e/cli_test.go.md) · [load tool](code/e2e/bench_test.go.md)

**Build, deploy, docs**
- [go.mod](code/go.mod.md) · [go.sum](code/go.sum.md) · [Makefile](code/Makefile.md) · [Dockerfile](code/Dockerfile.md) · [Compose](code/docker-compose.yml.md)
- [demo.sh](code/scripts/demo.sh.md) · [CI](code/.github/workflows/ci.yml.md) · [.gitignore](code/.gitignore.md) · [.dockerignore](code/.dockerignore.md)
- [README](code/README.md.md) · [DESIGN](code/DESIGN.md.md)

**Day 1 (older, separate from the cluster)**
- [basics.go](code/examples/basics/main.go.md) · [hello.proto](code/proto/hello/v1/hello.proto.md) · [ledger.proto](code/proto/ledger/v1/ledger.proto.md)
- [server](code/internal/server/server.go.md) · [its test](code/internal/server/server_test.go.md) · [ledgerd](code/cmd/ledgerd/main.go.md)
- [hello server](code/cmd/server/main.go.md) · [its test](code/cmd/server/main_test.go.md) · [hello client](code/cmd/client/main.go.md)
- Generated code (do not study line by line): `code/gen/` and `code/internal/pb/`
