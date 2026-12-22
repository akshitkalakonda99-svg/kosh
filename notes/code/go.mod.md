# `go.mod`

The module file: the project's name, the Go version and the libraries it depends on.

## Lines 1–4

```go-mod
module github.com/akshitkalakonda99-svg/kosh

go 1.26.0

```

`module` is the import path prefix: `internal/ledger` is imported as `github.com/akshitkalakonda99-svg/kosh/internal/ledger`. `go 1.26.0` is the minimum Go version.

## Lines 5–12

```go-mod
require (
	github.com/hashicorp/go-hclog v1.6.3
	github.com/hashicorp/raft v1.8.0
	github.com/hashicorp/raft-boltdb/v2 v2.4.2
	google.golang.org/grpc v1.86.0
	google.golang.org/protobuf v1.36.12
)

```

The **direct** dependencies, which the code imports: `go-hclog` (the logger Raft uses), `raft` (HashiCorp's Raft consensus library), `raft-boltdb` (stores the Raft log in a BoltDB file), `grpc` (remote calls) and `protobuf`. `vX.Y.Z` is the exact version.

## Lines 13–27

```go-mod
require (
	github.com/boltdb/bolt v1.3.1 // indirect
	github.com/fatih/color v1.19.0 // indirect
	github.com/hashicorp/go-immutable-radix v1.3.1 // indirect
	github.com/hashicorp/go-metrics v0.7.0 // indirect
	github.com/hashicorp/go-msgpack/v2 v2.1.5 // indirect
	github.com/hashicorp/golang-lru v1.0.2 // indirect
	github.com/mattn/go-colorable v0.1.15 // indirect
	github.com/mattn/go-isatty v0.0.24 // indirect
	go.etcd.io/bbolt v1.4.1 // indirect
	golang.org/x/net v0.60.0 // indirect
	golang.org/x/sys v0.48.0 // indirect
	golang.org/x/text v0.42.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260921155816-b14227669459 // indirect
)
```

**Indirect** dependencies: needed by the libraries above, not imported by this code. A version like `v0.0.0-2026...-b14227669459` is a "pseudo-version": a specific commit with no release tag.
