# `Makefile`

Short names for common commands: `make test` runs the lines under `test:`. Command lines must start with a tab.

## Lines 1–2

```makefile
.PHONY: proto test test-short build server client ledgerd up down demo bench
# Regenerate Go code from the .proto file (needs protoc, protoc-gen-go, protoc-gen-go-grpc)
```

`.PHONY` says these names are commands, not files to build. Then a comment.

## Lines 3–9

```makefile
proto:
	protoc --go_out=. --go_opt=module=github.com/akshitkalakonda99-svg/kosh \
	  --go-grpc_out=. --go-grpc_opt=module=github.com/akshitkalakonda99-svg/kosh \
	  proto/hello/v1/hello.proto
	protoc --go_out=gen --go_opt=paths=source_relative \
	  --go-grpc_out=gen --go-grpc_opt=paths=source_relative \
	  -I proto proto/ledger/v1/ledger.proto
```

`proto`: regenerate Go code from the two `.proto` files with `protoc` and its Go plugins. A trailing `\` continues the command onto the next line. The two files use different output options.

## Lines 10–22

```makefile
test:
	go test -race ./...
# Skips the tests that start real processes.
test-short:
	go test -race -short ./...
build:
	go build -o bin/ ./cmd/...
server:
	go run ./cmd/server
client:
	go run ./cmd/client Akshit
ledgerd:
	go run ./cmd/ledgerd
```

`test` (with the race detector), `test-short` (skips tests that start processes), `build` (all programs into `bin/`), and `go run` shortcuts for the Day 1 programs.

## Lines 23–31

```makefile
up:
	docker compose up -d --build --wait
down:
	docker compose down -v
demo:
	./scripts/demo.sh
# Needs a running cluster (make up).
bench:
	go run ./cmd/koshbench
```

Cluster commands: `up` builds and waits until healthy, `down` removes containers **and volumes** (`-v` deletes the data), `demo` runs the script, `bench` runs the load tool against a running cluster.
