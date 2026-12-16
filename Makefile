.PHONY: proto test server client ledgerd
# Regenerate Go code from the .proto file (needs protoc, protoc-gen-go, protoc-gen-go-grpc)
proto:
	protoc --go_out=. --go_opt=module=github.com/akshitkalakonda99-svg/kosh \
	  --go-grpc_out=. --go-grpc_opt=module=github.com/akshitkalakonda99-svg/kosh \
	  proto/hello/v1/hello.proto
	protoc --go_out=gen --go_opt=paths=source_relative \
	  --go-grpc_out=gen --go-grpc_opt=paths=source_relative \
	  -I proto proto/ledger/v1/ledger.proto
test:
	go test -race ./...
server:
	go run ./cmd/server
client:
	go run ./cmd/client Akshit
ledgerd:
	go run ./cmd/ledgerd
