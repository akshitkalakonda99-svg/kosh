.PHONY: proto test server client
# Regenerate Go code from the .proto file (needs protoc, protoc-gen-go, protoc-gen-go-grpc)
proto:
	protoc --go_out=. --go_opt=module=github.com/akshitkalakonda99-svg/kosh \
	  --go-grpc_out=. --go-grpc_opt=module=github.com/akshitkalakonda99-svg/kosh \
	  proto/hello/v1/hello.proto
test:
	go test -race ./...
server:
	go run ./cmd/server
client:
	go run ./cmd/client Akshit
