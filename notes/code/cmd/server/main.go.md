# `cmd/server/main.go`

Day 1 warm-up: the smallest possible gRPC server.

## Lines 1–13

```go
// Server: listens on a port and answers SayHello calls.
package main

import (
	"context"
	"log"
	"net"

	"google.golang.org/grpc"

	hellov1 "github.com/akshitkalakonda99-svg/kosh/gen/hello/v1"
)

```

Package and imports.

## Lines 14–21

```go
// server implements the Greeter interface generated from the .proto file.
type server struct {
	hellov1.UnimplementedGreeterServer
}

func (s *server) SayHello(ctx context.Context, req *hellov1.SayHelloRequest) (*hellov1.SayHelloResponse, error) {
	return &hellov1.SayHelloResponse{Greeting: "Hello, " + req.GetName() + "! Welcome to Kosh."}, nil
}
```

The `server` type embeds `UnimplementedGreeterServer` (supplies defaults so the code still compiles if the `.proto` gains methods). `SayHello` receives a request and returns a response. `ctx` carries deadlines and cancellation.

## Lines 22–34

```go

func main() {
	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("listen: %v", err)
	}
	s := grpc.NewServer()
	hellov1.RegisterGreeterServer(s, &server{})
	log.Println("server listening on :50051")
	if err := s.Serve(lis); err != nil {
		log.Fatalf("serve: %v", err)
	}
}
```

Listen on port 50051, register, serve.
