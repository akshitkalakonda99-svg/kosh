// Server: listens on a port and answers SayHello calls.
package main

import (
	"context"
	"log"
	"net"

	"google.golang.org/grpc"

	hellov1 "github.com/akshitkalakonda99-svg/kosh/gen/hello/v1"
)

// server implements the Greeter interface generated from the .proto file.
type server struct {
	hellov1.UnimplementedGreeterServer
}

func (s *server) SayHello(ctx context.Context, req *hellov1.SayHelloRequest) (*hellov1.SayHelloResponse, error) {
	return &hellov1.SayHelloResponse{Greeting: "Hello, " + req.GetName() + "! Welcome to Kosh."}, nil
}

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
