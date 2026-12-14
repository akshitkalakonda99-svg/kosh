// Client: calls SayHello on the server and prints the reply.
package main

import (
	"context"
	"log"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	hellov1 "github.com/akshitkalakonda99-svg/kosh/gen/hello/v1"
)

func main() {
	name := "world"
	if len(os.Args) > 1 {
		name = os.Args[1]
	}
	// insecure = no TLS. Fine for local learning only.
	conn, err := grpc.NewClient("localhost:50051", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("connect: %v", err)
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second) // never wait forever
	defer cancel()
	resp, err := hellov1.NewGreeterClient(conn).SayHello(ctx, &hellov1.SayHelloRequest{Name: name})
	if err != nil {
		log.Fatalf("SayHello: %v", err)
	}
	log.Println(resp.GetGreeting())
}
