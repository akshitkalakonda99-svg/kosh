package main

import (
	"context"
	"testing"

	hellov1 "github.com/akshitkalakonda99-svg/kosh/gen/hello/v1"
)

func TestSayHello(t *testing.T) {
	resp, err := (&server{}).SayHello(context.Background(), &hellov1.SayHelloRequest{Name: "Akshit"})
	if err != nil {
		t.Fatal(err)
	}
	if want := "Hello, Akshit! Welcome to Kosh."; resp.Greeting != want {
		t.Fatalf("got %q, want %q", resp.Greeting, want)
	}
}
