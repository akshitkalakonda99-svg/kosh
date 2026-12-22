# `cmd/server/main_test.go`

Calls the handler directly as a plain function; no network needed.

## Lines 1–8

```go
package main

import (
	"context"
	"testing"

	hellov1 "github.com/akshitkalakonda99-svg/kosh/gen/hello/v1"
)
```

Package and imports.

## Lines 9–18

```go

func TestSayHello(t *testing.T) {
	resp, err := (&server{}).SayHello(context.Background(), &hellov1.SayHelloRequest{Name: "Akshit"})
	if err != nil {
		t.Fatal(err)
	}
	if want := "Hello, Akshit! Welcome to Kosh."; resp.Greeting != want {
		t.Fatalf("got %q, want %q", resp.Greeting, want)
	}
}
```

Call `SayHello`, fail on error, compare the greeting. `if x := …; cond` declares `want` inside the `if`.
