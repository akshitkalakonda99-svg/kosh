# `internal/replica/transport.go`

The raw TCP layer the Raft library uses. The library's own TCP transport assumes one address setup, so this small version keeps "listen on" and "tell others to dial" separate.

## Lines 1–8

```go
package replica

import (
	"net"
	"time"

	"github.com/hashicorp/raft"
)
```

Imports.

## Lines 9–16

```go

// tcpStream is a raft.StreamLayer listening on bind but advertising a
// different address (what peers should dial), over plain TCP.
type tcpStream struct {
	bind      string
	advertise net.Addr
	ln        net.Listener
}
```

`tcpStream` stores both addresses and the listening socket.

## Lines 17–25

```go

func (t *tcpStream) listen() error {
	if t.ln != nil {
		return nil
	}
	ln, err := net.Listen("tcp", t.bind)
	t.ln = ln
	return err
}
```

`listen` opens the socket once.

## Lines 26–45

```go

func (t *tcpStream) Dial(address raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	return net.DialTimeout("tcp", string(address), timeout)
}

func (t *tcpStream) Accept() (net.Conn, error) {
	if err := t.listen(); err != nil {
		return nil, err
	}
	return t.ln.Accept()
}

func (t *tcpStream) Close() error {
	if t.ln == nil {
		return nil
	}
	return t.ln.Close()
}

func (t *tcpStream) Addr() net.Addr { return t.advertise }
```

The four methods of `raft.StreamLayer`: `Dial` another node with a timeout, `Accept` an incoming connection, `Close` the socket, and `Addr`, which reports the **advertised** address.
