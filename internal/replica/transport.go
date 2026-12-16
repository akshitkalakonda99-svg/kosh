package replica

import (
	"net"
	"time"

	"github.com/hashicorp/raft"
)

// tcpStream is a raft.StreamLayer listening on bind but advertising a
// different address (what peers should dial), over plain TCP.
type tcpStream struct {
	bind      string
	advertise net.Addr
	ln        net.Listener
}

func (t *tcpStream) listen() error {
	if t.ln != nil {
		return nil
	}
	ln, err := net.Listen("tcp", t.bind)
	t.ln = ln
	return err
}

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
