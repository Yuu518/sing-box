package interrupt

import (
	"io"
	"net"
	"sync"

	"github.com/sagernet/sing/common/bufio"
	N "github.com/sagernet/sing/common/network"
)

// Attacher registers a closer with something that may close it, such as a Group,
// and returns the function that unregisters it, or nil if it is already closed.
type Attacher = func(closer io.Closer) (detach func())

// CombineAttachers returns an Attacher that registers a closer with every attacher,
// or with none of them if one of them is closed.
func CombineAttachers[A ~func(io.Closer) func()](attachers []A) Attacher {
	switch len(attachers) {
	case 0:
		return func(io.Closer) func() { return func() {} }
	case 1:
		return Attacher(attachers[0])
	}
	return func(closer io.Closer) func() {
		removers := make([]func(), 0, len(attachers))
		detach := func() {
			for _, remove := range removers {
				remove()
			}
		}
		for _, attach := range attachers {
			remove := attach(closer)
			if remove == nil {
				detach()
				return nil
			}
			removers = append(removers, remove)
		}
		return detach
	}
}

type attachedConn struct {
	net.Conn
	closer io.Closer
	detach func()
}

// AttachConn registers conn with attach and returns a connection that unregisters
// it when closed, or nil if attach refused it.
func AttachConn(conn net.Conn, attach Attacher) net.Conn {
	closer := OnceCloser(conn)
	detach := attach(closer)
	if detach == nil {
		return nil
	}
	return &attachedConn{Conn: conn, closer: closer, detach: sync.OnceFunc(detach)}
}

func (c *attachedConn) Close() error {
	c.detach()
	return c.closer.Close()
}

func (c *attachedConn) ReaderReplaceable() bool {
	return true
}

func (c *attachedConn) WriterReplaceable() bool {
	return true
}

func (c *attachedConn) Upstream() any {
	return c.Conn
}

type attachedPacketConn struct {
	N.NetPacketConn
	closer io.Closer
	detach func()
}

// AttachPacketConn is AttachConn for packet connections.
func AttachPacketConn(conn net.PacketConn, attach Attacher) net.PacketConn {
	closer := OnceCloser(conn)
	detach := attach(closer)
	if detach == nil {
		return nil
	}
	return &attachedPacketConn{NetPacketConn: bufio.NewPacketConn(conn), closer: closer, detach: sync.OnceFunc(detach)}
}

func (c *attachedPacketConn) Close() error {
	c.detach()
	return c.closer.Close()
}

func (c *attachedPacketConn) ReaderReplaceable() bool {
	return true
}

func (c *attachedPacketConn) WriterReplaceable() bool {
	return true
}

func (c *attachedPacketConn) Upstream() any {
	return c.NetPacketConn
}
