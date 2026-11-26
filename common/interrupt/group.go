package interrupt

import (
	"io"
	"net"
	"sync"
	"sync/atomic"

	"github.com/sagernet/sing/common/x/list"
)

type Group struct {
	access      sync.Mutex
	closed      bool
	connections list.List[*groupConnItem]
}

type groupConnItem struct {
	conn       io.Closer
	isExternal bool
}

type onceCloser struct {
	io.Closer
	closed atomic.Bool
}

func OnceCloser(closer io.Closer) io.Closer {
	return &onceCloser{Closer: closer}
}

func (c *onceCloser) Close() error {
	if c.closed.Swap(true) {
		return nil
	}
	return c.Closer.Close()
}

func NewGroup() *Group {
	return &Group{}
}

func (g *Group) Add(closer io.Closer, isExternal bool) (remove func()) {
	g.access.Lock()
	defer g.access.Unlock()
	if g.closed {
		return nil
	}
	element := g.connections.PushBack(&groupConnItem{closer, isExternal})
	return func() {
		g.access.Lock()
		defer g.access.Unlock()
		g.connections.Remove(element)
	}
}

// Attacher returns an Attacher that adds closers to the group.
func (g *Group) Attacher(isExternal bool) Attacher {
	return func(closer io.Closer) func() {
		return g.Add(closer, isExternal)
	}
}

// NewConn tracks conn in the group until it is closed. It returns nil, leaving conn
// open, if the group is closed.
func (g *Group) NewConn(conn net.Conn, isExternal bool) net.Conn {
	return AttachConn(conn, g.Attacher(isExternal))
}

func (g *Group) NewPacketConn(conn net.PacketConn, isExternal bool) net.PacketConn {
	return AttachPacketConn(conn, g.Attacher(isExternal))
}

func (g *Group) Interrupt(interruptExternalConnections bool) {
	g.interrupt(interruptExternalConnections, false)
}

func (g *Group) Close() error {
	g.interrupt(true, true)
	return nil
}

func (g *Group) interrupt(interruptExternalConnections bool, closeGroup bool) {
	g.access.Lock()
	if closeGroup {
		g.closed = true
	}
	var closers []io.Closer
	for element := g.connections.Front(); element != nil; {
		nextElement := element.Next()
		if !element.Value.isExternal || interruptExternalConnections {
			closers = append(closers, element.Value.conn)
			g.connections.Remove(element)
		}
		element = nextElement
	}
	g.access.Unlock()
	for _, closer := range closers {
		closer.Close()
	}
}
