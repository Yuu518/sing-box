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
	isProvider bool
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
	return g.add(closer, isExternal, false)
}

// add tracks closer in the group. Provider connections, such as subscription
// downloads and URL tests, are closed with the group but never interrupted.
func (g *Group) add(closer io.Closer, isExternal bool, isProvider bool) (remove func()) {
	g.access.Lock()
	defer g.access.Unlock()
	if g.closed {
		return nil
	}
	element := g.connections.PushBack(&groupConnItem{closer, isExternal, isProvider})
	return func() {
		g.access.Lock()
		defer g.access.Unlock()
		g.connections.Remove(element)
	}
}

// Attacher returns an Attacher that adds closers to the group.
func (g *Group) Attacher(isExternal bool) Attacher {
	return g.AttacherFor(isExternal, false)
}

// AttacherFor returns an Attacher that adds closers to the group, exempting provider
// connections from Interrupt.
func (g *Group) AttacherFor(isExternal bool, isProvider bool) Attacher {
	return func(closer io.Closer) func() {
		return g.add(closer, isExternal, isProvider)
	}
}

// NewConn tracks conn in the group until it is closed. It returns nil, leaving conn
// open, if the group is closed.
func (g *Group) NewConn(conn net.Conn, isExternal bool, isProvider bool) net.Conn {
	return AttachConn(conn, g.AttacherFor(isExternal, isProvider))
}

func (g *Group) NewPacketConn(conn net.PacketConn, isExternal bool, isProvider bool) net.PacketConn {
	return AttachPacketConn(conn, g.AttacherFor(isExternal, isProvider))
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
		if closeGroup || !element.Value.isProvider && (!element.Value.isExternal || interruptExternalConnections) {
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
