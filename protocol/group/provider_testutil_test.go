package group

import (
	"context"
	"time"

	"github.com/sagernet/sing-box/common/interrupt"
	"github.com/sagernet/sing-box/log"
)

// newBareURLTestGroup fills the fields that NewURLTestGroup would set on a group
// built from a struct literal.
func newBareURLTestGroup(g *URLTestGroup) *URLTestGroup {
	if g.ctx == nil {
		g.ctx = context.Background()
	}
	if g.logger == nil {
		g.logger = log.NewNOPFactory().NewLogger("test")
	}
	if g.interval == 0 {
		g.interval = time.Hour
	}
	if g.idleTimeout == 0 {
		g.idleTimeout = time.Hour
	}
	if g.tolerance == 0 {
		g.tolerance = 50
	}
	g.close = make(chan struct{})
	g.initialCheckDone = make(chan struct{})
	g.connectionGroups = make(map[urlTestConnectionKey]*interrupt.Group)
	g.initFailover(false, 0)
	return g
}

// closeConnectionGroups closes the connections tracked for every leaf, as a
// selection change does for the leaves it leaves.
func closeConnectionGroups(g *URLTestGroup) {
	g.connectionAccess.Lock()
	groups := g.connectionGroups
	g.connectionGroups = make(map[urlTestConnectionKey]*interrupt.Group)
	g.connectionAccess.Unlock()
	for _, connections := range groups {
		connections.Close()
	}
}
