package group

import (
	"sync"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/interrupt"
	"github.com/sagernet/sing-box/common/urltest"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/json/badoption"
	"github.com/sagernet/sing/service"

	"github.com/stretchr/testify/require"
)

type mutableTestProvider struct {
	adapter.Provider
	access  sync.Mutex
	members []adapter.Outbound
}

func (p *mutableTestProvider) Tag() string { return "p" }

func (p *mutableTestProvider) Outbounds() []adapter.Outbound {
	p.access.Lock()
	defer p.access.Unlock()
	return append([]adapter.Outbound(nil), p.members...)
}

func (p *mutableTestProvider) setMembers(members ...adapter.Outbound) {
	p.access.Lock()
	defer p.access.Unlock()
	p.members = members
}

func newProviderURLTest(t *testing.T, history *urltest.HistoryStorage, provider *mutableTestProvider, test urltest.TestFunc) *URLTest {
	t.Helper()
	ctx := newTestContext(t, newStubOutboundManager(), history)
	service.MustRegister[adapter.ProviderManager](ctx, &lifecycleTestProviderManager{provider: provider})
	raw, err := NewURLTest(ctx, nil, log.NewNOPFactory().Logger(), "auto", option.URLTestOutboundOptions{
		GroupProviderOptions: option.GroupProviderOptions{Providers: []string{"p"}},
		Interval:             badoption.Duration(time.Hour),
		IdleTimeout:          badoption.Duration(time.Hour),
	})
	require.NoError(t, err)
	u := raw.(*URLTest)
	require.NoError(t, u.Start(adapter.StartStateStart, nil))
	u.group.testFunc = test
	require.NoError(t, u.Start(adapter.StartStatePostStart, nil))
	require.NoError(t, u.Start(adapter.StartStateStarted, nil))
	u.group.Touch()
	t.Cleanup(func() { _ = u.close() })
	return u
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
