package provider

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/outbound"
	"github.com/sagernet/sing-box/common/urltest"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service"
	"github.com/stretchr/testify/require"
)

type healthTestOptions struct {
	detour string
	onDial func()
}

type healthTestOutbound struct {
	outbound.Adapter
	onDial func()
}

func (o *healthTestOutbound) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	if o.onDial != nil {
		o.onDial()
	}
	return (&net.Dialer{}).DialContext(ctx, network, destination.String())
}

func (o *healthTestOutbound) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	return nil, net.ErrClosed
}

var (
	_ adapter.URLTestGroup  = (*stubURLTestGroup)(nil)
	_ adapter.OutboundGroup = (*stubSelectorGroup)(nil)
)

type stubURLTestGroup struct {
	outbound.Adapter
	N.Dialer
	members             []adapter.Outbound
	checking            bool
	initialCheckPending bool
	initialCheckDone    chan struct{}
	updateChecks        atomic.Int32
}

func (g *stubURLTestGroup) All() []string {
	tags := make([]string, len(g.members))
	for i, member := range g.members {
		tags[i] = member.Tag()
	}
	return tags
}

func (g *stubURLTestGroup) Member(tag string) (adapter.Outbound, bool) {
	for _, member := range g.members {
		if member.Tag() == tag {
			return member, true
		}
	}
	return nil, false
}

func (g *stubURLTestGroup) Selected(string) adapter.Outbound {
	if len(g.members) == 0 {
		return nil
	}
	return g.members[0]
}

func (g *stubURLTestGroup) SelectedTag(network string) string {
	selected := g.Selected(network)
	if selected == nil {
		return ""
	}
	return selected.Tag()
}

func (g *stubURLTestGroup) AttachConnection(closer io.Closer) func() {
	return func() {}
}

func (g *stubURLTestGroup) URLTest(context.Context) (map[string]uint16, error) {
	return nil, nil
}

func (g *stubURLTestGroup) PerformUpdateCheck() {
	g.updateChecks.Add(1)
}

func (g *stubURLTestGroup) IsChecking() bool {
	return g.checking
}

func (g *stubURLTestGroup) IsInitialCheckPending() bool {
	if g.initialCheckDone == nil {
		return g.initialCheckPending
	}
	select {
	case <-g.initialCheckDone:
		return false
	default:
		return g.initialCheckPending
	}
}

func (g *stubURLTestGroup) WaitInitialCheck(ctx context.Context) error {
	if !g.IsInitialCheckPending() || g.initialCheckDone == nil {
		return nil
	}
	select {
	case <-g.initialCheckDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type stubSelectorGroup struct {
	outbound.Adapter
	N.Dialer
	members []adapter.Outbound
}

func (g *stubSelectorGroup) All() []string {
	tags := make([]string, len(g.members))
	for i, member := range g.members {
		tags[i] = member.Tag()
	}
	return tags
}

func (g *stubSelectorGroup) Member(tag string) (adapter.Outbound, bool) {
	for _, member := range g.members {
		if member.Tag() == tag {
			return member, true
		}
	}
	return nil, false
}

func (g *stubSelectorGroup) Selected(string) adapter.Outbound {
	if len(g.members) == 0 {
		return nil
	}
	return g.members[0]
}

func (g *stubSelectorGroup) SelectedTag(network string) string {
	selected := g.Selected(network)
	if selected == nil {
		return ""
	}
	return selected.Tag()
}

func (g *stubSelectorGroup) AttachConnection(closer io.Closer) func() {
	return func() {}
}

type stubOutboundManager struct {
	adapter.OutboundManager
	outbounds []adapter.Outbound
}

func (m *stubOutboundManager) Outbounds() []adapter.Outbound {
	return m.outbounds
}

func (m *stubOutboundManager) Outbound(tag string) (adapter.Outbound, bool) {
	for _, ob := range m.outbounds {
		if ob.Tag() == tag {
			return ob, true
		}
	}
	return nil, false
}

func TestAdapterHealthCheckDefaultTimeout(t *testing.T) {
	ctx := service.ContextWithDefaultRegistry(context.Background())
	logFactory := log.NewNOPFactory()
	a := NewAdapter(ctx, nil, logFactory, logFactory.NewLogger("provider"), "p", "remote", option.ProviderHealthCheckOptions{})
	require.Equal(t, C.TCPConnectTimeout, a.timeout)
}

func TestAdapterHealthCheckOnlyRefreshesIdleAffectedURLTestGroups(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	ctx := service.ContextWithDefaultRegistry(context.Background())
	registry := outbound.NewRegistry()
	outbound.Register[healthTestOptions](registry, "health-test", func(_ context.Context, _ adapter.Router, _ log.ContextLogger, tag string, options healthTestOptions) (adapter.Outbound, error) {
		var deps []string
		if options.detour != "" {
			deps = []string{options.detour}
		}
		return &healthTestOutbound{
			Adapter: outbound.NewAdapter("health-test", tag, []string{N.NetworkTCP}, deps),
			onDial:  options.onDial,
		}, nil
	})
	service.MustRegister[adapter.OutboundRegistry](ctx, registry)
	service.MustRegisterPtr(ctx, urltest.NewHistoryStorage())

	otherNode := &healthTestOutbound{Adapter: outbound.NewAdapter("health-test", "other", []string{N.NetworkTCP}, nil)}
	manager := &stubOutboundManager{}
	service.MustRegister[adapter.OutboundManager](ctx, manager)

	logFactory := log.NewNOPFactory()
	a := NewAdapter(ctx, nil, logFactory, logFactory.NewLogger("provider"), "p", "remote", option.ProviderHealthCheckOptions{
		URL: server.URL,
	})
	a.Update([]option.Outbound{
		{Type: "health-test", Tag: "member", Options: &healthTestOptions{}},
	}, nil)
	providerMembers := a.Outbounds()
	require.Len(t, providerMembers, 1)

	unrelated := &stubURLTestGroup{
		Adapter: outbound.NewAdapter(C.TypeURLTest, "unrelated", []string{N.NetworkTCP}, nil),
		members: []adapter.Outbound{otherNode},
	}
	checkingGroup := &stubURLTestGroup{
		Adapter:  outbound.NewAdapter(C.TypeURLTest, "checking", []string{N.NetworkTCP}, nil),
		members:  providerMembers,
		checking: true,
	}
	pendingGroup := &stubURLTestGroup{
		Adapter:             outbound.NewAdapter(C.TypeURLTest, "pending", []string{N.NetworkTCP}, nil),
		members:             providerMembers,
		initialCheckPending: true,
	}
	affectedIdle := &stubURLTestGroup{
		Adapter: outbound.NewAdapter(C.TypeURLTest, "affected", []string{N.NetworkTCP}, nil),
		members: providerMembers,
	}
	nestedSelector := &stubSelectorGroup{
		Adapter: outbound.NewAdapter(C.TypeSelector, "nested", []string{N.NetworkTCP}, nil),
		members: providerMembers,
	}
	affectedNested := &stubURLTestGroup{
		Adapter: outbound.NewAdapter(C.TypeURLTest, "affected-nested", []string{N.NetworkTCP}, nil),
		members: []adapter.Outbound{nestedSelector},
	}
	manager.outbounds = []adapter.Outbound{unrelated, checkingGroup, pendingGroup, affectedIdle, nestedSelector, affectedNested}

	result, err := a.HealthCheck(ctx)
	require.NoError(t, err)
	require.Contains(t, result, "member")
	require.Equal(t, int32(0), unrelated.updateChecks.Load())
	require.Equal(t, int32(0), checkingGroup.updateChecks.Load())
	require.Equal(t, int32(0), pendingGroup.updateChecks.Load())
	require.Equal(t, int32(1), affectedIdle.updateChecks.Load())
	require.Equal(t, int32(1), affectedNested.updateChecks.Load())
}

func TestAdapterHealthCheckWaitsForDetourURLTestInitialCheck(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	ctx := service.ContextWithDefaultRegistry(context.Background())
	registry := outbound.NewRegistry()
	dialed := make(chan struct{}, 1)
	outbound.Register[healthTestOptions](registry, "health-test", func(_ context.Context, _ adapter.Router, _ log.ContextLogger, tag string, options healthTestOptions) (adapter.Outbound, error) {
		var deps []string
		if options.detour != "" {
			deps = []string{options.detour}
		}
		return &healthTestOutbound{
			Adapter: outbound.NewAdapter("health-test", tag, []string{N.NetworkTCP}, deps),
			onDial:  options.onDial,
		}, nil
	})
	service.MustRegister[adapter.OutboundRegistry](ctx, registry)
	service.MustRegisterPtr(ctx, urltest.NewHistoryStorage())

	relayDone := make(chan struct{})
	relayGroup := &stubURLTestGroup{
		Adapter:             outbound.NewAdapter(C.TypeURLTest, "relay", []string{N.NetworkTCP}, nil),
		initialCheckPending: true,
		initialCheckDone:    relayDone,
	}
	manager := &stubOutboundManager{outbounds: []adapter.Outbound{relayGroup}}
	service.MustRegister[adapter.OutboundManager](ctx, manager)

	logFactory := log.NewNOPFactory()
	a := NewAdapter(ctx, nil, logFactory, logFactory.NewLogger("provider"), "p", "remote", option.ProviderHealthCheckOptions{
		URL: server.URL,
	})
	a.Update([]option.Outbound{
		{Type: "health-test", Tag: "chain-node", Options: &healthTestOptions{
			detour: "relay",
			onDial: func() {
				select {
				case dialed <- struct{}{}:
				default:
				}
			},
		}},
	}, nil)

	done := make(chan map[string]uint16, 1)
	go func() {
		res, _ := a.HealthCheck(ctx)
		done <- res
	}()

	select {
	case <-dialed:
		t.Fatal("proxy-chain node dialed before relay initial check finished")
	case <-time.After(100 * time.Millisecond):
	}

	close(relayDone)

	select {
	case <-dialed:
	case <-time.After(2 * time.Second):
		t.Fatal("proxy-chain node did not dial after relay initial check finished")
	}

	select {
	case res := <-done:
		require.Contains(t, res, "chain-node")
	case <-time.After(2 * time.Second):
		t.Fatal("health check did not complete")
	}
}

func TestAdapterManualHealthCheckSharesRunningPeriodicCheck(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	ctx := service.ContextWithDefaultRegistry(context.Background())
	var dials atomic.Int32
	dialStarted, releaseDial := make(chan struct{}, 1), make(chan struct{})
	registry := outbound.NewRegistry()
	outbound.Register[healthTestOptions](registry, "health-test", func(_ context.Context, _ adapter.Router, _ log.ContextLogger, tag string, options healthTestOptions) (adapter.Outbound, error) {
		return &healthTestOutbound{
			Adapter: outbound.NewAdapter("health-test", tag, []string{N.NetworkTCP}, nil),
			onDial: func() {
				if dials.Add(1) == 1 {
					dialStarted <- struct{}{}
					<-releaseDial
				}
			},
		}, nil
	})
	service.MustRegister[adapter.OutboundRegistry](ctx, registry)
	history := urltest.NewHistoryStorage()
	defer history.Close()
	service.MustRegisterPtr(ctx, history)
	service.MustRegister[adapter.OutboundManager](ctx, &stubOutboundManager{})

	logFactory := log.NewNOPFactory()
	a := NewAdapter(ctx, nil, logFactory, logFactory.NewLogger("provider"), "p", "remote", option.ProviderHealthCheckOptions{
		URL: server.URL,
	})
	a.Update([]option.Outbound{
		{Type: "health-test", Tag: "member", Options: &healthTestOptions{}},
	}, nil)

	periodicDone := make(chan map[string]uint16, 1)
	go func() {
		result, _ := a.healthcheck(ctx, a.link, a.timeout, true)
		periodicDone <- result
	}()
	<-dialStarted
	// Another periodic check is skipped while one runs.
	result, err := a.healthcheck(ctx, a.link, a.timeout, true)
	require.NoError(t, err)
	require.Empty(t, result)

	manualDone := make(chan map[string]uint16, 1)
	go func() {
		result, _ := a.HealthCheck(ctx)
		manualDone <- result
	}()
	time.Sleep(50 * time.Millisecond)
	close(releaseDial)
	require.Contains(t, <-manualDone, "member")
	require.Contains(t, <-periodicDone, "member")
	require.EqualValues(t, 1, dials.Load())
	require.NotNil(t, history.LoadURLTestHistory("member"))
}
