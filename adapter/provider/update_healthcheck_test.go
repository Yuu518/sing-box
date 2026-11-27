package provider

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/outbound"
	"github.com/sagernet/sing-box/common/urltest"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/json/badoption"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service"

	"github.com/stretchr/testify/require"
)

type updateCheckOptions struct {
	Version int
}

type updateCheckOutbound struct {
	outbound.Adapter
	onDial func()
}

func (o *updateCheckOutbound) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	o.onDial()
	return (&net.Dialer{}).DialContext(ctx, network, destination.String())
}

func (o *updateCheckOutbound) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return nil, net.ErrClosed
}

func TestAdapterUpdateChecksOnlyCreatedMembers(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	var dialAccess sync.Mutex
	dials := make(map[string]int)
	loadDials := func(tag string) int {
		dialAccess.Lock()
		defer dialAccess.Unlock()
		return dials[tag]
	}
	ctx := service.ContextWithDefaultRegistry(context.Background())
	registry := outbound.NewRegistry()
	outbound.Register[updateCheckOptions](registry, "update-check", func(_ context.Context, _ adapter.Router, _ log.ContextLogger, tag string, _ updateCheckOptions) (adapter.Outbound, error) {
		return &updateCheckOutbound{
			Adapter: outbound.NewAdapter("update-check", tag, []string{N.NetworkTCP}, nil),
			onDial: func() {
				dialAccess.Lock()
				dials[tag]++
				dialAccess.Unlock()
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
		Enabled: true,
		URL:     server.URL,
	})
	defer a.Close()
	a.tester.Start()

	latest := func(tag string) *adapter.URLTestHistory {
		member, loaded := a.Outbound(tag)
		if !loaded {
			return nil
		}
		return history.LoadLatest(member)
	}
	a.Update([]option.Outbound{
		{Type: "update-check", Tag: "kept", Options: &updateCheckOptions{Version: 1}},
		{Type: "update-check", Tag: "changed", Options: &updateCheckOptions{Version: 1}},
	}, nil)
	require.Eventually(t, func() bool {
		return latest("kept") != nil && latest("changed") != nil
	}, 5*time.Second, time.Millisecond)
	previousChanged, _ := a.Outbound("changed")
	keptDials := loadDials("kept")
	changedDials := loadDials("changed")

	a.Update([]option.Outbound{
		{Type: "update-check", Tag: "kept", Options: &updateCheckOptions{Version: 1}},
		{Type: "update-check", Tag: "changed", Options: &updateCheckOptions{Version: 2}},
		{Type: "update-check", Tag: "added", Options: &updateCheckOptions{Version: 1}},
	}, nil)
	require.Eventually(t, func() bool {
		return latest("changed") != nil && latest("added") != nil
	}, 5*time.Second, time.Millisecond)
	require.Equal(t, keptDials, loadDials("kept"))
	require.Greater(t, loadDials("changed"), changedDials)
	require.Positive(t, loadDials("added"))
	require.NotNil(t, latest("kept"))
	require.False(t, history.LoadResult(previousChanged, server.URL).Known)
}

func TestAdapterHealthCheckRetestsShortTimeoutOfAvailableMember(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	var dials atomic.Int32
	ctx := service.ContextWithDefaultRegistry(context.Background())
	registry := outbound.NewRegistry()
	outbound.Register[updateCheckOptions](registry, "update-check", func(_ context.Context, _ adapter.Router, _ log.ContextLogger, tag string, _ updateCheckOptions) (adapter.Outbound, error) {
		return &updateCheckOutbound{
			Adapter: outbound.NewAdapter("update-check", tag, []string{N.NetworkTCP}, nil),
			onDial: func() {
				if dials.Add(1) == 1 {
					time.Sleep(300 * time.Millisecond)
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
		URL:     server.URL,
		Timeout: badoption.Duration(100 * time.Millisecond),
	})
	defer a.Close()
	a.Update([]option.Outbound{
		{Type: "update-check", Tag: "member", Options: &updateCheckOptions{}},
	}, nil)
	member, _ := a.Outbound("member")
	history.Store(member, server.URL, &adapter.URLTestHistory{Time: time.Now(), Delay: 1})

	result, err := a.HealthCheck(ctx)
	require.NoError(t, err)
	require.Contains(t, result, "member")
	require.EqualValues(t, 2, dials.Load())
	require.NotNil(t, history.LoadResult(member, server.URL).History)
}
