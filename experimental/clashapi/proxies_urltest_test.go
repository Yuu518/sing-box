package clashapi

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/outbound"
	"github.com/sagernet/sing-box/common/urltest"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing-box/protocol/group"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service"
	"github.com/sagernet/sing/service/pause"

	"github.com/stretchr/testify/require"
)

type stubClashOutbound struct {
	outbound.Adapter
	onDial func()
}

func (s *stubClashOutbound) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	if s.onDial != nil {
		s.onDial()
	}
	return nil, errors.New("unavailable")
}

func (s *stubClashOutbound) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	return nil, nil
}

type stubClashOutboundManager struct {
	adapter.OutboundManager
	outbounds []adapter.Outbound
}

func (m *stubClashOutboundManager) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	return nil
}
func (m *stubClashOutboundManager) Outbounds() []adapter.Outbound { return m.outbounds }
func (m *stubClashOutboundManager) Outbound(tag string) (adapter.Outbound, bool) {
	for _, ob := range m.outbounds {
		if ob.Tag() == tag {
			return ob, true
		}
	}
	return nil, false
}
func (m *stubClashOutboundManager) Default() adapter.Outbound { return nil }
func (m *stubClashOutboundManager) Create(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, outboundType string, options any) error {
	return nil
}

func TestProxyInfoURLTestAndFallbackType(t *testing.T) {
	leaf := &stubClashOutbound{Adapter: outbound.NewAdapter("stub", "a", []string{N.NetworkTCP}, nil)}
	manager := &stubClashOutboundManager{outbounds: []adapter.Outbound{leaf}}
	history := urltest.NewHistoryStorage()
	ctx := service.ContextWithDefaultRegistry(context.Background())
	ctx = pause.WithDefaultManager(ctx)
	service.MustRegister[adapter.OutboundManager](ctx, manager)
	service.MustRegisterPtr(ctx, history)

	normalRaw, err := group.NewURLTest(ctx, nil, log.NewNOPFactory().Logger(), "auto", option.URLTestOutboundOptions{
		Outbounds: []option.OutboundReference{{Tag: "a"}},
	})
	require.NoError(t, err)
	normal := normalRaw.(*group.URLTest)
	require.NoError(t, normal.Start(adapter.StartStateStart, nil))

	fallbackRaw, err := group.NewURLTest(ctx, nil, log.NewNOPFactory().Logger(), "fb", option.URLTestOutboundOptions{
		Outbounds: []option.OutboundReference{{Tag: "a"}},
		Fallback:  &option.URLTestFallbackOptions{Enabled: true},
	})
	require.NoError(t, err)
	fallback := fallbackRaw.(*group.URLTest)
	require.NoError(t, fallback.Start(adapter.StartStateStart, nil))

	server := &Server{
		ctx:            ctx,
		outbound:       manager,
		urlTestHistory: history,
	}

	normalInfo := proxyInfo(server, normal)
	normalType, _ := normalInfo.Get("type")
	require.Equal(t, "URLTest", normalType)

	fallbackInfo := proxyInfo(server, fallback)
	fallbackType, _ := fallbackInfo.Get("type")
	require.Equal(t, "Fallback", fallbackType)
}

func TestProxyDelayRecordsTheTestedLeaf(t *testing.T) {
	a := &stubClashOutbound{Adapter: outbound.NewAdapter("stub", "a", []string{N.NetworkTCP}, nil)}
	b := &stubClashOutbound{Adapter: outbound.NewAdapter("stub", "b", []string{N.NetworkTCP}, nil)}
	manager := &stubClashOutboundManager{outbounds: []adapter.Outbound{a, b}}
	history := urltest.NewHistoryStorage()
	ctx := service.ContextWithDefaultRegistry(context.Background())
	service.MustRegister[adapter.OutboundManager](ctx, manager)
	service.MustRegisterPtr(ctx, history)
	raw, err := group.NewURLTest(ctx, nil, log.NewNOPFactory().Logger(), "fb", option.URLTestOutboundOptions{
		Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}}, Fallback: &option.URLTestFallbackOptions{Enabled: true},
	})
	require.NoError(t, err)
	fb := raw.(*group.URLTest)
	require.NoError(t, fb.Start(adapter.StartStateStart, nil))
	manager.outbounds = append(manager.outbounds, fb)
	for _, leaf := range []adapter.Outbound{a, b} {
		history.Store(leaf, "", &adapter.URLTestHistory{Time: time.Now(), Delay: 50})
	}
	scope := adapter.NewScope(ctx, log.NewNOPFactory().Logger())
	t.Cleanup(func() { _ = scope.Close() })
	require.NoError(t, fb.Start(adapter.StartStateStarted, scope))
	require.Eventually(t, func() bool { return fb.Selected(N.NetworkTCP) == a }, time.Second, time.Millisecond)
	a.onDial = func() {
		history.Store(a, "", nil)
	}
	server := &Server{ctx: ctx, outbound: manager, urlTestHistory: history}
	res := httptest.NewRecorder()
	proxyRouter(server, nil).ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/fb/delay?timeout=1000", nil))
	require.Equal(t, http.StatusServiceUnavailable, res.Code)
	require.Nil(t, history.LoadLatest(a))
	require.NotNil(t, history.LoadLatest(b))
	require.Eventually(t, func() bool { return fb.Selected(N.NetworkTCP) == b }, time.Second, time.Millisecond)
}
