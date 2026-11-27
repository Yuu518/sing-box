package group

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/outbound"
	"github.com/sagernet/sing-box/common/interrupt"
	U "github.com/sagernet/sing-box/common/urltest"
	"github.com/sagernet/sing-box/log"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service"
	"github.com/sagernet/sing/service/pause"
	"github.com/stretchr/testify/require"
)

type startupCloseTracker struct {
	net.Conn
	closed atomic.Bool
}

func (c *startupCloseTracker) Close() error {
	c.closed.Store(true)
	if c.Conn != nil {
		return c.Conn.Close()
	}
	return nil
}

type startupTestOutbound struct {
	outbound.Adapter
	dialFn func(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error)
}

func (o *startupTestOutbound) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	if o.dialFn != nil {
		return o.dialFn(ctx, network, destination)
	}
	return (&net.Dialer{}).DialContext(ctx, network, destination.String())
}

func (o *startupTestOutbound) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return nil, net.ErrClosed
}

type startupTestOutboundManager struct {
	adapter.OutboundManager
	outbounds map[string]adapter.Outbound
}

func (m *startupTestOutboundManager) Outbounds() []adapter.Outbound {
	result := make([]adapter.Outbound, 0, len(m.outbounds))
	for _, ob := range m.outbounds {
		result = append(result, ob)
	}
	return result
}

func (m *startupTestOutboundManager) Outbound(tag string) (adapter.Outbound, bool) {
	ob, loaded := m.outbounds[tag]
	return ob, loaded
}

func TestURLTestReplaceOutboundsDoesNotPreFillNilSelection(t *testing.T) {
	first := &providerUpdateTestOutbound{tag: "first"}
	second := &providerUpdateTestOutbound{tag: "second"}
	history := U.NewHistoryStorage()
	defer history.Close()

	group := &URLTestGroup{
		history:        history,
		interruptGroup: interrupt.NewGroup(),
	}
	tracker := &startupCloseTracker{}
	group.interruptGroup.NewConn(tracker, false, false)

	group.replaceOutbounds([]string{first.Tag(), second.Tag()}, []adapter.Outbound{first, second})
	require.Nil(t, group.selectedOutboundTCP.Load())
	require.Nil(t, group.selectedOutboundUDP.Load())
	require.False(t, tracker.closed.Load())

	history.StoreURLTestHistoryForOutbound(first, &adapter.URLTestHistory{Time: time.Now(), Delay: 200})
	history.StoreURLTestHistoryForOutbound(second, &adapter.URLTestHistory{Time: time.Now(), Delay: 20})

	require.True(t, group.performUpdateCheck())
	require.Same(t, second, group.selectedOutboundTCP.Load())
	require.Same(t, second, group.selectedOutboundUDP.Load())
	require.False(t, tracker.closed.Load())
}

func TestURLTestConnectionExemptFromInterruptAndFallback(t *testing.T) {
	var created []*startupCloseTracker
	backend := &startupTestOutbound{
		Adapter: outbound.NewAdapter("test", "backend", []string{N.NetworkTCP}, nil),
		dialFn: func(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
			c1, c2 := net.Pipe()
			_ = c2.Close()
			tracker := &startupCloseTracker{Conn: c1}
			created = append(created, tracker)
			return tracker, nil
		},
	}

	history := U.NewHistoryStorage()
	defer history.Close()
	group := &URLTestGroup{
		history:        history,
		interruptGroup: interrupt.NewGroup(),
	}
	group.storeOutbounds([]string{backend.Tag()}, []adapter.Outbound{backend})
	group.selectedOutboundTCP.Store(backend)
	urlTest := &URLTest{
		Adapter: outbound.NewAdapter("urltest", "auto", []string{N.NetworkTCP}, []string{backend.Tag()}),
		group:   group,
	}

	normalConn, err := urlTest.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("127.0.0.1:80"))
	require.NoError(t, err)
	testConn, err := urlTest.DialContext(interrupt.ContextWithIsURLTestConnection(context.Background()), N.NetworkTCP, M.ParseSocksaddr("127.0.0.1:80"))
	require.NoError(t, err)

	group.interruptGroup.Interrupt(true)
	require.True(t, created[0].closed.Load())
	require.False(t, created[1].closed.Load())
	_ = normalConn.Close()
	_ = testConn.Close()

	selector := &Selector{
		Adapter:        outbound.NewAdapter("selector", "sel", []string{N.NetworkTCP}, []string{backend.Tag()}),
		interruptGroup: interrupt.NewGroup(),
	}
	selector.selected.Store(backend)
	selNormal, err := selector.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("127.0.0.1:80"))
	require.NoError(t, err)
	selTest, err := selector.DialContext(interrupt.ContextWithIsURLTestConnection(context.Background()), N.NetworkTCP, M.ParseSocksaddr("127.0.0.1:80"))
	require.NoError(t, err)
	selector.interruptGroup.Interrupt(true)
	require.True(t, created[2].closed.Load())
	require.False(t, created[3].closed.Load())
	_ = selNormal.Close()
	_ = selTest.Close()

	bootstrapDialed := false
	bootstrap := &startupTestOutbound{
		Adapter: outbound.NewAdapter("direct", "direct", []string{N.NetworkTCP}, nil),
		dialFn: func(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
			bootstrapDialed = true
			return nil, errors.New("unexpected bootstrap")
		},
	}
	fallback := outbound.NewProviderFallback("__fallback__", bootstrap)
	_, err = fallback.DialContext(interrupt.ContextWithIsURLTestConnection(context.Background()), N.NetworkTCP, M.ParseSocksaddr("127.0.0.1:80"))
	require.Error(t, err)
	require.False(t, bootstrapDialed)
}

func TestURLTestProxyChainWaitsForRelayInitialCheck(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	ctx, cancel := context.WithCancel(pause.WithDefaultManager(service.ContextWithDefaultRegistry(context.Background())))
	defer cancel()
	history := U.NewHistoryStorage()
	defer history.Close()
	service.MustRegisterPtr(ctx, history)

	var relayFirstDialed atomic.Bool
	relayFirstRelease := make(chan struct{})
	relayFirst := &startupTestOutbound{
		Adapter: outbound.NewAdapter("test", "relay-bad", []string{N.NetworkTCP}, nil),
		dialFn: func(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
			relayFirstDialed.Store(true)
			select {
			case <-relayFirstRelease:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return nil, errors.New("relay-bad failed")
		},
	}
	relayGood := &startupTestOutbound{
		Adapter: outbound.NewAdapter("test", "relay-good", []string{N.NetworkTCP}, nil),
	}

	manager := &startupTestOutboundManager{outbounds: make(map[string]adapter.Outbound)}
	service.MustRegister[adapter.OutboundManager](ctx, manager)
	logFactory := log.NewNOPFactory()

	relayGroup, err := NewURLTestGroup(ctx, manager, logFactory.NewLogger("relay"), []string{relayFirst.Tag(), relayGood.Tag()}, []adapter.Outbound{relayFirst, relayGood}, server.URL, time.Hour, 50, time.Hour, false)
	require.NoError(t, err)
	defer relayGroup.Close()
	relayURLTest := &URLTest{
		Adapter: outbound.NewAdapter("urltest", "relay", []string{N.NetworkTCP}, []string{relayFirst.Tag(), relayGood.Tag()}),
		ctx:     ctx,
		group:   relayGroup,
		logger:  logFactory.NewLogger("relay"),
	}
	relayGroup.self = relayURLTest

	var chainDialedThroughGood atomic.Bool
	var chainDialedEarly atomic.Bool
	chainNode := &startupTestOutbound{
		Adapter: outbound.NewAdapter("test", "chain-node", []string{N.NetworkTCP}, []string{"relay"}),
		dialFn: func(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
			selected := relayGroup.selectedOutboundTCP.Load()
			if selected != relayGood {
				chainDialedEarly.Store(true)
			} else {
				chainDialedThroughGood.Store(true)
			}
			return relayURLTest.DialContext(ctx, network, destination)
		},
	}

	outerGroup, err := NewURLTestGroup(ctx, manager, logFactory.NewLogger("outer"), []string{chainNode.Tag()}, []adapter.Outbound{chainNode}, server.URL, time.Hour, 50, time.Hour, false)
	require.NoError(t, err)
	defer outerGroup.Close()
	outerURLTest := &URLTest{
		Adapter: outbound.NewAdapter("urltest", "outer", []string{N.NetworkTCP}, []string{chainNode.Tag()}),
		ctx:     ctx,
		group:   outerGroup,
		logger:  logFactory.NewLogger("outer"),
	}
	outerGroup.self = outerURLTest

	manager.outbounds[relayFirst.Tag()] = relayFirst
	manager.outbounds[relayGood.Tag()] = relayGood
	manager.outbounds[relayURLTest.Tag()] = relayURLTest
	manager.outbounds[chainNode.Tag()] = chainNode
	manager.outbounds[outerURLTest.Tag()] = outerURLTest

	relayGroup.prepareInitialCheck()
	outerGroup.prepareInitialCheck()

	outerGroup.PostStart()
	relayGroup.PostStart()

	require.Eventually(t, relayFirstDialed.Load, 2*time.Second, 10*time.Millisecond)
	time.Sleep(80 * time.Millisecond)
	require.False(t, chainDialedEarly.Load())
	require.False(t, chainDialedThroughGood.Load())

	close(relayFirstRelease)

	require.Eventually(t, chainDialedThroughGood.Load, 2*time.Second, 10*time.Millisecond)
	require.False(t, chainDialedEarly.Load())
	require.Same(t, relayGood, relayGroup.selectedOutboundTCP.Load())
	require.Eventually(t, func() bool {
		return outerGroup.selectedOutboundTCP.Load() == chainNode
	}, 2*time.Second, 10*time.Millisecond)
}
