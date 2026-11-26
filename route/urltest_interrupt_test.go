package route

import (
	"context"
	"io"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/outbound"
	"github.com/sagernet/sing-box/common/urltest"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing-box/protocol/group"
	"github.com/sagernet/sing-tun"
	"github.com/sagernet/sing/common"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service"

	"github.com/stretchr/testify/require"
)

type routeInterruptCloser struct {
	closed atomic.Bool
}

func (c *routeInterruptCloser) Close() error {
	c.closed.Store(true)
	return nil
}

type interruptTestFlowHandle func()

func (h interruptTestFlowHandle) CloseFlow() {
	h()
}

func TestNestedURLTestRouteAndFlowInterrupts(t *testing.T) {
	leaf := func(tag string, networks ...string) adapter.Outbound {
		return &stubRouteLeafOutbound{Adapter: outbound.NewAdapter("stub", tag, networks, nil)}
	}
	a := leaf("a", N.NetworkTCP)
	b, c := leaf("b", N.NetworkTCP, N.NetworkUDP), leaf("c", N.NetworkTCP, N.NetworkUDP)
	manager := &stubRouteOutboundManager{outbounds: []adapter.Outbound{a, b, c}}
	ctx := service.ContextWithDefaultRegistry(context.Background())
	service.MustRegister[adapter.OutboundManager](ctx, manager)
	history := urltest.NewHistoryStorage()
	service.MustRegisterPtr(ctx, history)
	newGroup := func(tag string, members ...string) *group.URLTest {
		raw, err := group.NewURLTest(ctx, nil, log.NewNOPFactory().Logger(), tag, option.URLTestOutboundOptions{
			Outbounds: common.Map(members, func(tag string) option.OutboundReference { return option.OutboundReference{Tag: tag} }), Fallback: &option.URLTestFallbackOptions{Enabled: true}, InterruptExistConnections: true,
		})
		require.NoError(t, err)
		urlGroup := raw.(*group.URLTest)
		require.NoError(t, urlGroup.Start(adapter.StartStateStart, nil))
		manager.outbounds = append(manager.outbounds, urlGroup)
		return urlGroup
	}
	inner := newGroup("inner", "a", "b", "c")
	outer := newGroup("outer", "inner")
	for _, leaf := range []adapter.Outbound{a, b, c} {
		history.Store(leaf, "", &adapter.URLTestHistory{Time: time.Now(), Delay: 30})
	}
	scope := adapter.NewScope(ctx, log.NewNOPFactory().Logger())
	t.Cleanup(func() { _ = scope.Close() })
	require.NoError(t, inner.Start(adapter.StartStateStarted, scope))
	require.NoError(t, outer.Start(adapter.StartStateStarted, scope))
	require.Eventually(t, func() bool {
		return inner.Selected(N.NetworkTCP) == a && inner.Selected(N.NetworkUDP) == b && outer.Selected(N.NetworkTCP) == inner
	}, time.Second, time.Millisecond)
	resolve := func(network string, expected adapter.Outbound) connectionAttachers {
		chain, attachers, err := resolveOutbound(outer, &adapter.InboundContext{Network: network})
		require.NoError(t, err)
		require.Equal(t, []adapter.Outbound{outer, inner, expected}, chain)
		return attachers
	}
	register := func(attachers connectionAttachers, closer io.Closer) {
		detach, err := registerInterrupt(attachers, closer, nil)
		require.NoError(t, err)
		t.Cleanup(func() { detach(nil) })
	}
	tcp := new(routeInterruptCloser)
	register(resolve(N.NetworkTCP, a), tcp)
	oldUDP := resolve(N.NetworkUDP, b)
	packet := new(routeInterruptCloser)
	register(oldUDP, packet)
	flow := &flowInterrupter{attachers: oldUDP}
	established := &multiFlowTracker{trackers: []tun.FlowTracker{flow}}
	flowClosed := false
	established.AttachFlow(interruptTestFlowHandle(func() {
		flowClosed = true
		established.CloseFlow(tun.FlowCloseReset)
	}))

	history.Store(b, "", nil)
	require.Eventually(t, func() bool { return packet.closed.Load() }, time.Second, time.Millisecond)
	require.True(t, flowClosed)
	require.False(t, tcp.closed.Load())
	newUDP := new(routeInterruptCloser)
	register(resolve(N.NetworkUDP, c), newUDP)
	history.Store(b, "", &adapter.URLTestHistory{Time: time.Now(), Delay: 30})
	require.Eventually(t, func() bool { return newUDP.closed.Load() }, time.Second, time.Millisecond)
	require.False(t, tcp.closed.Load())
	require.Same(t, b, inner.Selected(N.NetworkUDP))
	_, err := registerInterrupt(oldUDP, new(routeInterruptCloser), nil)
	require.ErrorIs(t, err, net.ErrClosed)

	late := &multiFlowTracker{trackers: []tun.FlowTracker{&flowInterrupter{attachers: oldUDP}}}
	done := make(chan struct{})
	go late.AttachFlow(interruptTestFlowHandle(func() {
		late.CloseFlow(tun.FlowCloseReset)
		close(done)
	}))
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("late flow registration did not close")
	}
}

type routeIPOnlyLeaf struct{ stubRouteLeafOutbound }

func (*routeIPOnlyLeaf) IPOnly(metadata *adapter.InboundContext) bool {
	return metadata.Network == N.NetworkUDP
}

func TestRouteOnlyUsesSelectedLeaf(t *testing.T) {
	leaf := new(routeIPOnlyLeaf)
	leaf.Adapter = outbound.NewAdapter("stub", "leaf", []string{N.NetworkTCP, N.NetworkUDP}, nil)
	manager := &stubRouteOutboundManager{outbounds: []adapter.Outbound{leaf}}
	ctx := service.ContextWithDefaultRegistry(context.Background())
	service.MustRegister[adapter.OutboundManager](ctx, manager)
	var selected adapter.Outbound = leaf
	for _, tag := range []string{"inner", "outer"} {
		raw, err := group.NewSelector(ctx, nil, log.NewNOPFactory().Logger(), tag, option.SelectorOutboundOptions{
			Outbounds: []option.OutboundReference{{Tag: selected.Tag()}},
		})
		require.NoError(t, err)
		require.NoError(t, raw.(*group.Selector).Start(adapter.StartStateStart, nil))
		manager.outbounds = append(manager.outbounds, raw)
		selected = raw
	}
	addresses := []netip.Addr{netip.MustParseAddr("192.0.2.1")}
	for _, network := range []string{N.NetworkTCP, N.NetworkUDP} {
		for _, routeOnly := range []bool{false, true} {
			metadata := &adapter.InboundContext{
				Network:                       network,
				DestinationAddresses:          addresses,
				DestinationAddressesRouteOnly: routeOnly,
			}
			chain, _, err := resolveOutbound(selected, metadata)
			require.NoError(t, err)
			require.Same(t, leaf, chain[len(chain)-1])
			if routeOnly && network == N.NetworkTCP {
				require.Nil(t, metadata.DestinationAddresses)
			} else {
				require.Equal(t, addresses, metadata.DestinationAddresses)
			}
		}
	}
}
