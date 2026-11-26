package group

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/interrupt"
	"github.com/sagernet/sing-box/common/urltest"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

type interruptTestStream struct {
	net.Conn
	closed atomic.Bool
	closes atomic.Int32
}

func (s *interruptTestStream) Close() error {
	s.closed.Store(true)
	s.closes.Add(1)
	return nil
}

type interruptTestPacket struct {
	net.PacketConn
	closed atomic.Bool
}

func (s *interruptTestPacket) Close() error {
	s.closed.Store(true)
	return nil
}

func TestURLTestInterruptsOnlyThePreviousMemberAndNetwork(t *testing.T) {
	for _, test := range []struct {
		name              string
		external          bool
		interruptExternal bool
	}{
		{"internal", false, false},
		{"external-preserved", true, false},
		{"external-interrupted", true, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			a := newStubOutbound("a", N.NetworkTCP)
			b, c := newStubOutbound("b"), newStubOutbound("c")
			tcp, udpDial := new(interruptTestStream), new(interruptTestStream)
			udp, nextUDP := new(interruptTestPacket), new(interruptTestPacket)
			a.dialFunc = func(context.Context, string, M.Socksaddr) (net.Conn, error) { return tcp, nil }
			b.dialFunc = func(context.Context, string, M.Socksaddr) (net.Conn, error) { return udpDial, nil }
			b.listenFunc = func(context.Context, M.Socksaddr) (net.PacketConn, error) { return udp, nil }
			c.listenFunc = func(context.Context, M.Socksaddr) (net.PacketConn, error) { return nextUDP, nil }
			history := urltest.NewHistoryStorage()
			ctx := newTestContext(t, newStubOutboundManager(a, b, c), history)
			u := newStartedURLTest(t, ctx, "group", option.URLTestOutboundOptions{
				Outbounds:                 []option.OutboundReference{{Tag: "a"}, {Tag: "b"}, {Tag: "c"}},
				Fallback:                  &option.URLTestFallbackOptions{Enabled: true},
				InterruptExistConnections: test.interruptExternal,
			})
			u.group.fallbackProbeInterval = time.Hour
			storeDelay(history, a, 10)
			storeDelay(history, b, 20)
			storeDelay(history, c, 30)
			u.group.performUpdateCheck()
			ctx = interrupt.ContextWithIsExternalConnection(ctx, test.external)
			stream, err := u.DialContext(ctx, N.NetworkTCP, M.Socksaddr{})
			require.NoError(t, err)
			defer stream.Close()
			udpStream, err := u.DialContext(ctx, N.NetworkUDP, M.Socksaddr{})
			require.NoError(t, err)
			defer udpStream.Close()
			packet, err := u.ListenPacket(ctx, M.Socksaddr{})
			require.NoError(t, err)
			defer packet.Close()

			deleteDelay(history, b)
			u.group.performUpdateCheck()
			require.Same(t, a, u.Selected(N.NetworkTCP))
			require.Same(t, c, u.Selected(N.NetworkUDP))
			shouldClose := !test.external || test.interruptExternal
			require.Equal(t, shouldClose, udp.closed.Load())
			require.Equal(t, shouldClose, udpDial.closed.Load())
			require.False(t, tcp.closed.Load())

			newPacket, err := u.ListenPacket(ctx, M.Socksaddr{})
			require.NoError(t, err)
			defer newPacket.Close()
			deleteDelay(history, a)
			u.group.performUpdateCheck()
			require.Same(t, c, u.Selected(N.NetworkTCP))
			require.Equal(t, shouldClose, tcp.closed.Load())
			require.False(t, nextUDP.closed.Load())
		})
	}
}

func TestURLTestLateDialAcrossReselection(t *testing.T) {
	a, b := newStubOutbound("a"), newStubOutbound("b")
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, newStubOutboundManager(a, b), history)
	u := newStartedURLTest(t, ctx, "group", option.URLTestOutboundOptions{
		Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}}, Fallback: &option.URLTestFallbackOptions{Enabled: true},
	})
	u.group.fallbackProbeInterval = time.Hour
	storeDelay(history, a, 10)
	storeDelay(history, b, 20)
	u.group.performUpdateCheck()
	old, current := new(interruptTestStream), new(interruptTestStream)
	started, release := make(chan struct{}), make(chan struct{})
	var pending atomic.Bool
	a.dialFunc = func(context.Context, string, M.Socksaddr) (net.Conn, error) {
		if pending.CompareAndSwap(false, true) {
			close(started)
			<-release
			return old, nil
		}
		return current, nil
	}
	result := make(chan error, 1)
	go func() {
		_, err := u.DialContext(ctx, N.NetworkTCP, M.Socksaddr{})
		result <- err
	}()
	<-started
	deleteDelay(history, a)
	u.group.performUpdateCheck()
	storeDelay(history, a, 10)
	u.group.performUpdateCheck()
	conn, err := u.DialContext(ctx, N.NetworkTCP, M.Socksaddr{})
	close(release)
	require.NoError(t, err)
	defer conn.Close()
	require.ErrorIs(t, <-result, net.ErrClosed)
	require.True(t, old.closed.Load())
	require.False(t, current.closed.Load())
}

func TestURLTestSharedLeafSurvivesNestedHandoff(t *testing.T) {
	b, c, d := newStubOutbound("b"), newStubOutbound("c"), newStubOutbound("d")
	manager := newStubOutboundManager(b, c, d)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)
	newSelector := func(tag string, members ...string) *Selector {
		raw, err := NewSelector(ctx, nil, log.NewNOPFactory().Logger(), tag, option.SelectorOutboundOptions{Outbounds: common.Map(members, func(tag string) option.OutboundReference { return option.OutboundReference{Tag: tag} })})
		require.NoError(t, err)
		selector := raw.(*Selector)
		require.NoError(t, selector.Start(adapter.StartStateStart, nil))
		manager.Add(selector)
		return selector
	}
	x, y := newSelector("x", "c", "b"), newSelector("y", "d", "b", "c")
	u := newStartedURLTest(t, ctx, "auto", option.URLTestOutboundOptions{
		Outbounds: []option.OutboundReference{{Tag: "y"}, {Tag: "x"}}, Fallback: &option.URLTestFallbackOptions{Enabled: true}, InterruptExistConnections: true,
	})
	manager.Add(u)
	u.group.fallbackProbeInterval = time.Hour
	u.group.testFunc = func(_ context.Context, _ string, leaf N.Dialer) (uint16, error) {
		switch leaf {
		case b:
			return 10, nil
		case c:
			return 20, nil
		}
		return 0, errors.New("unavailable")
	}
	storeDelay(history, b, 10)
	storeDelay(history, c, 20)
	u.group.performUpdateCheck()
	require.Same(t, x, u.Selected(N.NetworkTCP))
	u.group.startUpdates()
	ctx = interrupt.ContextWithIsExternalConnection(ctx, true)
	dial := func(leaf *stubOutbound) *interruptTestStream {
		stream := new(interruptTestStream)
		leaf.dialFunc = func(context.Context, string, M.Socksaddr) (net.Conn, error) { return stream, nil }
		conn, err := u.DialContext(ctx, N.NetworkTCP, M.Socksaddr{})
		require.NoError(t, err)
		t.Cleanup(func() {
			conn.Close()
			require.EqualValues(t, 1, stream.closes.Load())
		})
		return stream
	}
	oldC := dial(c)
	x.selected.Store(b)
	sharedB := dial(b)
	resolve := func(member adapter.Outbound) adapter.Outbound { return selectedOutbound(member, N.NetworkTCP, false) }
	leaf, attach := u.SelectForConnection(N.NetworkTCP, resolve)
	require.Same(t, b, leaf)
	require.True(t, y.SelectOutbound("b"))
	require.Eventually(t, func() bool { return u.Selected(N.NetworkTCP) == y }, time.Second, time.Millisecond)
	require.EqualValues(t, 1, oldC.closes.Load())
	require.False(t, sharedB.closed.Load())
	lateB := new(interruptTestStream)
	detach := attach(lateB)
	require.NotNil(t, detach)
	defer detach()
	newB := dial(b)
	require.True(t, y.SelectOutbound("c"))
	require.Eventually(t, func() bool { return sharedB.closed.Load() }, time.Second, time.Millisecond)
	require.Same(t, y, u.Selected(N.NetworkTCP))
	require.True(t, lateB.closed.Load())
	require.True(t, newB.closed.Load())
	require.False(t, dial(c).closed.Load())
	require.Nil(t, attach(new(interruptTestStream)))
}
