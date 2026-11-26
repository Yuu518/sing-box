package group

import (
	"errors"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/urltest"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/json/badoption"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

func TestFallbackMaxDelayRequiresIndependentMeasurements(t *testing.T) {
	a, b, c := newStubOutbound("a"), newStubOutbound("b"), newStubOutbound("c")
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, newStubOutboundManager(a, b, c), history)
	u := newStartedURLTest(t, ctx, "group", option.URLTestOutboundOptions{
		Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}, {Tag: "c"}},
		Fallback: &option.URLTestFallbackOptions{
			Enabled: true, MaxDelay: badoption.Duration(100 * time.Millisecond),
		},
	})
	probe := func(outbound adapter.Outbound, delay uint16) {
		probeDelay(t, history, outbound, delay, nil)
		u.group.performUpdateCheck()
	}
	probe(a, 99)
	probe(b, 70)
	probe(c, 60)
	for _, delay := range []uint16{101, 99, 101, 99, 101} {
		probe(a, delay)
		probe(b, 70)
		probe(c, 60)
		u.group.performUpdateCheck()
		require.Same(t, a, u.Selected(N.NetworkTCP))
	}
	probe(a, 102)
	require.Same(t, b, u.Selected(N.NetworkTCP))
	for _, delay := range []uint16{100, 101, 99} {
		probe(a, delay)
		require.Same(t, b, u.Selected(N.NetworkTCP))
	}
	probe(a, 100)
	require.Same(t, a, u.Selected(N.NetworkTCP))

	err := errors.New("unavailable")
	probeDelay(t, history, a, 0, err)
	u.group.performUpdateCheck()
	require.Same(t, b, u.Selected(N.NetworkTCP))
	probe(a, 99)
	require.Same(t, a, u.Selected(N.NetworkTCP))
}

func TestFallbackMaxDelaySelectsConfirmedCandidate(t *testing.T) {
	a, b, c := newStubOutbound("a"), newStubOutbound("b"), newStubOutbound("c")
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, newStubOutboundManager(a, b, c), history)
	u := newStartedURLTest(t, ctx, "group", option.URLTestOutboundOptions{
		Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}, {Tag: "c"}},
		Fallback: &option.URLTestFallbackOptions{
			Enabled: true, MaxDelay: badoption.Duration(100 * time.Millisecond),
		},
	})
	storeDelay(history, a, 110)
	storeDelay(history, b, 110)
	storeDelay(history, c, 70)
	u.group.performUpdateCheck()
	require.Same(t, c, u.Selected(N.NetworkTCP))

	storeDelay(history, b, 90)
	u.group.performUpdateCheck()
	require.Same(t, c, u.Selected(N.NetworkTCP))
	storeDelay(history, a, 99)
	storeDelay(history, b, 90)
	u.group.performUpdateCheck()
	require.Same(t, b, u.Selected(N.NetworkTCP))
	u.group.performUpdateCheck()
	require.Same(t, b, u.Selected(N.NetworkUDP))
	storeDelay(history, a, 99)
	u.group.performUpdateCheck()
	require.Same(t, a, u.Selected(N.NetworkTCP))
}
