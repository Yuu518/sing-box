package group

import (
	"errors"
	"testing"
	"time"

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
		Outbounds: []string{"a", "b", "c"},
		Fallback: &option.URLTestFallbackOptions{
			Enabled: true, MaxDelay: badoption.Duration(100 * time.Millisecond),
		},
	})
	probe := func(tag string, delay uint16) {
		applied, _ := history.FinishProbe(tag, history.BeginProbe(), delay, nil)
		require.True(t, applied)
		u.PerformUpdateCheck()
	}
	probe("a", 99)
	probe("b", 70)
	probe("c", 60)
	for _, delay := range []uint16{101, 99, 101, 99, 101} {
		probe("a", delay)
		probe("b", 70)
		probe("c", 60)
		u.PerformUpdateCheck()
		require.Same(t, a, u.Selected(N.NetworkTCP))
	}
	probe("a", 102)
	require.Same(t, b, u.Selected(N.NetworkTCP))
	for _, delay := range []uint16{100, 101, 99} {
		probe("a", delay)
		require.Same(t, b, u.Selected(N.NetworkTCP))
	}
	probe("a", 100)
	require.Same(t, a, u.Selected(N.NetworkTCP))

	err := errors.New("unavailable")
	applied, _ := history.FinishProbe("a", history.BeginProbe(), 0, err)
	require.True(t, applied)
	u.ReportFailure("a")
	require.Same(t, b, u.Selected(N.NetworkTCP))
	probe("a", 99)
	require.Same(t, a, u.Selected(N.NetworkTCP))
}

func TestFallbackMaxDelaySelectsConfirmedCandidate(t *testing.T) {
	a, b, c := newStubOutbound("a"), newStubOutbound("b"), newStubOutbound("c")
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, newStubOutboundManager(a, b, c), history)
	u := newStartedURLTest(t, ctx, "group", option.URLTestOutboundOptions{
		Outbounds: []string{"a", "b", "c"},
		Fallback: &option.URLTestFallbackOptions{
			Enabled: true, MaxDelay: badoption.Duration(100 * time.Millisecond),
		},
	})
	storeDelay(history, "a", 110)
	storeDelay(history, "b", 110)
	storeDelay(history, "c", 70)
	u.PerformUpdateCheck()
	require.Same(t, c, u.Selected(N.NetworkTCP))

	storeDelay(history, "b", 90)
	u.PerformUpdateCheck()
	require.Same(t, c, u.Selected(N.NetworkTCP))
	storeDelay(history, "a", 99)
	storeDelay(history, "b", 90)
	u.PerformUpdateCheck()
	require.Same(t, b, u.Selected(N.NetworkTCP))
	u.PerformUpdateCheck()
	require.Same(t, b, u.Selected(N.NetworkUDP))
	storeDelay(history, "a", 99)
	u.PerformUpdateCheck()
	require.Same(t, a, u.Selected(N.NetworkTCP))
}
