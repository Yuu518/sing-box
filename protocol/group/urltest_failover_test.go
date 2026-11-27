package group

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/outbound"
	"github.com/sagernet/sing-box/common/interrupt"
	"github.com/sagernet/sing-box/common/urltest"
	"github.com/sagernet/sing-box/option"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

type stubGenericGroup struct {
	outbound.Adapter
	selected       adapter.Outbound
	interruptGroup *interrupt.Group
	attached       atomic.Int32
}

func (g *stubGenericGroup) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	return g.selected.DialContext(ctx, network, destination)
}

func (g *stubGenericGroup) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	return g.selected.ListenPacket(ctx, destination)
}

func (g *stubGenericGroup) All() []string {
	return []string{g.selected.Tag()}
}

func (g *stubGenericGroup) Member(tag string) (adapter.Outbound, bool) {
	if tag == g.selected.Tag() {
		return g.selected, true
	}
	return nil, false
}

func (g *stubGenericGroup) Selected(network string) adapter.Outbound {
	return g.selected
}

func (g *stubGenericGroup) SelectedTag(network string) string {
	return g.selected.Tag()
}

func (g *stubGenericGroup) AttachConnection(closer io.Closer) func() {
	g.attached.Add(1)
	remove := g.interruptGroup.Add(closer, true)
	return func() {
		g.attached.Add(-1)
		remove()
	}
}

type closeTrackingConn struct {
	net.Conn
	closed *atomic.Bool
}

func (c *closeTrackingConn) Close() error {
	c.closed.Store(true)
	return c.Conn.Close()
}

func waitProbesIdle(t *testing.T, u *URLTest) {
	t.Helper()
	require.Eventually(t, func() bool {
		u.group.probeAccess.Lock()
		defer u.group.probeAccess.Unlock()
		return len(u.group.probing) == 0
	}, time.Second, time.Millisecond)
}

func TestFallbackColdStartSkipsLeavesPendingInBatch(t *testing.T) {
	a, b := newStubOutbound("a"), newStubOutbound("b")
	manager := newStubOutboundManager(a, b)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)
	u := newStartedURLTest(t, ctx, "fb", option.URLTestOutboundOptions{
		Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}}, Fallback: &option.URLTestFallbackOptions{Enabled: true},
	})
	started, release := make(chan struct{}, 2), make(chan struct{})
	u.group.testFunc = func(ctx context.Context, link string, leaf N.Dialer) (uint16, error) {
		started <- struct{}{}
		<-release
		return 0, errors.New("unavailable")
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		u.group.CheckOutbounds(ctx, false)
	}()
	<-started
	<-started
	require.Empty(t, u.group.fallbackRecoveryTargets())
	close(release)
	<-done
	require.Len(t, u.group.fallbackRecoveryTargets(), 2)
}

func TestURLTestProbeConcurrencyIsBounded(t *testing.T) {
	a, b, c := newStubOutbound("a"), newStubOutbound("b"), newStubOutbound("c")
	manager := newStubOutboundManager(a, b, c)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)
	u := newStartedURLTest(t, ctx, "group", option.URLTestOutboundOptions{Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}, {Tag: "c"}}})
	u.group.probeSlots = make(chan struct{}, 1)
	var inFlight, maxInFlight atomic.Int32
	release := make(chan struct{})
	u.group.testFunc = func(ctx context.Context, link string, leaf N.Dialer) (uint16, error) {
		current := inFlight.Add(1)
		defer inFlight.Add(-1)
		for {
			previous := maxInFlight.Load()
			if current <= previous || maxInFlight.CompareAndSwap(previous, current) {
				break
			}
		}
		select {
		case <-release:
		case <-ctx.Done():
		}
		return 10, nil
	}
	for _, leaf := range []adapter.Outbound{a, b, c} {
		u.group.startProbe(leaf, false, u.group)
	}
	require.Eventually(t, func() bool { return inFlight.Load() == 1 }, time.Second, time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	require.EqualValues(t, 1, maxInFlight.Load())
	close(release)
	waitProbesIdle(t, u)
	require.EqualValues(t, 1, maxInFlight.Load())
	for _, leaf := range []adapter.Outbound{a, b, c} {
		require.NotNil(t, history.LoadLatest(leaf))
	}
}

func TestURLTestPrunesExpiredFailoverStates(t *testing.T) {
	a := newStubOutbound("a")
	manager := newStubOutboundManager(a)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)
	u := newStartedURLTest(t, ctx, "group", option.URLTestOutboundOptions{Outbounds: []option.OutboundReference{{Tag: "a"}}})
	u.group.recordProbeFailure(a)
	u.group.recordConnectionFailure(a, M.ParseSocksaddr("example.org:443"))
	u.group.probeAccess.Lock()
	u.group.connectionFailures[a].first = time.Now().Add(-u.group.failoverWindow - time.Second)
	u.group.lastVerifyProbe[a] = time.Now().Add(-u.group.verifyProbeCooldown)
	u.group.probeAccess.Unlock()
	u.group.pruneFailoverStates()
	u.group.probeAccess.Lock()
	defer u.group.probeAccess.Unlock()
	require.Contains(t, u.group.fallbackStates, adapter.Outbound(a))
	require.Empty(t, u.group.connectionFailures)
	require.Empty(t, u.group.lastVerifyProbe)
}

func TestURLTestDialThroughGenericGroupKeepsConnectionTracked(t *testing.T) {
	a := newStubOutbound("a")
	var closed atomic.Bool
	a.dialFunc = func(context.Context, string, M.Socksaddr) (net.Conn, error) {
		conn, _ := net.Pipe()
		return &closeTrackingConn{Conn: conn, closed: &closed}, nil
	}
	generic := &stubGenericGroup{
		Adapter:        outbound.NewAdapter("stub-group", "generic", []string{N.NetworkTCP, N.NetworkUDP}, []string{"a"}),
		selected:       a,
		interruptGroup: interrupt.NewGroup(),
	}
	manager := newStubOutboundManager(a, generic)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)
	u := newStartedURLTest(t, ctx, "group", option.URLTestOutboundOptions{Outbounds: []option.OutboundReference{{Tag: "generic"}}})
	storeDelay(history, a, 10)
	u.group.performUpdateCheck()

	conn, err := u.DialContext(ctx, N.NetworkTCP, M.ParseSocksaddr("example.org:443"))
	require.NoError(t, err)
	require.EqualValues(t, 1, generic.attached.Load())
	u.group.performUpdateCheck()
	require.False(t, closed.Load())

	generic.interruptGroup.Interrupt(true)
	require.True(t, closed.Load())
	require.NoError(t, conn.Close())
	require.EqualValues(t, 0, generic.attached.Load())
}

func TestURLTestRepeatedConnectionFailuresSwitchBeforeProbe(t *testing.T) {
	a, b := newStubOutbound("a"), newStubOutbound("b")
	manager := newStubOutboundManager(a, b)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)
	u := newStartedURLTest(t, ctx, "fb", option.URLTestOutboundOptions{
		Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}}, Fallback: &option.URLTestFallbackOptions{Enabled: true},
	})
	manager.Add(u)
	storeDelay(history, a, 10)
	storeDelay(history, b, 50)
	u.group.performUpdateCheck()
	require.Same(t, a, u.Selected(N.NetworkTCP))

	release := make(chan struct{})
	u.group.testFunc = func(ctx context.Context, link string, leaf N.Dialer) (uint16, error) {
		select {
		case <-release:
		case <-ctx.Done():
		}
		return 15, nil
	}
	for range 3 {
		u.CheckOutbound(a, N.NetworkTCP, M.ParseSocksaddr("one.example:443"))
	}
	require.Same(t, a, u.Selected(N.NetworkTCP))
	u.CheckOutbound(a, N.NetworkTCP, M.ParseSocksaddr("two.example:443"))
	require.Same(t, a, u.Selected(N.NetworkTCP))
	u.CheckOutbound(a, N.NetworkTCP, M.ParseSocksaddr("three.example:443"))
	require.True(t, unavailable(history.LoadResult(a, "")))
	require.Same(t, b, u.Selected(N.NetworkTCP))
	require.Same(t, b, u.Selected(N.NetworkUDP))

	close(release)
	waitProbesIdle(t, u)
	require.Same(t, a, u.Selected(N.NetworkTCP))
	require.Same(t, a, u.Selected(N.NetworkUDP))
}

func TestURLTestConnectionFailuresAfterVerifiedProbeKeepOutbound(t *testing.T) {
	a, b := newStubOutbound("a"), newStubOutbound("b")
	manager := newStubOutboundManager(a, b)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)
	u := newStartedURLTest(t, ctx, "group", option.URLTestOutboundOptions{Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}}})
	manager.Add(u)
	storeDelay(history, a, 10)
	storeDelay(history, b, 100)
	u.group.performUpdateCheck()
	require.Same(t, a, u.Selected(N.NetworkTCP))
	var probes atomic.Int32
	u.group.testFunc = func(ctx context.Context, link string, leaf N.Dialer) (uint16, error) {
		probes.Add(1)
		return 10, nil
	}
	u.CheckOutbound(a, N.NetworkTCP, M.ParseSocksaddr("zero.example:443"))
	waitProbesIdle(t, u)
	require.EqualValues(t, 1, probes.Load())

	for _, host := range []string{"one", "two", "three"} {
		u.CheckOutbound(a, N.NetworkTCP, M.ParseSocksaddr(host+".example:443"))
	}
	require.False(t, unavailable(history.LoadResult(a, "")))
	require.Same(t, a, u.Selected(N.NetworkTCP))

	u.group.probeAccess.Lock()
	u.group.lastVerifySuccess[a] = time.Now().Add(-u.group.failoverWindow - time.Second)
	u.group.probeAccess.Unlock()
	for _, host := range []string{"four", "five", "six"} {
		u.CheckOutbound(a, N.NetworkTCP, M.ParseSocksaddr(host+".example:443"))
	}
	require.EqualValues(t, 1, probes.Load())
	require.True(t, unavailable(history.LoadResult(a, "")))
	require.Same(t, b, u.Selected(N.NetworkTCP))
}

func testerTimer(u *URLTest) *time.Timer {
	u.group.access.Lock()
	defer u.group.access.Unlock()
	return u.group.timer
}

func TestFallbackRecoveryProbesRunOnTesterTimer(t *testing.T) {
	a, b := newStubOutbound("a"), newStubOutbound("b")
	manager := newStubOutboundManager(a, b)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)
	u := newStartedURLTest(t, ctx, "fb", option.URLTestOutboundOptions{
		Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}}, Fallback: &option.URLTestFallbackOptions{Enabled: true},
	})
	u.group.fallbackProbeInterval = 10 * time.Millisecond
	var probes atomic.Int32
	u.group.testFunc = func(ctx context.Context, link string, leaf N.Dialer) (uint16, error) {
		if leaf == a {
			probes.Add(1)
		}
		return 0, errors.New("unavailable")
	}
	history.MarkConnectionFailure(a)
	storeDelay(history, b, 50)
	u.group.performUpdateCheck()
	require.Same(t, b, u.Selected(N.NetworkTCP))
	require.Nil(t, testerTimer(u))
	time.Sleep(30 * time.Millisecond)
	require.Zero(t, probes.Load())

	u.group.Touch()
	require.NotNil(t, testerTimer(u))
	require.Eventually(t, func() bool { return probes.Load() >= 2 }, time.Second, time.Millisecond)
	require.NoError(t, u.group.Close())
	require.Nil(t, testerTimer(u))
}

func TestURLTestVerifyProbeCooldown(t *testing.T) {
	a := newStubOutbound("a")
	manager := newStubOutboundManager(a)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)
	u := newStartedURLTest(t, ctx, "group", option.URLTestOutboundOptions{Outbounds: []option.OutboundReference{{Tag: "a"}}})
	storeDelay(history, a, 10)
	u.group.performUpdateCheck()
	var probes atomic.Int32
	u.group.testFunc = func(ctx context.Context, link string, leaf N.Dialer) (uint16, error) {
		probes.Add(1)
		return 10, nil
	}
	destination := M.ParseSocksaddr("blocked.example:443")
	u.CheckOutbound(a, N.NetworkTCP, destination)
	waitProbesIdle(t, u)
	require.EqualValues(t, 1, probes.Load())

	for range 5 {
		u.CheckOutbound(a, N.NetworkTCP, destination)
	}
	waitProbesIdle(t, u)
	require.EqualValues(t, 1, probes.Load())

	u.group.probeAccess.Lock()
	u.group.lastVerifyProbe[a] = time.Now().Add(-u.group.verifyProbeCooldown)
	u.group.probeAccess.Unlock()
	u.CheckOutbound(a, N.NetworkTCP, destination)
	waitProbesIdle(t, u)
	require.EqualValues(t, 2, probes.Load())
}

func TestURLTestVerifyProbeUpdatesSelection(t *testing.T) {
	a, b := newStubOutbound("a"), newStubOutbound("b")
	manager := newStubOutboundManager(a, b)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)
	u := newStartedURLTest(t, ctx, "group", option.URLTestOutboundOptions{Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}}})
	u.group.verifyProbeCooldown = 0
	storeDelay(history, a, 10)
	storeDelay(history, b, 100)
	u.group.performUpdateCheck()
	require.Same(t, a, u.Selected(N.NetworkTCP))
	var delay atomic.Uint32
	u.group.testFunc = func(ctx context.Context, link string, leaf N.Dialer) (uint16, error) {
		return uint16(delay.Load()), nil
	}

	delay.Store(20)
	u.CheckOutbound(a, N.NetworkTCP, M.ParseSocksaddr("blocked.example:443"))
	waitProbesIdle(t, u)
	require.EqualValues(t, 20, history.LoadLatest(a).Delay)
	require.Same(t, a, u.Selected(N.NetworkTCP))

	delay.Store(300)
	u.CheckOutbound(a, N.NetworkTCP, M.ParseSocksaddr("blocked.example:443"))
	waitProbesIdle(t, u)
	require.Same(t, b, u.Selected(N.NetworkTCP))
}

func TestURLTestVerifyProbeAllowsRegularTestTimeout(t *testing.T) {
	a, b := newStubOutbound("a"), newStubOutbound("b")
	manager := newStubOutboundManager(a, b)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)
	u := newStartedURLTest(t, ctx, "group", option.URLTestOutboundOptions{Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}}})
	u.group.probeTimeout = 10 * time.Millisecond
	u.group.verifyProbeTimeout = time.Second
	storeDelay(history, a, 10)
	storeDelay(history, b, 100)
	u.group.performUpdateCheck()
	u.group.testFunc = func(ctx context.Context, link string, leaf N.Dialer) (uint16, error) {
		select {
		case <-time.After(50 * time.Millisecond):
			return 50, nil
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	u.CheckOutbound(a, N.NetworkTCP, M.ParseSocksaddr("blocked.example:443"))
	waitProbesIdle(t, u)
	require.False(t, unavailable(history.LoadResult(a, "")))
	require.EqualValues(t, 50, history.LoadLatest(a).Delay)
	require.Same(t, a, u.Selected(N.NetworkTCP))
}

func TestFallbackProbeLoopWaitsForBackoff(t *testing.T) {
	a, b := newStubOutbound("a"), newStubOutbound("b")
	manager := newStubOutboundManager(a, b)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)
	u := newStartedURLTest(t, ctx, "fb", option.URLTestOutboundOptions{
		Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}}, Fallback: &option.URLTestFallbackOptions{Enabled: true},
	})
	u.group.fallbackProbeInterval = time.Hour
	var probes atomic.Int32
	u.group.testFunc = func(ctx context.Context, link string, leaf N.Dialer) (uint16, error) {
		probes.Add(1)
		return 0, errors.New("unavailable")
	}
	history.MarkConnectionFailure(a)
	storeDelay(history, b, 50)
	u.group.performUpdateCheck()

	u.group.probeAccess.Lock()
	u.group.fallbackProbeStateLocked(a).nextProbe = time.Now().Add(3 * time.Hour)
	u.group.probeAccess.Unlock()
	wait := u.group.probeFallbackTargets(u.group.fallbackRecoveryTargets())
	require.Greater(t, wait, 2*time.Hour)
	require.Zero(t, probes.Load())

	// A selection change wakes a loop that is waiting out a long backoff.
	u.group.Touch()
	timer := testerTimer(u)
	require.NotNil(t, timer)
	u.group.access.Lock()
	timer.Reset(wait)
	u.group.wakeAt = time.Now().Add(wait)
	u.group.access.Unlock()
	u.group.performUpdateCheck()
	u.group.access.Lock()
	wakeIn := time.Until(u.group.wakeAt)
	u.group.access.Unlock()
	require.LessOrEqual(t, wakeIn, u.group.fallbackProbeInterval)

	u.group.probeAccess.Lock()
	u.group.fallbackStates[a].nextProbe = time.Time{}
	u.group.probeAccess.Unlock()
	require.Equal(t, u.group.fallbackProbeInterval, u.group.probeFallbackTargets(u.group.fallbackRecoveryTargets()))
	require.Eventually(t, func() bool { return probes.Load() >= 1 }, time.Second, time.Millisecond)
}

func TestURLTestConnectionSelectionRunsConcurrentlyButExcludesUpdates(t *testing.T) {
	a, b := newStubOutbound("a"), newStubOutbound("b")
	manager := newStubOutboundManager(a, b)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)
	u := newStartedURLTest(t, ctx, "group", option.URLTestOutboundOptions{
		Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}}, InterruptExistConnections: true,
	})
	storeDelay(history, a, 10)
	storeDelay(history, b, 100)
	u.group.performUpdateCheck()
	require.Same(t, a, u.Selected(N.NetworkTCP))

	entered, release := make(chan struct{}), make(chan struct{})
	blocked := make(chan adapter.Outbound)
	go func() {
		leaf, _ := u.SelectForConnection(N.NetworkTCP, func(member adapter.Outbound) adapter.Outbound {
			close(entered)
			<-release
			return member
		})
		blocked <- leaf
	}()
	<-entered

	selected := make(chan adapter.Outbound)
	go func() {
		leaf, _ := u.SelectForConnection(N.NetworkTCP, func(member adapter.Outbound) adapter.Outbound { return member })
		selected <- leaf
	}()
	select {
	case leaf := <-selected:
		require.Same(t, a, leaf)
	case <-time.After(time.Second):
		t.Fatal("connection selection waited for another connection")
	}

	storeDelay(history, a, 500)
	updated := make(chan struct{})
	go func() {
		u.group.performUpdateCheck()
		close(updated)
	}()
	select {
	case <-updated:
		t.Fatal("selection changed while a connection was still resolving")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	require.Same(t, a, <-blocked)
	<-updated
	require.Same(t, b, u.Selected(N.NetworkTCP))
	u.group.connectionAccess.Lock()
	defer u.group.connectionAccess.Unlock()
	for key := range u.group.connectionGroups {
		require.NotSame(t, a, key.leaf)
	}
}

func TestURLTestUDPFailuresOnlyStartHealthCheck(t *testing.T) {
	a, b := newStubOutbound("a"), newStubOutbound("b")
	manager := newStubOutboundManager(a, b)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)
	u := newStartedURLTest(t, ctx, "group", option.URLTestOutboundOptions{Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}}})
	storeDelay(history, a, 10)
	storeDelay(history, b, 50)
	u.group.performUpdateCheck()
	release := make(chan struct{})
	u.group.testFunc = func(ctx context.Context, link string, leaf N.Dialer) (uint16, error) {
		<-release
		return 10, nil
	}
	for _, host := range []string{"one", "two", "three"} {
		u.CheckOutbound(a, N.NetworkUDP, M.ParseSocksaddr(host+".example:443"))
	}
	require.False(t, unavailable(history.LoadResult(a, "")))
	require.Same(t, a, u.Selected(N.NetworkUDP))
	u.group.probeAccess.Lock()
	_, probing := u.group.probing[a]
	u.group.probeAccess.Unlock()
	require.True(t, probing, "a UDP failure still verifies the outbound")
	close(release)
	waitProbesIdle(t, u)
	require.Same(t, a, u.Selected(N.NetworkTCP))
}

func TestURLTestForcedTestRunsAfterUnforcedBatch(t *testing.T) {
	a, b := newStubOutbound("a"), newStubOutbound("b")
	manager := newStubOutboundManager(a, b)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)
	u := newStartedURLTest(t, ctx, "group", option.URLTestOutboundOptions{Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}}})
	storeDelay(history, a, 10)
	started, release := make(chan struct{}), make(chan struct{})
	var startOnce sync.Once
	var testedA atomic.Int32
	u.group.testFunc = func(ctx context.Context, link string, leaf N.Dialer) (uint16, error) {
		if leaf == a {
			testedA.Add(1)
			return 20, nil
		}
		startOnce.Do(func() { close(started) })
		<-release
		return 30, nil
	}
	unforced := make(chan struct{})
	go func() {
		defer close(unforced)
		u.group.CheckOutbounds(ctx, false)
	}()
	<-started
	forced := make(chan map[string]uint16)
	go func() {
		result, err := u.URLTest(ctx)
		require.NoError(t, err)
		forced <- result
	}()
	time.Sleep(20 * time.Millisecond)
	close(release)
	<-unforced
	result := <-forced
	require.EqualValues(t, 1, testedA.Load(), "the unforced run skips the recently tested outbound")
	require.Equal(t, map[string]uint16{"a": 20, "b": 30}, result)
}
