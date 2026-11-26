package group

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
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
	"github.com/sagernet/sing/service/pause"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type stubOutbound struct {
	outbound.Adapter
	dialFunc   func(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error)
	listenFunc func(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error)
}

func newStubOutbound(tag string, networks ...string) *stubOutbound {
	if len(networks) == 0 {
		networks = []string{N.NetworkTCP, N.NetworkUDP}
	}
	return &stubOutbound{
		Adapter: outbound.NewAdapter("stub", tag, networks, nil),
	}
}

func (s *stubOutbound) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	if s.dialFunc != nil {
		return s.dialFunc(ctx, network, destination)
	}
	c1, c2 := net.Pipe()
	_ = c2.Close()
	return c1, nil
}

func (s *stubOutbound) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	if s.listenFunc != nil {
		return s.listenFunc(ctx, destination)
	}
	return nil, errors.New("packet unsupported")
}

type stubOutboundManager struct {
	adapter.OutboundManager
	mu        sync.RWMutex
	outbounds []adapter.Outbound
	byTag     map[string]adapter.Outbound
}

func newStubOutboundManager(outbounds ...adapter.Outbound) *stubOutboundManager {
	m := &stubOutboundManager{
		byTag: make(map[string]adapter.Outbound),
	}
	for _, ob := range outbounds {
		m.Add(ob)
	}
	return m
}

func (m *stubOutboundManager) Add(ob adapter.Outbound) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.outbounds = append(m.outbounds, ob)
	m.byTag[ob.Tag()] = ob
}

func (m *stubOutboundManager) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	return nil
}

func (m *stubOutboundManager) Outbounds() []adapter.Outbound {
	m.mu.RLock()
	defer m.mu.RUnlock()
	result := make([]adapter.Outbound, len(m.outbounds))
	copy(result, m.outbounds)
	return result
}

func (m *stubOutboundManager) Outbound(tag string) (adapter.Outbound, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ob, ok := m.byTag[tag]
	return ob, ok
}

func (m *stubOutboundManager) Default() adapter.Outbound {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if len(m.outbounds) == 0 {
		return nil
	}
	return m.outbounds[0]
}

func (m *stubOutboundManager) Create(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, outboundType string, options any) error {
	return nil
}

func newTestContext(t *testing.T, manager *stubOutboundManager, history *urltest.HistoryStorage) context.Context {
	t.Helper()
	ctx := service.ContextWithDefaultRegistry(context.Background())
	ctx = pause.WithDefaultManager(ctx)
	service.MustRegister[adapter.OutboundManager](ctx, manager)
	service.MustRegisterPtr(ctx, history)
	return ctx
}

func newStartedURLTest(t *testing.T, ctx context.Context, tag string, opts option.URLTestOutboundOptions) *URLTest {
	t.Helper()
	raw, err := NewURLTest(ctx, nil, log.NewNOPFactory().Logger(), tag, opts)
	require.NoError(t, err)
	u := raw.(*URLTest)
	require.NoError(t, u.Start(adapter.StartStateStart, nil))
	u.group.testFunc = func(context.Context, string, N.Dialer) (uint16, error) {
		return 0, errors.New("untested")
	}
	u.group.started.Store(true)
	u.group.lastActive.Store(time.Now())
	t.Cleanup(func() {
		_ = u.group.Close()
	})
	return u
}

func storeDelay(history *urltest.HistoryStorage, outbound adapter.Outbound, delay uint16) {
	history.Store(outbound, "", &adapter.URLTestHistory{
		Time:  time.Now(),
		Delay: delay,
	})
}

func deleteDelay(history *urltest.HistoryStorage, outbound adapter.Outbound) {
	history.Store(outbound, "", nil)
}

func probeDelay(t *testing.T, history *urltest.HistoryStorage, outbound adapter.Outbound, delay uint16, err error) {
	t.Helper()
	result, probeErr := history.Probe(context.Background(), outbound, "", urltest.ProbeOptions{
		Timeout: time.Minute,
		Test: func(context.Context, string, N.Dialer) (uint16, error) {
			return delay, err
		},
	})
	require.NoError(t, probeErr)
	require.True(t, result.Applied)
}

func unavailable(result urltest.Result) bool {
	return result.Known && result.History == nil
}

func TestURLTestIntervalAfterProbeCompletion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		manager := newStubOutboundManager(newStubOutbound("a"))
		ctx := newTestContext(t, manager, urltest.NewHistoryStorage())
		u := newStartedURLTest(t, ctx, "auto", option.URLTestOutboundOptions{
			Outbounds: []option.OutboundReference{{Tag: "a"}},
			Interval:  badoption.Duration(time.Second),
		})
		var probes atomic.Int32
		u.group.testFunc = func(context.Context, string, N.Dialer) (uint16, error) {
			probes.Add(1)
			time.Sleep(100 * time.Millisecond)
			return 100, nil
		}
		u.group.Touch()
		time.Sleep(2 * time.Second)
		synctest.Wait()
		require.Equal(t, int32(1), probes.Load())
		time.Sleep(200 * time.Millisecond)
		synctest.Wait()
		require.Equal(t, int32(2), probes.Load())
	})
}

func TestURLTestNormalSelectionAndTolerance(t *testing.T) {
	a := newStubOutbound("a")
	b := newStubOutbound("b")
	c := newStubOutbound("c")
	manager := newStubOutboundManager(a, b, c)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)

	u := newStartedURLTest(t, ctx, "auto", option.URLTestOutboundOptions{
		Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}, {Tag: "c"}},
	})
	require.False(t, u.Fallback())
	require.Equal(t, uint16(50), u.group.tolerance)

	storeDelay(history, a, 120)
	storeDelay(history, b, 100)
	storeDelay(history, c, 160)
	u.group.performUpdateCheck()
	require.Equal(t, "b", u.Selected(N.NetworkTCP).Tag())

	storeDelay(history, a, 70)
	u.group.performUpdateCheck()
	require.Equal(t, "b", u.Selected(N.NetworkTCP).Tag())

	storeDelay(history, a, 40)
	u.group.performUpdateCheck()
	require.Equal(t, "a", u.Selected(N.NetworkTCP).Tag())

	deleteDelay(history, a)
	storeDelay(history, b, 200)
	storeDelay(history, c, 160)
	u.group.performUpdateCheck()
	require.Equal(t, "c", u.Selected(N.NetworkTCP).Tag())
}

func TestURLTestImmediateSwitchOnDialFailure(t *testing.T) {
	dialErr := errors.New("dial refused")
	a := newStubOutbound("a")
	a.dialFunc = func(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
		return nil, dialErr
	}
	b := newStubOutbound("b")
	b.dialFunc = func(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
		return nil, dialErr
	}
	c := newStubOutbound("c")
	manager := newStubOutboundManager(a, b, c)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)

	u := newStartedURLTest(t, ctx, "auto", option.URLTestOutboundOptions{
		Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}, {Tag: "c"}},
	})
	manager.Add(u)

	storeDelay(history, a, 50)
	storeDelay(history, b, 120)
	storeDelay(history, c, 80)
	u.group.performUpdateCheck()
	require.Equal(t, "a", u.Selected(N.NetworkTCP).Tag())

	_, err := u.DialContext(ctx, N.NetworkTCP, M.ParseSocksaddr("1.1.1.1:443"))
	require.ErrorIs(t, err, dialErr)
	require.Eventually(t, func() bool {
		return u.Selected(N.NetworkTCP).Tag() == "c"
	}, time.Second, time.Millisecond)
	require.Nil(t, history.LoadLatest(a))

	a.dialFunc = func(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
		return nil, context.Canceled
	}
	storeDelay(history, a, 20)
	u.group.performUpdateCheck()
	require.Equal(t, "a", u.Selected(N.NetworkTCP).Tag())
	_, err = u.DialContext(ctx, N.NetworkTCP, M.ParseSocksaddr("1.1.1.1:443"))
	require.ErrorIs(t, err, context.Canceled)
	require.NotNil(t, history.LoadLatest(a))
	require.Equal(t, "a", u.Selected(N.NetworkTCP).Tag())
}

func TestURLTestBatchImmediateSwitchWithoutWaitingSlowNode(t *testing.T) {
	a := newStubOutbound("a")
	b := newStubOutbound("b")
	c := newStubOutbound("c")
	manager := newStubOutboundManager(a, b, c)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)

	u := newStartedURLTest(t, ctx, "auto", option.URLTestOutboundOptions{
		Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}, {Tag: "c"}},
	})
	storeDelay(history, a, 50)
	storeDelay(history, b, 100)
	u.group.performUpdateCheck()
	require.Equal(t, "a", u.Selected(N.NetworkTCP).Tag())

	releaseSlow := make(chan struct{})
	u.group.testFunc = func(ctx context.Context, link string, detour N.Dialer) (uint16, error) {
		ob := detour.(adapter.Outbound)
		switch ob.Tag() {
		case "a":
			return 0, errors.New("dead")
		case "b":
			return 90, nil
		default:
			<-releaseSlow
			return 200, nil
		}
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = u.URLTest(ctx)
	}()

	require.Eventually(t, func() bool {
		return u.Selected(N.NetworkTCP).Tag() == "b"
	}, time.Second, 10*time.Millisecond)

	select {
	case <-done:
		t.Fatal("batch should still be waiting for slow node c")
	default:
	}

	close(releaseSlow)
	<-done
	require.Equal(t, "b", u.Selected(N.NetworkTCP).Tag())
}

func TestURLTestNestedDialFailurePreservesNewInnerSelectionHistory(t *testing.T) {
	a := newStubOutbound("a")
	a.dialFunc = func(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
		return nil, errors.New("a failed")
	}
	b := newStubOutbound("b")
	c := newStubOutbound("c")
	manager := newStubOutboundManager(a, b, c)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)

	inner := newStartedURLTest(t, ctx, "inner", option.URLTestOutboundOptions{
		Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}},
	})
	manager.Add(inner)

	outer := newStartedURLTest(t, ctx, "outer", option.URLTestOutboundOptions{
		Outbounds: []option.OutboundReference{{Tag: "inner"}, {Tag: "c"}},
	})
	manager.Add(outer)

	storeDelay(history, a, 50)
	storeDelay(history, b, 80)
	storeDelay(history, c, 200)
	inner.group.performUpdateCheck()
	outer.group.performUpdateCheck()
	require.Equal(t, "a", inner.Selected(N.NetworkTCP).Tag())
	require.Equal(t, "inner", outer.Selected(N.NetworkTCP).Tag())

	_, err := outer.DialContext(ctx, N.NetworkTCP, M.ParseSocksaddr("1.1.1.1:443"))
	require.Error(t, err)
	require.Eventually(t, func() bool { return inner.Selected(N.NetworkTCP) == b }, time.Second, time.Millisecond)
	require.Nil(t, history.LoadLatest(a))
	require.NotNil(t, history.LoadLatest(b))
	require.Equal(t, "b", inner.Selected(N.NetworkTCP).Tag())
	require.Equal(t, "inner", outer.Selected(N.NetworkTCP).Tag())
}

func TestURLTestCrossGroupSharedOutboundFailure(t *testing.T) {
	a := newStubOutbound("a")
	a.dialFunc = func(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
		return nil, errors.New("a down")
	}
	b := newStubOutbound("b")
	manager := newStubOutboundManager(a, b)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)

	g1 := newStartedURLTest(t, ctx, "g1", option.URLTestOutboundOptions{
		Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}},
	})
	g2 := newStartedURLTest(t, ctx, "g2", option.URLTestOutboundOptions{
		Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}},
		Fallback:  &option.URLTestFallbackOptions{Enabled: true},
	})
	manager.Add(g1)
	manager.Add(g2)

	storeDelay(history, a, 50)
	storeDelay(history, b, 120)
	g1.group.performUpdateCheck()
	g2.group.performUpdateCheck()
	require.Equal(t, "a", g1.Selected(N.NetworkTCP).Tag())
	require.Equal(t, "a", g2.Selected(N.NetworkTCP).Tag())
	g2.group.startUpdates()

	_, err := g1.DialContext(ctx, N.NetworkTCP, M.ParseSocksaddr("1.1.1.1:443"))
	require.Error(t, err)
	require.Eventually(t, func() bool {
		return g1.Selected(N.NetworkTCP) == b && g2.Selected(N.NetworkTCP) == b
	}, time.Second, time.Millisecond)
}

func TestFallbackOrderAndMaxDelaySemantics(t *testing.T) {
	a := newStubOutbound("a", N.NetworkTCP)
	b := newStubOutbound("b", N.NetworkTCP, N.NetworkUDP)
	c := newStubOutbound("c", N.NetworkTCP, N.NetworkUDP)
	manager := newStubOutboundManager(a, b, c)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)

	noLimit := newStartedURLTest(t, ctx, "fb-nolimit", option.URLTestOutboundOptions{
		Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}, {Tag: "c"}},
		Fallback:  &option.URLTestFallbackOptions{Enabled: true},
	})
	require.True(t, noLimit.Fallback())
	require.Equal(t, uint16(50), noLimit.group.tolerance)
	require.Equal(t, time.Duration(0), noLimit.group.maxDelay)
	require.Equal(t, "a", noLimit.Selected(N.NetworkTCP).Tag())
	require.Equal(t, "b", noLimit.Selected(N.NetworkUDP).Tag())

	storeDelay(history, a, 350)
	storeDelay(history, b, 80)
	storeDelay(history, c, 40)
	noLimit.group.performUpdateCheck()
	require.Equal(t, "a", noLimit.Selected(N.NetworkTCP).Tag())
	require.Equal(t, "b", noLimit.Selected(N.NetworkUDP).Tag())

	deleteDelay(history, a)
	noLimit.group.performUpdateCheck()
	require.Equal(t, "b", noLimit.Selected(N.NetworkTCP).Tag())

	deleteDelay(history, b)
	noLimit.group.performUpdateCheck()
	require.Equal(t, "c", noLimit.Selected(N.NetworkTCP).Tag())
	require.Equal(t, "c", noLimit.Selected(N.NetworkUDP).Tag())

	storeDelay(history, a, 300)
	noLimit.group.performUpdateCheck()
	require.Equal(t, "a", noLimit.Selected(N.NetworkTCP).Tag())
	require.Equal(t, "c", noLimit.Selected(N.NetworkUDP).Tag())

	withLimit := newStartedURLTest(t, ctx, "fb-limit", option.URLTestOutboundOptions{
		Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}, {Tag: "c"}},
		Fallback: &option.URLTestFallbackOptions{
			Enabled:  true,
			MaxDelay: badoption.Duration(200 * time.Millisecond),
		},
	})
	storeDelay(history, a, 300)
	storeDelay(history, b, 150)
	storeDelay(history, c, 50)
	withLimit.group.performUpdateCheck()
	require.Equal(t, "b", withLimit.Selected(N.NetworkTCP).Tag())

	storeDelay(history, a, 300)
	storeDelay(history, b, 250)
	storeDelay(history, c, 400)
	withLimit.group.performUpdateCheck()
	require.Equal(t, "b", withLimit.Selected(N.NetworkTCP).Tag())

	storeDelay(history, a, 300)
	storeDelay(history, b, 300)
	storeDelay(history, c, 350)
	withLimit.group.performUpdateCheck()
	require.Equal(t, "b", withLimit.Selected(N.NetworkTCP).Tag())
	storeDelay(history, b, 300)
	withLimit.group.performUpdateCheck()
	require.Equal(t, "a", withLimit.Selected(N.NetworkTCP).Tag())

	invalidRaw, err := NewURLTest(ctx, nil, log.NewNOPFactory().Logger(), "fb-invalid", option.URLTestOutboundOptions{
		Outbounds: []option.OutboundReference{{Tag: "a"}},
		Fallback: &option.URLTestFallbackOptions{
			Enabled:  true,
			MaxDelay: badoption.Duration(-100 * time.Millisecond),
		},
	})
	require.NoError(t, err)
	require.Error(t, invalidRaw.(*URLTest).Start(adapter.StartStateStart, nil))
}

func TestFallbackMidBatchAntiFlappingAndImmediateRecovery(t *testing.T) {
	a := newStubOutbound("a")
	b := newStubOutbound("b")
	c := newStubOutbound("c")
	manager := newStubOutboundManager(a, b, c)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)

	u := newStartedURLTest(t, ctx, "fb", option.URLTestOutboundOptions{
		Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}, {Tag: "c"}},
		Fallback:  &option.URLTestFallbackOptions{Enabled: true},
	})
	u.group.selectedOutboundTCP.Store(a)
	u.group.selectedOutboundUDP.Store(a)

	bDone := make(chan struct{})
	releaseA := make(chan struct{})
	u.group.testFunc = func(ctx context.Context, link string, detour N.Dialer) (uint16, error) {
		ob := detour.(adapter.Outbound)
		switch ob.Tag() {
		case "a":
			<-releaseA
			return 120, nil
		case "b":
			defer close(bDone)
			return 40, nil
		default:
			<-releaseA
			return 60, nil
		}
	}

	batchDone := make(chan struct{})
	go func() {
		defer close(batchDone)
		_, _ = u.URLTest(ctx)
	}()

	<-bDone
	time.Sleep(30 * time.Millisecond)
	require.Equal(t, "a", u.Selected(N.NetworkTCP).Tag())
	close(releaseA)
	<-batchDone
	require.Equal(t, "a", u.Selected(N.NetworkTCP).Tag())

	deleteDelay(history, a)
	u.group.performUpdateCheck()
	require.Equal(t, "b", u.Selected(N.NetworkTCP).Tag())

	releaseSlowC := make(chan struct{})
	u.group.testFunc = func(ctx context.Context, link string, detour N.Dialer) (uint16, error) {
		ob := detour.(adapter.Outbound)
		switch ob.Tag() {
		case "a":
			return 80, nil
		case "b":
			return 50, nil
		default:
			<-releaseSlowC
			return 60, nil
		}
	}

	recoveryDone := make(chan struct{})
	go func() {
		defer close(recoveryDone)
		_, _ = u.URLTest(ctx)
	}()

	require.Eventually(t, func() bool {
		return u.Selected(N.NetworkTCP).Tag() == "a"
	}, time.Second, 10*time.Millisecond)

	close(releaseSlowC)
	<-recoveryDone
}

func TestFallbackFastRecoveryProbeLazyAndLifecycle(t *testing.T) {
	a := newStubOutbound("a")
	b := newStubOutbound("b")
	manager := newStubOutboundManager(a, b)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)

	u := newStartedURLTest(t, ctx, "fb", option.URLTestOutboundOptions{
		Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}},
		Fallback:  &option.URLTestFallbackOptions{Enabled: true},
	})
	u.group.fallbackProbeInterval = 20 * time.Millisecond
	u.group.probeTimeout = 100 * time.Millisecond

	var aAvailable atomic.Bool
	var probeCountA atomic.Int32
	u.group.testFunc = func(ctx context.Context, link string, detour N.Dialer) (uint16, error) {
		ob := detour.(adapter.Outbound)
		if ob.Tag() == "a" {
			probeCountA.Add(1)
			if aAvailable.Load() {
				return 60, nil
			}
		}
		return 0, errors.New("unavailable")
	}

	storeDelay(history, b, 100)
	u.group.performUpdateCheck()
	require.Equal(t, "b", u.Selected(N.NetworkTCP).Tag())

	time.Sleep(80 * time.Millisecond)
	require.Equal(t, int32(0), probeCountA.Load())

	u.group.Touch()
	require.Eventually(t, func() bool {
		return probeCountA.Load() >= 1
	}, time.Second, 10*time.Millisecond)

	aAvailable.Store(true)
	require.Eventually(t, func() bool {
		return u.Selected(N.NetworkTCP).Tag() == "a"
	}, time.Second, 10*time.Millisecond)

	recovered := probeCountA.Load()
	time.Sleep(80 * time.Millisecond)
	require.Equal(t, recovered, probeCountA.Load())
}

func TestFallbackDoesNotFastProbeMaxDelayExceededNode(t *testing.T) {
	a := newStubOutbound("a")
	b := newStubOutbound("b")
	manager := newStubOutboundManager(a, b)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)

	u := newStartedURLTest(t, ctx, "fb", option.URLTestOutboundOptions{
		Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}},
		Fallback: &option.URLTestFallbackOptions{
			Enabled:  true,
			MaxDelay: badoption.Duration(200 * time.Millisecond),
		},
	})
	u.group.fallbackProbeInterval = 20 * time.Millisecond

	var probeCount atomic.Int32
	u.group.testFunc = func(ctx context.Context, link string, detour N.Dialer) (uint16, error) {
		probeCount.Add(1)
		return 300, nil
	}

	storeDelay(history, a, 300)
	storeDelay(history, b, 100)
	u.group.performUpdateCheck()
	u.group.Touch()
	require.Equal(t, "b", u.Selected(N.NetworkTCP).Tag())

	time.Sleep(80 * time.Millisecond)
	require.Equal(t, int32(0), probeCount.Load())
}

func TestFallbackAllUnavailableProbesAllAndDeduplicates(t *testing.T) {
	a := newStubOutbound("a")
	b := newStubOutbound("b")
	manager := newStubOutboundManager(a, b)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)

	u := newStartedURLTest(t, ctx, "fb", option.URLTestOutboundOptions{
		Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}},
		Fallback:  &option.URLTestFallbackOptions{Enabled: true},
	})
	u.group.fallbackProbeInterval = 15 * time.Millisecond
	u.group.probeTimeout = 500 * time.Millisecond

	var (
		aInFlight    atomic.Int32
		aMaxInFlight atomic.Int32
		bProbes      atomic.Int32
		bAvailable   atomic.Bool
	)
	releaseA := make(chan struct{})
	u.group.testFunc = func(ctx context.Context, link string, detour N.Dialer) (uint16, error) {
		ob := detour.(adapter.Outbound)
		if ob.Tag() == "a" {
			cur := aInFlight.Add(1)
			for {
				prev := aMaxInFlight.Load()
				if cur <= prev || aMaxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			defer aInFlight.Add(-1)
			select {
			case <-releaseA:
			case <-ctx.Done():
			}
			return 0, errors.New("a still down")
		}
		bProbes.Add(1)
		if bAvailable.Load() {
			return 70, nil
		}
		return 0, errors.New("b down")
	}

	u.group.selectedOutboundTCP.Store(a)
	u.group.selectedOutboundUDP.Store(a)
	u.group.Touch()

	require.Eventually(t, func() bool {
		return bProbes.Load() >= 3 && aInFlight.Load() == 1
	}, time.Second, 10*time.Millisecond)
	require.Equal(t, int32(1), aMaxInFlight.Load())

	bAvailable.Store(true)
	require.Eventually(t, func() bool {
		return u.Selected(N.NetworkTCP).Tag() == "b"
	}, time.Second, 10*time.Millisecond)

	close(releaseA)
}

func TestFallbackPersistentFailureAndFlapBackoff(t *testing.T) {
	a := newStubOutbound("a")
	b := newStubOutbound("b")
	manager := newStubOutboundManager(a, b)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)

	u := newStartedURLTest(t, ctx, "fb", option.URLTestOutboundOptions{
		Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}},
		Fallback:  &option.URLTestFallbackOptions{Enabled: true},
	})
	u.group.fallbackProbeInterval = 10 * time.Millisecond
	u.group.fallbackFailureBurstLimit = 5
	u.group.fallbackFailureMaxBackoff = 160 * time.Millisecond
	u.group.fallbackFlapWindow = 200 * time.Millisecond
	u.group.fallbackFlapMaxBackoff = 80 * time.Millisecond

	for range 5 {
		u.group.recordProbeFailure(a)
		u.group.probeAccess.Lock()
		next := u.group.fallbackStates[a].nextProbe
		u.group.probeAccess.Unlock()
		require.LessOrEqual(t, time.Until(next), 15*time.Millisecond)
	}

	u.group.recordProbeFailure(a)
	u.group.probeAccess.Lock()
	afterBurst := time.Until(u.group.fallbackStates[a].nextProbe)
	u.group.probeAccess.Unlock()
	require.Greater(t, afterBurst, 10*time.Millisecond)

	for range 6 {
		u.group.recordProbeFailure(a)
	}
	u.group.probeAccess.Lock()
	capped := time.Until(u.group.fallbackStates[a].nextProbe)
	u.group.probeAccess.Unlock()
	require.LessOrEqual(t, capped, 170*time.Millisecond)
	require.Greater(t, capped, 80*time.Millisecond)

	u.group.recordProbeRecovery(a)
	u.group.recordFlapFailure(a, 1)
	u.group.probeAccess.Lock()
	flap1 := u.group.fallbackStates[a].flapBackoff
	u.group.probeAccess.Unlock()
	require.Equal(t, 20*time.Millisecond, flap1)

	u.group.recordFlapFailure(a, 1)
	u.group.probeAccess.Lock()
	require.Equal(t, 20*time.Millisecond, u.group.fallbackStates[a].flapBackoff)
	u.group.probeAccess.Unlock()

	u.group.recordFlapFailure(a, 2)
	u.group.probeAccess.Lock()
	flap2 := u.group.fallbackStates[a].flapBackoff
	u.group.probeAccess.Unlock()
	require.Equal(t, 40*time.Millisecond, flap2)

	u.group.resetFallbackProbeStates()
	u.group.probeAccess.Lock()
	require.Empty(t, u.group.fallbackStates)
	u.group.probeAccess.Unlock()
}

func TestURLTestDestinationFailureChecksOnlyTheActualMember(t *testing.T) {
	a, b := newStubOutbound("a"), newStubOutbound("b")
	targetErr := errors.New("socks5: request rejected, code=5")
	a.dialFunc = func(context.Context, string, M.Socksaddr) (net.Conn, error) { return nil, targetErr }
	a.listenFunc = func(context.Context, M.Socksaddr) (net.PacketConn, error) { return nil, targetErr }
	manager := newStubOutboundManager(a, b)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)
	opts := option.URLTestOutboundOptions{Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}}, Fallback: &option.URLTestFallbackOptions{Enabled: true}}
	first := newStartedURLTest(t, ctx, "first", opts)
	second := newStartedURLTest(t, ctx, "second", opts)
	manager.Add(first)
	manager.Add(second)
	storeDelay(history, a, 10)
	storeDelay(history, b, 50)
	first.group.performUpdateCheck()
	second.group.performUpdateCheck()

	release := make(chan struct{})
	var probes atomic.Int32
	first.group.testFunc = func(ctx context.Context, link string, leaf N.Dialer) (uint16, error) {
		probes.Add(1)
		if leaf != a {
			return 0, errors.New("unexpected probe target")
		}
		<-release
		return 15, nil
	}
	destination := M.ParseSocksaddr("example.org:81")
	_, dialErr := first.DialContext(ctx, N.NetworkTCP, destination)
	_, packetErr := first.ListenPacket(ctx, destination)
	close(release)
	require.ErrorIs(t, dialErr, targetErr)
	require.ErrorIs(t, packetErr, targetErr)
	require.Eventually(t, func() bool {
		h := history.LoadLatest(a)
		return h != nil && h.Delay == 15
	}, time.Second, time.Millisecond)
	require.EqualValues(t, 1, probes.Load())
	require.Same(t, a, first.Selected(N.NetworkUDP))
	require.Same(t, a, second.Selected(N.NetworkTCP))
}

func TestURLTestColdStartAndDuplicateFailure(t *testing.T) {
	a, b, c := newStubOutbound("a"), newStubOutbound("b"), newStubOutbound("c")
	manager := newStubOutboundManager(a, b, c)
	for _, fallback := range []bool{false, true} {
		history := urltest.NewHistoryStorage()
		ctx := newTestContext(t, manager, history)
		u := newStartedURLTest(t, ctx, "group", option.URLTestOutboundOptions{
			Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}, {Tag: "c"}}, Fallback: &option.URLTestFallbackOptions{Enabled: fallback},
		})
		u.group.lastFailureCheck.Store(time.Now().UnixNano())
		require.Same(t, a, u.Selected(N.NetworkTCP))
		deleteDelay(history, a)
		u.group.performUpdateCheck()
		require.Same(t, b, u.Selected(N.NetworkTCP))
		deleteDelay(history, a)
		u.group.performUpdateCheck()
		require.Same(t, b, u.Selected(N.NetworkTCP))
		deleteDelay(history, b)
		u.group.performUpdateCheck()
		require.Same(t, c, u.Selected(N.NetworkUDP))
	}
}

func TestURLTestUDPFailureStartsCheckWithHealthyTCP(t *testing.T) {
	tcp := newStubOutbound("tcp", N.NetworkTCP)
	a, b := newStubOutbound("a"), newStubOutbound("b")
	manager := newStubOutboundManager(tcp, a, b)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)
	u := newStartedURLTest(t, ctx, "group", option.URLTestOutboundOptions{Outbounds: []option.OutboundReference{{Tag: "tcp"}, {Tag: "a"}, {Tag: "b"}}})
	storeDelay(history, tcp, 10)
	storeDelay(history, a, 80)
	u.group.performUpdateCheck()
	u.group.testFunc = func(ctx context.Context, link string, leaf N.Dialer) (uint16, error) {
		if leaf == b {
			return 90, nil
		}
		return 0, errors.New("unavailable")
	}
	deleteDelay(history, a)
	u.group.performUpdateCheck()
	require.Eventually(t, func() bool { return history.LoadLatest(b) != nil }, time.Second, time.Millisecond)
	require.Same(t, tcp, u.Selected(N.NetworkTCP))
	require.Same(t, b, u.Selected(N.NetworkUDP))
}

func TestFallbackSharedRecoveryOutlivesOlderBatchResult(t *testing.T) {
	a, b := newStubOutbound("a"), newStubOutbound("b")
	manager := newStubOutboundManager(a, b)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)
	opts := option.URLTestOutboundOptions{Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}}, Fallback: &option.URLTestFallbackOptions{Enabled: true}}
	first := newStartedURLTest(t, ctx, "first", opts)
	second := newStartedURLTest(t, ctx, "second", opts)
	manager.Add(first)
	manager.Add(second)
	storeDelay(history, b, 50)
	first.group.performUpdateCheck()
	second.group.performUpdateCheck()
	second.group.startUpdates()

	oldStarted, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	first.group.testFunc = func(ctx context.Context, link string, leaf N.Dialer) (uint16, error) {
		if leaf == a && calls.Add(1) == 1 {
			close(oldStarted)
			<-release
			return 0, errors.New("old timeout")
		}
		return 10, nil
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		first.group.CheckOutbounds(ctx, false)
	}()
	var unblock sync.Once
	defer unblock.Do(func() { close(release) })
	<-oldStarted
	first.group.probeFallbackTargets(first.group.fallbackRecoveryTargets())
	require.Eventually(t, func() bool {
		return first.Selected(N.NetworkTCP) == a && second.Selected(N.NetworkTCP) == a
	}, time.Second, time.Millisecond)
	unblock.Do(func() { close(release) })
	<-done
	require.NotNil(t, history.LoadLatest(a))
	require.Same(t, a, first.Selected(N.NetworkTCP))
	require.Same(t, a, second.Selected(N.NetworkUDP))
}

func TestFallbackNestedProbesUseChildURLAndNotifyParent(t *testing.T) {
	for _, fast := range []bool{true, false} {
		a, b, c := newStubOutbound("a"), newStubOutbound("b"), newStubOutbound("c")
		manager := newStubOutboundManager(a, b, c)
		history := urltest.NewHistoryStorage()
		ctx := newTestContext(t, manager, history)
		child := newStartedURLTest(t, ctx, "child", option.URLTestOutboundOptions{Outbounds: []option.OutboundReference{{Tag: "a"}}, URL: "https://child.test"})
		manager.Add(child)
		parent := newStartedURLTest(t, ctx, "parent", option.URLTestOutboundOptions{
			Outbounds: []option.OutboundReference{{Tag: "child"}, {Tag: "b"}, {Tag: "c"}}, URL: "https://parent.test", Fallback: &option.URLTestFallbackOptions{Enabled: true},
		})
		manager.Add(parent)
		history.Store(b, "https://parent.test", &adapter.URLTestHistory{Time: time.Now(), Delay: 50})
		parent.group.performUpdateCheck()
		require.Same(t, b, parent.Selected(N.NetworkTCP))
		child.group.testFunc = func(ctx context.Context, link string, leaf N.Dialer) (uint16, error) {
			if link != "https://child.test" || leaf != a {
				return 0, errors.New("incorrect child probe")
			}
			return 10, nil
		}
		release := make(chan struct{})
		parent.group.testFunc = func(ctx context.Context, link string, leaf N.Dialer) (uint16, error) {
			if leaf == c {
				<-release
			}
			return 0, errors.New("unavailable")
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			if fast {
				parent.group.probeFallbackTargets(parent.group.fallbackRecoveryTargets())
			} else {
				parent.group.CheckOutbounds(ctx, false)
			}
		}()
		switched := assert.Eventually(t, func() bool { return parent.Selected(N.NetworkTCP) == child }, time.Second, time.Millisecond)
		close(release)
		<-done
		require.True(t, switched)
		require.NotNil(t, history.LoadLatest(a))
	}
}

func TestURLTestGroupsShareProbesOfSharedOutbounds(t *testing.T) {
	a, b := newStubOutbound("a"), newStubOutbound("b")
	manager := newStubOutboundManager(a, b)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)
	opts := option.URLTestOutboundOptions{Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}}}
	first := newStartedURLTest(t, ctx, "first", opts)
	second := newStartedURLTest(t, ctx, "second", opts)
	manager.Add(first)
	manager.Add(second)
	var calls atomic.Int32
	release := make(chan struct{})
	test := func(ctx context.Context, _ string, _ N.Dialer) (uint16, error) {
		calls.Add(1)
		select {
		case <-release:
			return 10, nil
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	first.group.testFunc = test
	second.group.testFunc = test
	var wg sync.WaitGroup
	for _, group := range []*URLTest{first, second} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := group.URLTest(ctx)
			require.NoError(t, err)
		}()
	}
	require.Eventually(t, func() bool {
		return first.group.isChecking() && second.group.isChecking() && calls.Load() >= 2
	}, time.Second, time.Millisecond)
	// Give the later group time to join the running tests.
	time.Sleep(50 * time.Millisecond)
	close(release)
	wg.Wait()
	require.EqualValues(t, 2, calls.Load())
	require.EqualValues(t, 10, history.LoadLatest(a).Delay)
	require.EqualValues(t, 10, history.LoadLatest(b).Delay)
}

func TestURLTestKeepsStateOfMembersOutsideManager(t *testing.T) {
	a := newStubOutbound("a")
	manager := newStubOutboundManager(a)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)
	u := newStartedURLTest(t, ctx, "group", option.URLTestOutboundOptions{Outbounds: []option.OutboundReference{{Tag: "a"}}})
	manager.Add(u)
	// A member that is not registered in the manager, as one of a provider.
	member := newStubOutbound("member")
	u.group.membersAccess.Lock()
	u.group.outbounds = append(u.group.outbounds, member)
	u.group.membersAccess.Unlock()
	resolved, loaded := ResolveMember(manager, u, "member")
	require.True(t, loaded)
	require.Same(t, member, resolved)

	storeDelay(history, a, 10)
	storeDelay(history, member, 100)
	u.group.performUpdateCheck()
	require.Same(t, a, u.Selected(N.NetworkTCP))
	deleteDelay(history, a)
	u.group.performUpdateCheck()
	require.Same(t, member, u.Selected(N.NetworkTCP))
}
