package urltest

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing-box/common/interrupt"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

type probeStubOutbound struct {
	tag string
}

func (o *probeStubOutbound) Type() string           { return "stub" }
func (o *probeStubOutbound) Tag() string            { return o.tag }
func (o *probeStubOutbound) Network() []string      { return []string{N.NetworkTCP} }
func (o *probeStubOutbound) Dependencies() []string { return nil }

func (o *probeStubOutbound) DialContext(context.Context, string, M.Socksaddr) (net.Conn, error) {
	return nil, errors.New("unused")
}

func (o *probeStubOutbound) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return nil, errors.New("unused")
}

// blockingTest returns a TestFunc that signals started and blocks until release
// is closed or its context ends.
func blockingTest(calls *atomic.Int32, started chan<- struct{}, release <-chan struct{}, delay uint16) TestFunc {
	return func(ctx context.Context, _ string, _ N.Dialer) (uint16, error) {
		calls.Add(1)
		if started != nil {
			started <- struct{}{}
		}
		select {
		case <-release:
			return delay, nil
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}

func TestProbeSharesOverlappingTests(t *testing.T) {
	history := NewHistoryStorage()
	outbound := &probeStubOutbound{tag: "a"}
	var calls atomic.Int32
	started, release := make(chan struct{}, 1), make(chan struct{})
	test := blockingTest(&calls, started, release, 42)
	const callers = 5
	results := make([]ProbeResult, callers)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		results[0], _ = history.Probe(context.Background(), outbound, "", ProbeOptions{Timeout: time.Minute, Test: test})
	}()
	<-started
	for i := 1; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// The empty link and the default link are the same test.
			results[i], _ = history.Probe(context.Background(), outbound, defaultLink, ProbeOptions{Timeout: time.Minute, Test: test})
		}()
	}
	require.Eventually(t, func() bool {
		history.probeAccess.Lock()
		defer history.probeAccess.Unlock()
		for _, call := range history.probes {
			return len(call.waiters) == callers
		}
		return false
	}, time.Second, time.Millisecond)
	close(release)
	wg.Wait()
	require.EqualValues(t, 1, calls.Load())
	for _, result := range results {
		require.Equal(t, results[0], result)
		require.NoError(t, result.Err)
		require.True(t, result.Applied)
		require.EqualValues(t, 42, result.Delay)
	}
	require.EqualValues(t, 42, history.LoadURLTestHistory("a").Delay)
}

func TestProbeFreshDoesNotWaitForOlderTest(t *testing.T) {
	history := NewHistoryStorage()
	outbound := &probeStubOutbound{tag: "a"}
	var oldCalls atomic.Int32
	started, release := make(chan struct{}, 1), make(chan struct{})
	oldDone := make(chan ProbeResult, 1)
	go func() {
		result, _ := history.Probe(context.Background(), outbound, "", ProbeOptions{
			Timeout: time.Minute,
			Test: func(ctx context.Context, link string, detour N.Dialer) (uint16, error) {
				_, _ = blockingTest(&oldCalls, started, release, 0)(ctx, link, detour)
				return 0, errors.New("old failure")
			},
		})
		oldDone <- result
	}()
	<-started

	// A fresh probe does not share the stuck test, and later probes share the fresh one.
	var freshCalls atomic.Int32
	freshStarted, freshRelease := make(chan struct{}, 1), make(chan struct{})
	freshTest := blockingTest(&freshCalls, freshStarted, freshRelease, 30)
	freshDone := make(chan ProbeResult, 2)
	go func() {
		result, _ := history.Probe(context.Background(), outbound, "", ProbeOptions{Timeout: time.Minute, Test: freshTest, Fresh: true})
		freshDone <- result
	}()
	<-freshStarted
	go func() {
		result, _ := history.Probe(context.Background(), outbound, "", ProbeOptions{Timeout: time.Minute, Test: freshTest, Fresh: true})
		freshDone <- result
	}()
	require.Eventually(t, func() bool {
		history.probeAccess.Lock()
		defer history.probeAccess.Unlock()
		call := history.probes[probeKey{outbound: outbound, link: defaultLink}]
		return call != nil && call.fresh && len(call.waiters) == 2
	}, time.Second, time.Millisecond)
	close(freshRelease)
	for range 2 {
		result := <-freshDone
		require.True(t, result.Applied)
		require.EqualValues(t, 30, result.Delay)
	}
	require.EqualValues(t, 1, freshCalls.Load())

	// The older test finishes last and cannot replace the newer result.
	close(release)
	oldResult := <-oldDone
	require.Error(t, oldResult.Err)
	require.False(t, oldResult.Applied)
	require.EqualValues(t, 30, history.LoadURLTestHistory("a").Delay)
}

func TestProbeFreshSharesOnlyRecentFreshTest(t *testing.T) {
	history := NewHistoryStorage()
	outbound := &probeStubOutbound{tag: "a"}
	key := probeKey{outbound: outbound, link: defaultLink}
	var calls atomic.Int32
	release := make(chan struct{})
	defer close(release)
	test := blockingTest(&calls, nil, release, 1)
	go history.Probe(context.Background(), outbound, "", ProbeOptions{Timeout: time.Minute, Test: test, Fresh: true})
	require.Eventually(t, func() bool { return calls.Load() == 1 }, time.Second, time.Millisecond)
	// Age the running fresh test past the window: a new fresh probe starts its own.
	history.probeAccess.Lock()
	first := history.probes[key]
	first.started = first.started.Add(-2 * freshProbeWindow)
	history.probeAccess.Unlock()
	go history.Probe(context.Background(), outbound, "", ProbeOptions{Timeout: time.Minute, Test: test, Fresh: true})
	require.Eventually(t, func() bool { return calls.Load() == 2 }, time.Second, time.Millisecond)
	history.probeAccess.Lock()
	require.NotSame(t, first, history.probes[key])
	history.probeAccess.Unlock()
}

func TestProbeLimitsConcurrentTests(t *testing.T) {
	history := NewHistoryStorage()
	var running, maxRunning atomic.Int32
	release := make(chan struct{})
	test := func(ctx context.Context, _ string, _ N.Dialer) (uint16, error) {
		current := running.Add(1)
		defer running.Add(-1)
		for {
			previous := maxRunning.Load()
			if current <= previous || maxRunning.CompareAndSwap(previous, current) {
				break
			}
		}
		<-release
		return 1, nil
	}
	const total = DefaultMaxConcurrentProbes + 8
	var wg sync.WaitGroup
	for i := range total {
		wg.Add(1)
		go func() {
			defer wg.Done()
			outbound := &probeStubOutbound{tag: string(rune('a' + i))}
			result, err := history.Probe(context.Background(), outbound, "", ProbeOptions{Timeout: time.Minute, Test: test})
			require.NoError(t, err)
			require.True(t, result.Applied)
		}()
	}
	require.Eventually(t, func() bool { return running.Load() == DefaultMaxConcurrentProbes }, time.Second, time.Millisecond)
	time.Sleep(20 * time.Millisecond)
	require.EqualValues(t, DefaultMaxConcurrentProbes, maxRunning.Load())
	close(release)
	wg.Wait()
}

func TestProbeDeadlines(t *testing.T) {
	t.Run("impatient caller leaves the test to others", func(t *testing.T) {
		history := NewHistoryStorage()
		outbound := &probeStubOutbound{tag: "a"}
		var calls atomic.Int32
		started, release := make(chan struct{}, 1), make(chan struct{})
		test := blockingTest(&calls, started, release, 7)
		patient := make(chan ProbeResult, 1)
		go func() {
			result, _ := history.Probe(context.Background(), outbound, "", ProbeOptions{Timeout: time.Minute, Test: test})
			patient <- result
		}()
		<-started
		result, err := history.Probe(context.Background(), outbound, "", ProbeOptions{Timeout: 20 * time.Millisecond, Test: test})
		require.NoError(t, err)
		require.ErrorIs(t, result.Err, context.DeadlineExceeded)
		require.False(t, result.Applied)
		require.Nil(t, history.LoadURLTestResults([]string{"a"})[0].History)
		require.False(t, history.LoadURLTestResults([]string{"a"})[0].Known)
		close(release)
		require.True(t, (<-patient).Applied)
		require.EqualValues(t, 7, history.LoadURLTestHistory("a").Delay)
	})
	t.Run("last caller stores the timeout", func(t *testing.T) {
		history := NewHistoryStorage()
		outbound := &probeStubOutbound{tag: "a"}
		var calls atomic.Int32
		test := blockingTest(&calls, nil, make(chan struct{}), 0)
		result, err := history.Probe(context.Background(), outbound, "", ProbeOptions{Timeout: 20 * time.Millisecond, Test: test})
		require.NoError(t, err)
		require.ErrorIs(t, result.Err, context.DeadlineExceeded)
		require.True(t, result.Applied)
		require.True(t, history.IsUnavailable("a"))
	})
	t.Run("deadline of context", func(t *testing.T) {
		history := NewHistoryStorage()
		outbound := &probeStubOutbound{tag: "a"}
		var calls atomic.Int32
		test := blockingTest(&calls, nil, make(chan struct{}), 0)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		result, err := history.Probe(ctx, outbound, "", ProbeOptions{Timeout: time.Minute, Test: test})
		require.NoError(t, err)
		require.ErrorIs(t, result.Err, context.DeadlineExceeded)
		require.True(t, result.Applied)
		require.True(t, history.IsUnavailable("a"))
	})
}

func TestProbeCanceledByAllCallersStoresNothing(t *testing.T) {
	history := NewHistoryStorage()
	outbound := &probeStubOutbound{tag: "a"}
	var calls atomic.Int32
	started := make(chan struct{}, 1)
	test := blockingTest(&calls, started, make(chan struct{}), 0)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := history.Probe(ctx, outbound, "", ProbeOptions{Timeout: time.Minute, Test: test})
		done <- err
	}()
	<-started
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	require.Eventually(t, func() bool {
		history.probeAccess.Lock()
		defer history.probeAccess.Unlock()
		return len(history.probes) == 0
	}, time.Second, time.Millisecond)
	require.False(t, history.LoadURLTestResults([]string{"a"})[0].Known)
}

func TestProbeDiscardsResultsOfReplacedProviderOutbound(t *testing.T) {
	history := NewHistoryStorage()
	old := &probeStubOutbound{tag: "a"}
	replacement := &probeStubOutbound{tag: "a"}
	var calls atomic.Int32
	started, release := make(chan struct{}, 1), make(chan struct{})
	done := make(chan ProbeResult, 1)
	history.AddProviderOutbound(old)
	go func() {
		result, _ := history.Probe(context.Background(), old, "", ProbeOptions{
			Timeout: time.Minute,
			Test: func(ctx context.Context, link string, detour N.Dialer) (uint16, error) {
				_, _ = blockingTest(&calls, started, release, 0)(ctx, link, detour)
				return 0, errors.New("old outbound failed")
			},
		})
		done <- result
	}()
	<-started
	history.AddProviderOutbound(replacement)
	result, err := history.Probe(context.Background(), replacement, "", ProbeOptions{
		Timeout: time.Minute,
		Test:    func(context.Context, string, N.Dialer) (uint16, error) { return 25, nil },
	})
	require.NoError(t, err)
	require.True(t, result.Applied)
	close(release)
	require.False(t, (<-done).Applied)
	require.EqualValues(t, 25, history.LoadURLTestHistory("a").Delay)
	require.False(t, history.MarkOutboundUnavailable(old))
	require.NotNil(t, history.LoadURLTestHistory("a"))
	require.True(t, history.MarkOutboundUnavailable(replacement))
	require.True(t, history.IsUnavailable("a"))
}

func TestProbeAfterCloseIsCanceled(t *testing.T) {
	history := NewHistoryStorage()
	outbound := &probeStubOutbound{tag: "a"}
	var calls atomic.Int32
	started := make(chan struct{}, 1)
	test := blockingTest(&calls, started, make(chan struct{}), 0)
	done := make(chan ProbeResult, 1)
	go func() {
		result, _ := history.Probe(context.Background(), outbound, "", ProbeOptions{Timeout: time.Minute, Test: test})
		done <- result
	}()
	<-started
	require.NoError(t, history.Close())
	result := <-done
	require.False(t, result.Applied)
	require.ErrorIs(t, result.Err, context.Canceled)
	_, err := history.Probe(context.Background(), outbound, "", ProbeOptions{Timeout: time.Minute, Test: test})
	require.ErrorIs(t, err, context.Canceled)
}

func TestProbeMarksURLTestConnections(t *testing.T) {
	outbound := &probeStubOutbound{tag: "a"}
	marked := func(ctx context.Context, _ string, _ N.Dialer) (uint16, error) {
		if !interrupt.IsURLTestConnectionFromContext(ctx) {
			return 0, errors.New("unmarked")
		}
		return 10, nil
	}
	history := NewHistoryStorage()
	defer history.Close()
	for _, storage := range []*HistoryStorage{history, nil} {
		result, err := storage.Probe(context.Background(), outbound, "", ProbeOptions{Timeout: time.Minute, Test: marked})
		require.NoError(t, err)
		require.NoError(t, result.Err)
	}
}
