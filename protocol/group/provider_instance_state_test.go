package group

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/urltest"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

func TestProviderReplacementDoesNotInheritFailoverState(t *testing.T) {
	previous, replacement := newStubOutbound("node"), newStubOutbound("node")
	history := urltest.NewHistoryStorage()
	defer history.Close()
	provider := &mutableTestProvider{members: []adapter.Outbound{previous}}
	u := newProviderURLTest(t, history, provider, func(context.Context, string, N.Dialer) (uint16, error) {
		return 0, errors.New("unavailable")
	})
	g := u.group
	require.Eventually(t, func() bool { return history.LoadResult(previous, "").Known }, time.Second, time.Millisecond)
	g.recordProbeFailure(previous)
	g.recordConnectionFailure(previous, M.ParseSocksaddr("a.example:443"))

	provider.setMembers(replacement)
	require.NoError(t, u.onProviderUpdated("p"))
	history.Remove(previous)
	require.Equal(t, time.Second, g.nextRecoveryProbeDelay(replacement, time.Second))
	g.pruneFailoverStates()
	g.probeAccess.Lock()
	defer g.probeAccess.Unlock()
	_, previousState := g.fallbackStates[previous]
	_, replacementState := g.fallbackStates[replacement]
	_, replacementFailures := g.connectionFailures[replacement]
	require.False(t, previousState)
	require.False(t, replacementState)
	require.False(t, replacementFailures)
}

func TestProviderReplacementProbeNotBlockedByPreviousProbe(t *testing.T) {
	previous, replacement := newStubOutbound("node"), newStubOutbound("node")
	history := urltest.NewHistoryStorage()
	defer history.Close()
	previousStarted := make(chan struct{}, 1)
	release := make(chan struct{})
	defer close(release)
	var blockPrevious atomic.Bool
	var replacementProbes atomic.Int32
	provider := &mutableTestProvider{members: []adapter.Outbound{previous}}
	u := newProviderURLTest(t, history, provider, func(ctx context.Context, _ string, detour N.Dialer) (uint16, error) {
		if detour == N.Dialer(previous) {
			if !blockPrevious.Load() {
				return 10, nil
			}
			previousStarted <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
			}
			return 0, errors.New("previous server is unavailable")
		}
		replacementProbes.Add(1)
		return 20, nil
	})
	g := u.group
	require.Eventually(t, func() bool { return history.LoadLatest(previous) != nil }, time.Second, time.Millisecond)
	blockPrevious.Store(true)
	g.startProbe(previous, false, g)
	select {
	case <-previousStarted:
	case <-time.After(time.Second):
		t.Fatal("probe of the previous instance did not start")
	}
	provider.setMembers(replacement)
	require.NoError(t, u.onProviderUpdated("p"))
	g.startProbe(replacement, false, g)
	require.Eventually(t, func() bool { return history.LoadLatest(replacement) != nil }, time.Second, time.Millisecond)
	require.Positive(t, replacementProbes.Load())
}
