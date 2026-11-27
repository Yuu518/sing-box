package group

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	U "github.com/sagernet/sing-box/common/urltest"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

func TestProviderReplacementDoesNotInheritFailoverState(t *testing.T) {
	previous := &providerUpdateTestOutbound{tag: "node"}
	replacement := &providerUpdateTestOutbound{tag: "node"}
	history := U.NewHistoryStorage()
	defer history.Close()
	history.AddProviderOutbound(previous)
	manager := &providerUpdateTestOutboundManager{outbounds: map[string]adapter.Outbound{"node": previous}}
	g := newBareURLTestGroup(&URLTestGroup{outbound: manager, history: history})
	g.storeOutbounds([]string{"node"}, []adapter.Outbound{previous})
	g.recordProbeFailure(previous)
	g.probeAccess.Lock()
	g.fallbackProbeStateLocked(previous).nextProbe = time.Now().Add(time.Hour)
	g.lastVerifyProbe["node"] = verifyProbeRecord{outbound: previous, time: time.Now()}
	g.probeAccess.Unlock()
	g.recordConnectionFailure(previous, M.ParseSocksaddr("a.example:443"))
	g.recordConnectionFailure(previous, M.ParseSocksaddr("b.example:443"))

	history.AddProviderOutbound(replacement)
	manager.outbounds["node"] = replacement
	g.storeOutbounds([]string{"node"}, []adapter.Outbound{replacement})
	g.recordConnectionFailure(previous, M.ParseSocksaddr("c.example:443"))
	g.recordConnectionFailure(replacement, M.ParseSocksaddr("c.example:443"))
	require.False(t, history.IsUnavailable("node"))
	require.Equal(t, time.Second, g.nextRecoveryProbeDelay(replacement, time.Second))

	g.pruneRemovedOutbounds()
	g.probeAccess.Lock()
	defer g.probeAccess.Unlock()
	require.NotContains(t, g.fallbackStates, "node")
	require.NotContains(t, g.lastVerifyProbe, "node")
	require.Contains(t, g.connectionFailures, "node")
	require.True(t, g.connectionFailures["node"].outbound == adapter.Outbound(replacement))
	require.Len(t, g.connectionFailures["node"].destinations, 1)
}

func TestProviderReplacementProbeNotBlockedByPreviousProbe(t *testing.T) {
	previous := &providerUpdateTestOutbound{tag: "node"}
	replacement := &providerUpdateTestOutbound{tag: "node"}
	history := U.NewHistoryStorage()
	defer history.Close()
	history.AddProviderOutbound(previous)
	manager := &providerUpdateTestOutboundManager{outbounds: map[string]adapter.Outbound{"node": previous}}
	g := newBareURLTestGroup(&URLTestGroup{outbound: manager, history: history})
	defer g.Close()
	g.storeOutbounds([]string{"node"}, []adapter.Outbound{previous})
	previousStarted := make(chan struct{})
	release := make(chan struct{})
	var replacementProbes atomic.Int32
	g.urlTestFunc = func(ctx context.Context, link string, detour N.Dialer) (uint16, error) {
		if detour == adapter.Outbound(previous) {
			close(previousStarted)
			select {
			case <-release:
			case <-ctx.Done():
			}
			return 0, errors.New("previous server is unavailable")
		}
		replacementProbes.Add(1)
		return 10, nil
	}
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()

	g.startProbe(previous, false, g)
	select {
	case <-previousStarted:
	case <-time.After(time.Second):
		t.Fatal("probe of the previous instance did not start")
	}
	history.AddProviderOutbound(replacement)
	manager.outbounds["node"] = replacement
	g.storeOutbounds([]string{"node"}, []adapter.Outbound{replacement})
	g.startProbe(replacement, false, g)
	require.Eventually(t, func() bool { return replacementProbes.Load() == 1 }, time.Second, time.Millisecond)
	require.Eventually(t, func() bool { return history.LoadURLTestHistoryForOutbound(replacement) != nil }, time.Second, time.Millisecond)

	close(release)
	require.Eventually(t, func() bool {
		g.probeAccess.Lock()
		defer g.probeAccess.Unlock()
		return len(g.probing) == 0
	}, time.Second, time.Millisecond)
	require.NotNil(t, history.LoadURLTestHistoryForOutbound(replacement))
}

func TestProviderUpdateRetestsOnlyUntestedMembers(t *testing.T) {
	kept := &measuredProviderOutbound{providerUpdateTestOutbound: providerUpdateTestOutbound{tag: "kept"}}
	previous := &providerUpdateTestOutbound{tag: "node"}
	replacement := &measuredProviderOutbound{providerUpdateTestOutbound: providerUpdateTestOutbound{tag: "node"}}
	history := U.NewHistoryStorage()
	defer history.Close()
	history.AddProviderOutbound(kept)
	history.AddProviderOutbound(previous)
	require.True(t, history.StoreURLTestHistoryForOutbound(kept, &adapter.URLTestHistory{Time: time.Now(), Delay: 10}))
	history.AddProviderOutbound(replacement)
	manager := &providerUpdateTestOutboundManager{outbounds: map[string]adapter.Outbound{"kept": kept, "node": replacement}}
	g := newBareURLTestGroup(&URLTestGroup{outbound: manager, history: history})
	g.storeOutbounds([]string{"kept", "node"}, []adapter.Outbound{kept, previous})
	g.selectedOutboundTCP.Store(kept)
	g.started.Store(true)
	g.lastActive.Store(time.Now())
	u := &URLTest{ctx: context.Background(), outbound: manager, group: g, providers: map[string]adapter.Provider{"p": &providerUpdateTestProvider{tag: "p", outbounds: []adapter.Outbound{kept, replacement}}}, providerTags: []string{"p"}, outboundsCache: make(map[string][]adapter.Outbound)}
	require.NoError(t, u.onProviderUpdated("p"))
	require.Eventually(t, func() bool {
		u.providerUpdateCheck.access.Lock()
		defer u.providerUpdateCheck.access.Unlock()
		return !u.providerUpdateCheck.running
	}, time.Second, time.Millisecond)
	require.Positive(t, replacement.calls.Load())
	require.Zero(t, kept.calls.Load())
	require.NotNil(t, history.LoadURLTestHistoryForOutbound(kept))
}
