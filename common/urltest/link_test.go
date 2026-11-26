package urltest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

const (
	groupLink    = "https://group.test"
	providerLink = "https://provider.test"
)

func TestHistoryKeepsResultsPerLink(t *testing.T) {
	history := NewHistoryStorage()
	outbound := &probeStubOutbound{tag: "a"}
	history.Store(outbound, groupLink, &adapter.URLTestHistory{Time: time.Now(), Delay: 10})
	history.Store(outbound, providerLink, &adapter.URLTestHistory{Time: time.Now(), Delay: 200})
	require.Equal(t, uint16(10), history.LoadResult(outbound, groupLink).History.Delay)
	require.Equal(t, uint16(200), history.LoadResult(outbound, providerLink).History.Delay)
	require.Equal(t, uint16(200), history.LoadLatest(outbound).Delay)

	history.Store(outbound, providerLink, nil)
	require.Equal(t, uint16(10), history.LoadResult(outbound, groupLink).History.Delay)
	require.True(t, unavailable(history.LoadResult(outbound, providerLink)))
	require.Nil(t, history.LoadLatest(outbound))

	results := history.LoadResults([]HistoryKey{{Outbound: outbound, Link: groupLink}, {Outbound: outbound, Link: "https://other.test"}})
	require.NotNil(t, results[0].History)
	require.False(t, results[1].Known)

	other := &probeStubOutbound{tag: "b"}
	history.Store(other, "", &adapter.URLTestHistory{Delay: 30})
	require.NotNil(t, history.LoadResult(other, "").History)
	require.NotNil(t, history.LoadResult(other, defaultLink).History)
}

func TestProbeShortTimeoutKeepsAvailableResult(t *testing.T) {
	history := NewHistoryStorage()
	defer history.Close()
	timeoutTest := func(ctx context.Context, _ string, _ N.Dialer) (uint16, error) {
		<-ctx.Done()
		return 0, ctx.Err()
	}

	available := &probeStubOutbound{tag: "available"}
	history.Store(available, providerLink, &adapter.URLTestHistory{Time: time.Now(), Delay: 10})
	result, err := history.Probe(context.Background(), available, providerLink, ProbeOptions{Timeout: 20 * time.Millisecond, Test: timeoutTest})
	require.NoError(t, err)
	require.True(t, result.Inconclusive)
	require.False(t, result.Applied)
	require.ErrorIs(t, result.Err, context.DeadlineExceeded)
	require.NotNil(t, history.LoadResult(available, providerLink).History)

	unknown := &probeStubOutbound{tag: "unknown"}
	result, err = history.Probe(context.Background(), unknown, providerLink, ProbeOptions{Timeout: 20 * time.Millisecond, Test: timeoutTest})
	require.NoError(t, err)
	require.False(t, result.Inconclusive)
	require.True(t, result.Applied)
	require.True(t, unavailable(history.LoadResult(unknown, providerLink)))

	refused := &probeStubOutbound{tag: "refused"}
	history.Store(refused, providerLink, &adapter.URLTestHistory{Time: time.Now(), Delay: 10})
	result, err = history.Probe(context.Background(), refused, providerLink, ProbeOptions{Timeout: 20 * time.Millisecond, Test: func(context.Context, string, N.Dialer) (uint16, error) {
		return 0, errors.New("connection refused")
	}})
	require.NoError(t, err)
	require.False(t, result.Inconclusive)
	require.True(t, result.Applied)
	require.True(t, unavailable(history.LoadResult(refused, providerLink)))
}
