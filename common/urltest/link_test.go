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
	history.StoreLinkHistory("a", groupLink, &adapter.URLTestHistory{Time: time.Now(), Delay: 10})
	history.StoreLinkHistory("a", providerLink, &adapter.URLTestHistory{Time: time.Now(), Delay: 200})
	require.Equal(t, uint16(10), history.LoadLinkHistory("a", groupLink).Delay)
	require.Equal(t, uint16(200), history.LoadLinkHistory("a", providerLink).Delay)
	require.Equal(t, uint16(200), history.LoadURLTestHistory("a").Delay)

	history.StoreLinkHistory("a", providerLink, nil)
	require.Equal(t, uint16(10), history.LoadLinkHistory("a", groupLink).Delay)
	require.False(t, history.IsLinkUnavailable("a", groupLink))
	require.True(t, history.IsLinkUnavailable("a", providerLink))
	require.True(t, history.IsUnavailable("a"))

	results := history.LoadLinkResults([]HistoryKey{{Tag: "a", Link: groupLink}, {Tag: "a", Link: "https://other.test"}})
	require.NotNil(t, results[0].History)
	require.False(t, results[1].Known)

	history.StoreURLTestHistory("b", &adapter.URLTestHistory{Delay: 30})
	require.NotNil(t, history.LoadLinkHistory("b", ""))
	require.NotNil(t, history.LoadLinkHistory("b", defaultLink))
}

func TestHistoryMarkUnavailableAppliesToEveryLink(t *testing.T) {
	history := NewHistoryStorage()
	history.StoreLinkHistory("a", groupLink, &adapter.URLTestHistory{Time: time.Now(), Delay: 10})
	require.True(t, history.MarkURLTestUnavailable("a"))
	require.False(t, history.MarkURLTestUnavailable("a"))
	require.True(t, history.IsLinkUnavailable("a", groupLink))
	require.True(t, history.IsLinkUnavailable("a", providerLink))

	history.StoreLinkHistory("a", providerLink, &adapter.URLTestHistory{Time: time.Now(), Delay: 20})
	require.True(t, history.IsLinkUnavailable("a", groupLink))
	require.False(t, history.IsLinkUnavailable("a", "https://other.test"))
	require.Nil(t, history.LoadLinkHistory("a", "https://other.test"))

	history.DeleteUnavailableURLTestHistory(func(string) bool { return true })
	require.False(t, history.IsLinkUnavailable("a", groupLink))
	require.NotNil(t, history.LoadLinkHistory("a", providerLink))
}

func TestProbeShortTimeoutKeepsAvailableResult(t *testing.T) {
	history := NewHistoryStorage()
	defer history.Close()
	timeoutTest := func(ctx context.Context, _ string, _ N.Dialer) (uint16, error) {
		<-ctx.Done()
		return 0, ctx.Err()
	}

	available := &probeStubOutbound{tag: "available"}
	history.StoreLinkHistory("available", providerLink, &adapter.URLTestHistory{Time: time.Now(), Delay: 10})
	result, err := history.Probe(context.Background(), available, providerLink, ProbeOptions{Timeout: 20 * time.Millisecond, Test: timeoutTest})
	require.NoError(t, err)
	require.True(t, result.Inconclusive)
	require.False(t, result.Applied)
	require.ErrorIs(t, result.Err, context.DeadlineExceeded)
	require.NotNil(t, history.LoadLinkHistory("available", providerLink))

	unknown := &probeStubOutbound{tag: "unknown"}
	result, err = history.Probe(context.Background(), unknown, providerLink, ProbeOptions{Timeout: 20 * time.Millisecond, Test: timeoutTest})
	require.NoError(t, err)
	require.False(t, result.Inconclusive)
	require.True(t, result.Applied)
	require.True(t, history.IsLinkUnavailable("unknown", providerLink))

	refused := &probeStubOutbound{tag: "refused"}
	history.StoreLinkHistory("refused", providerLink, &adapter.URLTestHistory{Time: time.Now(), Delay: 10})
	result, err = history.Probe(context.Background(), refused, providerLink, ProbeOptions{Timeout: 20 * time.Millisecond, Test: func(context.Context, string, N.Dialer) (uint16, error) {
		return 0, errors.New("connection refused")
	}})
	require.NoError(t, err)
	require.False(t, result.Inconclusive)
	require.True(t, result.Applied)
	require.True(t, history.IsLinkUnavailable("refused", providerLink))
}
