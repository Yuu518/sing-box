package urltest

import (
	"errors"
	"testing"

	"github.com/sagernet/sing-box/adapter"

	"github.com/stretchr/testify/require"
)

func TestHistoryKeepsOnlyAcceptedDelaySamples(t *testing.T) {
	history := NewHistoryStorage()
	check := func(current, previous uint16, available bool) {
		t.Helper()
		result := history.LoadURLTestResults([]string{"a"})[0]
		var got uint16
		if result.History != nil {
			got = result.History.Delay
		}
		require.Equal(t, current, got)
		require.Equal(t, previous, result.PreviousDelay)
		require.Equal(t, available, result.History != nil)
	}
	check(0, 0, false)
	require.False(t, history.IsUnavailable("a"))
	history.StoreURLTestHistory("a", &adapter.URLTestHistory{Delay: 0})
	check(0, 0, true)

	older := history.BeginProbe()
	applied, _ := history.FinishProbe("a", history.BeginProbe(), 101, nil)
	require.True(t, applied)
	applied, _ = history.FinishProbe("a", older, 10, errors.New("old failure"))
	require.False(t, applied)
	check(101, 0, true)
	history.UpdateURLTestHistory(map[string]*adapter.URLTestHistory{"a": history.LoadURLTestHistory("a")}, nil)
	check(101, 0, true)

	history.UpdateURLTestHistory(nil, []string{"a"})
	check(0, 0, false)
	require.True(t, history.IsUnavailable("a"))
	history.UpdateURLTestHistory(map[string]*adapter.URLTestHistory{"a": {Delay: 50}}, []string{"a"})
	check(50, 50, true)
	require.False(t, history.IsUnavailable("a"))
}

func TestHistoryMarkUnavailableKeepsProbeSequence(t *testing.T) {
	history := NewHistoryStorage()
	sequence := history.BeginProbe()
	require.True(t, history.MarkURLTestUnavailable("a"))
	require.True(t, history.IsUnavailable("a"))
	require.False(t, history.MarkURLTestUnavailable("a"))
	applied, _ := history.FinishProbe("a", sequence, 30, nil)
	require.True(t, applied)
	require.Equal(t, uint16(30), history.LoadURLTestHistory("a").Delay)
}

func TestHistoryDeleteUnavailableKeepsAvailable(t *testing.T) {
	history := NewHistoryStorage()
	history.StoreURLTestHistory("alive", &adapter.URLTestHistory{Delay: 10})
	history.DeleteURLTestHistory("removed")
	history.DeleteURLTestHistory("kept")
	history.DeleteUnavailableURLTestHistory(func(tag string) bool { return tag != "kept" })
	results := history.LoadURLTestResults([]string{"alive", "removed", "kept"})
	require.NotNil(t, results[0].History)
	require.False(t, results[1].Known)
	require.True(t, results[2].Known)
}
