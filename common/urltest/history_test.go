package urltest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/common/observable"

	"github.com/stretchr/testify/require"
)

func unavailable(result Result) bool {
	return result.Known && result.History == nil
}

func probeResult(delay uint16, err error) ProbeOptions {
	return ProbeOptions{
		Timeout: time.Minute,
		Test: func(context.Context, string, N.Dialer) (uint16, error) {
			return delay, err
		},
	}
}

func TestHistoryKeepsOnlyAcceptedDelaySamples(t *testing.T) {
	history := NewHistoryStorage()
	outbound := &probeStubOutbound{tag: "a"}
	check := func(current, previous uint16, available bool) {
		t.Helper()
		result := history.LoadResult(outbound, "")
		var got uint16
		if result.History != nil {
			got = result.History.Delay
		}
		require.Equal(t, current, got)
		require.Equal(t, previous, result.PreviousDelay)
		require.Equal(t, available, result.History != nil)
	}
	check(0, 0, false)
	require.False(t, unavailable(history.LoadResult(outbound, "")))
	history.Store(outbound, "", &adapter.URLTestHistory{Delay: 0})
	check(0, 0, true)

	_, err := history.Probe(context.Background(), outbound, "", probeResult(101, nil))
	require.NoError(t, err)
	check(101, 0, true)

	_, err = history.Probe(context.Background(), outbound, "", probeResult(0, errors.New("failed")))
	require.NoError(t, err)
	check(0, 0, false)
	require.True(t, unavailable(history.LoadResult(outbound, "")))

	_, err = history.Probe(context.Background(), outbound, "", probeResult(50, nil))
	require.NoError(t, err)
	check(50, 50, true)
	_, err = history.Probe(context.Background(), outbound, "", probeResult(70, nil))
	require.NoError(t, err)
	check(70, 50, true)
}

func TestHistoryRejectsOlderProbeResults(t *testing.T) {
	history := NewHistoryStorage()
	outbound := &probeStubOutbound{tag: "a"}
	call := &probeCall{}
	older := history.BeginProbe()
	applied, _, _ := history.finishProbe(call, outbound, defaultLink, history.BeginProbe(), 101, nil, false)
	require.True(t, applied)
	applied, _, _ = history.finishProbe(call, outbound, defaultLink, older, 10, errors.New("old failure"), false)
	require.False(t, applied)
	require.EqualValues(t, 101, history.LoadLatest(outbound).Delay)
}

func TestHistoryConnectionFailureAppliesToEveryLink(t *testing.T) {
	history := NewHistoryStorage()
	outbound := &probeStubOutbound{tag: "a"}
	history.Store(outbound, groupLink, &adapter.URLTestHistory{Time: time.Now(), Delay: 10})
	history.Store(outbound, providerLink, &adapter.URLTestHistory{Time: time.Now(), Delay: 20})
	sequence := history.BeginProbe()

	require.True(t, history.MarkConnectionFailure(outbound))
	require.False(t, history.MarkConnectionFailure(outbound))
	require.True(t, unavailable(history.LoadResult(outbound, groupLink)))
	require.True(t, unavailable(history.LoadResult(outbound, providerLink)))
	require.True(t, unavailable(history.LoadResult(outbound, "https://other.test")))
	require.Nil(t, history.LoadLatest(outbound))
	require.True(t, history.HasResultAfter(outbound, groupLink, sequence))

	applied, _, _ := history.finishProbe(&probeCall{}, outbound, providerLink, sequence, 30, nil, false)
	require.True(t, applied)
	require.EqualValues(t, 30, history.LoadResult(outbound, providerLink).History.Delay)
	require.EqualValues(t, 10, history.LoadResult(outbound, groupLink).History.Delay)
	require.False(t, history.LoadResult(outbound, "https://other.test").Known)
}

func TestHistoryConnectionFailureOfUnknownOutbound(t *testing.T) {
	history := NewHistoryStorage()
	outbound := &probeStubOutbound{tag: "a"}
	require.True(t, history.MarkConnectionFailure(outbound))
	require.True(t, unavailable(history.LoadResult(outbound, "")))
	history.Store(outbound, groupLink, nil)
	require.False(t, history.MarkConnectionFailure(outbound))
}

func TestHistoryRemoveForgetsOutbound(t *testing.T) {
	history := NewHistoryStorage()
	removed := &probeStubOutbound{tag: "a"}
	kept := &probeStubOutbound{tag: "a"}
	history.Store(removed, "", &adapter.URLTestHistory{Delay: 10})
	history.Store(kept, "", &adapter.URLTestHistory{Delay: 20})
	history.Remove(removed)
	require.False(t, history.LoadResult(removed, "").Known)
	require.EqualValues(t, 20, history.LoadLatest(kept).Delay)
}

func TestHistoryNotifiesChanges(t *testing.T) {
	history := NewHistoryStorage()
	outbound := &probeStubOutbound{tag: "a"}
	subscriber := observable.NewSubscriber[struct{}](1)
	history.AddUpdateHook(subscriber)
	subscription, _ := subscriber.Subscription()
	expectNotified := func(notified bool) {
		t.Helper()
		select {
		case <-subscription:
			require.True(t, notified)
		default:
			require.False(t, notified)
		}
	}
	_, err := history.Probe(context.Background(), outbound, "", probeResult(10, nil))
	require.NoError(t, err)
	expectNotified(true)
	require.True(t, history.MarkConnectionFailure(outbound))
	expectNotified(true)
	require.False(t, history.MarkConnectionFailure(outbound))
	expectNotified(false)
	history.Remove(outbound)
	expectNotified(true)
	history.Remove(outbound)
	expectNotified(false)
}
