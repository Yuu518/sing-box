package group

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/urltest"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/json/badoption"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/common/observable"

	"github.com/stretchr/testify/require"
)

func newTestSelector(t *testing.T, ctx context.Context, tag string, options option.SelectorOutboundOptions, test urltest.TestFunc) *Selector {
	t.Helper()
	raw, err := NewSelector(ctx, nil, log.NewNOPFactory().Logger(), tag, options)
	require.NoError(t, err)
	selector := raw.(*Selector)
	require.NoError(t, selector.Start(adapter.StartStateStart, nil))
	if selector.tester != nil {
		selector.tester.testFunc = test
	}
	scope := adapter.NewScope(ctx, log.NewNOPFactory().Logger())
	t.Cleanup(func() { _ = scope.Close() })
	require.NoError(t, selector.Start(adapter.StartStateStarted, scope))
	return selector
}

func TestSelectorTestsMembersOnlyWithInterval(t *testing.T) {
	a, b := newStubOutbound("a"), newStubOutbound("b")
	manager := newStubOutboundManager(a, b)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)
	var calls atomic.Int32
	test := func(_ context.Context, _ string, leaf N.Dialer) (uint16, error) {
		calls.Add(1)
		if leaf == a {
			return 0, errors.New("unavailable")
		}
		return 30, nil
	}

	manual := newTestSelector(t, ctx, "manual", option.SelectorOutboundOptions{Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}}}, test)
	require.Nil(t, manual.tester)

	selector := newTestSelector(t, ctx, "select", option.SelectorOutboundOptions{
		Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}},
		Interval:  badoption.Duration(10 * time.Minute),
	}, test)
	require.NotNil(t, selector.tester)
	require.Eventually(t, func() bool {
		return unavailable(history.LoadResult(a, "")) && history.LoadLatest(b) != nil
	}, time.Second, time.Millisecond)
	require.EqualValues(t, 30, history.LoadLatest(b).Delay)
	require.EqualValues(t, 2, calls.Load())
	require.Same(t, a, selector.Selected(N.NetworkTCP))
}

func TestSelectorPeriodicTestsFollowActivity(t *testing.T) {
	a := newStubOutbound("a")
	manager := newStubOutboundManager(a)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)
	var calls atomic.Int32
	selector := newTestSelector(t, ctx, "select", option.SelectorOutboundOptions{
		Outbounds:   []option.OutboundReference{{Tag: "a"}},
		Interval:    badoption.Duration(10 * time.Millisecond),
		IdleTimeout: badoption.Duration(time.Hour),
	}, func(context.Context, string, N.Dialer) (uint16, error) {
		calls.Add(1)
		return 10, nil
	})
	require.Eventually(t, func() bool { return calls.Load() == 1 }, time.Second, time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	require.EqualValues(t, 1, calls.Load())

	conn, err := selector.DialContext(ctx, N.NetworkTCP, M.ParseSocksaddr("example.org:443"))
	require.NoError(t, err)
	defer conn.Close()
	require.Eventually(t, func() bool { return calls.Load() >= 4 }, time.Second, time.Millisecond)
	require.NoError(t, selector.tester.Close())
	stopped := calls.Load()
	time.Sleep(50 * time.Millisecond)
	require.LessOrEqual(t, calls.Load(), stopped+1)
}

func TestSelectorAndURLTestKeepResultsOfTheirOwnLinks(t *testing.T) {
	const (
		selectorLink = "https://selector.test"
		groupLink    = "https://group.test"
	)
	a, b := newStubOutbound("a"), newStubOutbound("b")
	manager := newStubOutboundManager(a, b)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)
	newTestSelector(t, ctx, "select", option.SelectorOutboundOptions{
		Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}},
		URL:       selectorLink,
		Interval:  badoption.Duration(10 * time.Minute),
	}, func(_ context.Context, link string, leaf N.Dialer) (uint16, error) {
		if link != selectorLink {
			return 0, errors.New("unexpected link")
		}
		if leaf == a {
			return 0, errors.New("blocked for selector link")
		}
		return 40, nil
	})
	require.Eventually(t, func() bool {
		return history.LoadResult(a, selectorLink).Known && history.LoadResult(b, selectorLink).Known
	}, time.Second, time.Millisecond)

	u := newStartedURLTest(t, ctx, "auto", option.URLTestOutboundOptions{Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}}, URL: groupLink})
	require.False(t, history.LoadResult(a, groupLink).Known)
	history.Store(a, groupLink, &adapter.URLTestHistory{Time: time.Now(), Delay: 10})
	history.Store(b, groupLink, &adapter.URLTestHistory{Time: time.Now(), Delay: 50})
	u.group.performUpdateCheck()
	require.Same(t, a, u.Selected(N.NetworkTCP))
	require.True(t, unavailable(history.LoadResult(a, selectorLink)))
	require.EqualValues(t, 10, history.LoadResult(a, groupLink).History.Delay)
}

func TestURLTestRecoversAfterConnectionFailure(t *testing.T) {
	a, b := newStubOutbound("a"), newStubOutbound("b")
	manager := newStubOutboundManager(a, b)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)
	u := newStartedURLTest(t, ctx, "auto", option.URLTestOutboundOptions{Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}}})
	const link = "https://other.test"
	storeDelay(history, a, 10)
	history.Store(a, link, &adapter.URLTestHistory{Time: time.Now(), Delay: 10})
	storeDelay(history, b, 100)
	u.group.performUpdateCheck()
	require.Same(t, a, u.Selected(N.NetworkTCP))
	u.group.startUpdates()

	require.True(t, history.MarkConnectionFailure(a))
	require.False(t, history.MarkConnectionFailure(a))
	require.True(t, unavailable(history.LoadResult(a, link)))
	require.Eventually(t, func() bool { return u.Selected(N.NetworkTCP) == b }, time.Second, time.Millisecond)

	probeDelay(t, history, a, 12, nil)
	require.Eventually(t, func() bool { return u.Selected(N.NetworkTCP) == a }, time.Second, time.Millisecond)
	require.EqualValues(t, 10, history.LoadResult(a, link).History.Delay)
}

func TestNestedGroupNotificationsConverge(t *testing.T) {
	a, b, c := newStubOutbound("a"), newStubOutbound("b"), newStubOutbound("c")
	manager := newStubOutboundManager(a, b, c)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)
	selector := newTestSelector(t, ctx, "select", option.SelectorOutboundOptions{Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}}}, nil)
	manager.Add(selector)
	inner := newStartedURLTest(t, ctx, "inner", option.URLTestOutboundOptions{Outbounds: []option.OutboundReference{{Tag: "select"}, {Tag: "c"}}})
	manager.Add(inner)
	outer := newStartedURLTest(t, ctx, "outer", option.URLTestOutboundOptions{
		Outbounds: []option.OutboundReference{{Tag: "inner"}, {Tag: "c"}}, Fallback: &option.URLTestFallbackOptions{Enabled: true},
	})
	manager.Add(outer)
	storeDelay(history, a, 10)
	storeDelay(history, b, 200)
	storeDelay(history, c, 100)
	inner.group.performUpdateCheck()
	outer.group.performUpdateCheck()
	require.Same(t, selector, inner.Selected(N.NetworkTCP))
	require.Same(t, inner, outer.Selected(N.NetworkTCP))
	inner.group.startUpdates()
	outer.group.startUpdates()

	updates := observable.NewSubscriber[struct{}](1)
	history.AddUpdateHook(updates)
	updated, _ := updates.Subscription()
	quiet := func() {
		t.Helper()
		require.Eventually(t, func() bool {
			select {
			case <-updated:
				return false
			case <-time.After(30 * time.Millisecond):
				return true
			}
		}, 2*time.Second, time.Millisecond)
	}

	require.True(t, selector.SelectOutbound("b"))
	require.Eventually(t, func() bool { return inner.Selected(N.NetworkTCP) == c }, time.Second, time.Millisecond)
	quiet()
	require.Same(t, inner, outer.Selected(N.NetworkTCP))
	require.Same(t, c, selectedOutbound(outer, N.NetworkTCP, false))

	deleteDelay(history, c)
	require.Eventually(t, func() bool { return inner.Selected(N.NetworkTCP) == selector }, time.Second, time.Millisecond)
	quiet()
	require.Same(t, inner, outer.Selected(N.NetworkTCP))
	require.Same(t, b, selectedOutbound(outer, N.NetworkTCP, false))

	storeDelay(history, c, 100)
	deleteDelay(history, b)
	require.Eventually(t, func() bool { return inner.Selected(N.NetworkTCP) == c }, time.Second, time.Millisecond)
	quiet()
	require.Same(t, inner, outer.Selected(N.NetworkTCP))
	require.Same(t, c, selectedOutbound(outer, N.NetworkTCP, false))
}
