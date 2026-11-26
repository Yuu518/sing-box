package group

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/urltest"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

func TestURLTestOutageKeepsLastMemberUntilRecovery(t *testing.T) {
	for _, mode := range []string{"urltest", "fallback"} {
		t.Run(mode, func(t *testing.T) {
			a, b, c := newStubOutbound("a"), newStubOutbound("b"), newStubOutbound("c")
			manager := newStubOutboundManager(a, b, c)
			history := urltest.NewHistoryStorage()
			ctx := newTestContext(t, manager, history)
			u := newStartedURLTest(t, ctx, "group", option.URLTestOutboundOptions{
				Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}, {Tag: "c"}}, Fallback: &option.URLTestFallbackOptions{Enabled: mode == "fallback"},
			})
			manager.Add(u)
			u.group.lastFailureCheck.Store(time.Now().UnixNano())
			u.group.fallbackProbeInterval = time.Hour
			storeDelay(history, a, 10)
			storeDelay(history, b, 100)
			storeDelay(history, c, 200)
			u.group.performUpdateCheck()
			require.Same(t, a, u.Selected(N.NetworkTCP))

			offline := errors.New("offline")
			for _, leaf := range []adapter.Outbound{b, a, c} {
				probeDelay(t, history, leaf, 0, offline)
				u.group.performUpdateCheck()
			}
			require.Same(t, c, u.Selected(N.NetworkTCP))
			require.Same(t, c, u.Selected(N.NetworkUDP))

			c.dialFunc = func(context.Context, string, M.Socksaddr) (net.Conn, error) { return nil, offline }
			u.group.testFunc = func(context.Context, string, N.Dialer) (uint16, error) { return 0, offline }
			_, err := u.URLTest(ctx)
			require.NoError(t, err)
			for range 3 {
				_, err = u.DialContext(ctx, N.NetworkTCP, M.ParseSocksaddr("example.org:443"))
				require.ErrorIs(t, err, offline)
				require.Eventually(t, func() bool {
					u.group.probeAccess.Lock()
					defer u.group.probeAccess.Unlock()
					return len(u.group.probing) == 0
				}, time.Second, time.Millisecond)
				require.Same(t, c, u.Selected(N.NetworkTCP))
				require.Same(t, c, u.Selected(N.NetworkUDP))
			}

			u.group.testFunc = func(_ context.Context, _ string, leaf N.Dialer) (uint16, error) {
				if leaf == b {
					return 90, nil
				}
				return 0, offline
			}
			_, err = u.URLTest(ctx)
			require.NoError(t, err)
			require.Same(t, b, u.Selected(N.NetworkTCP))
			require.Same(t, b, u.Selected(N.NetworkUDP))
		})
	}
}

func TestURLTestBatchUsesConfirmedAlternatives(t *testing.T) {
	for _, mode := range []string{"urltest", "fallback"} {
		for _, scenario := range []struct {
			name      string
			order     []string
			available string
			untestedC bool
			selected  []string
		}{
			{"offline", []string{"a", "b", "c"}, "", false, []string{"a", "a", "a"}},
			{"available-last", []string{"a", "c", "b"}, "c", false, []string{"a", "c", "c"}},
			{"available-first", []string{"c", "a", "b"}, "c", false, []string{"a", "c", "c"}},
			{"slow-untested", []string{"a", "b", "c"}, "b", true, []string{"a", "b", "b"}},
		} {
			t.Run(mode+"/"+scenario.name, func(t *testing.T) {
				a, b, c := newStubOutbound("a"), newStubOutbound("b"), newStubOutbound("c")
				manager := newStubOutboundManager(a, b, c)
				history := urltest.NewHistoryStorage()
				ctx, cancel := context.WithCancel(newTestContext(t, manager, history))
				u := newStartedURLTest(t, ctx, "group", option.URLTestOutboundOptions{
					Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}, {Tag: "c"}}, Fallback: &option.URLTestFallbackOptions{Enabled: mode == "fallback"},
				})
				u.group.fallbackProbeInterval = time.Hour
				storeDelay(history, a, 10)
				storeDelay(history, b, 100)
				if !scenario.untestedC {
					storeDelay(history, c, 200)
				}
				u.group.performUpdateCheck()
				release := make(map[string]chan struct{})
				for _, tag := range scenario.order {
					release[tag] = make(chan struct{})
				}
				test := func(ctx context.Context, _ string, detour N.Dialer) (uint16, error) {
					tag := detour.(adapter.Outbound).Tag()
					select {
					case <-release[tag]:
					case <-ctx.Done():
						return 0, ctx.Err()
					}
					if tag == scenario.available {
						return 90, nil
					}
					return 0, errors.New("offline")
				}
				applied := make(chan struct{}, len(release))
				done := make(chan struct{})
				go func() {
					defer close(done)
					batch := newURLTestBatch(ctx, manager, history, u.logger, test)
					batch.onLeafResult = func(batch *urlTestBatch) {
						u.group.refresh(batch)
						applied <- struct{}{}
					}
					batch.collect(u.group.loadMembers(), u.group.link, u.group.interval, true)
					u.group.runningTest.Store(batch)
					batch.test(u.group.link, true)
					u.group.runningTest.Store(nil)
					u.group.performUpdateCheck()
				}()
				defer func() {
					cancel()
					<-done
				}()
				for i, tag := range scenario.order {
					close(release[tag])
					select {
					case <-applied:
					case <-time.After(time.Second):
						t.Fatalf("probe result for %s was not applied", tag)
					}
					require.Equal(t, scenario.selected[i], u.Selected(N.NetworkTCP).Tag())
					require.Equal(t, scenario.selected[i], u.Selected(N.NetworkUDP).Tag())
				}
				<-done
				require.Equal(t, scenario.selected[2], u.Selected(N.NetworkTCP).Tag())
			})
		}
	}
}

func TestURLTestBatchHonorsConcurrentDialProbes(t *testing.T) {
	for _, scenario := range []struct {
		name     string
		fallback bool
		cold     bool
	}{
		{"urltest", false, false}, {"fallback", true, false},
		{"urltest-cold", false, true}, {"fallback-cold", true, true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			a, b, c := newStubOutbound("a"), newStubOutbound("b"), newStubOutbound("c")
			manager := newStubOutboundManager(a, b, c)
			history := urltest.NewHistoryStorage()
			ctx, cancel := context.WithCancel(newTestContext(t, manager, history))
			u := newStartedURLTest(t, ctx, "group", option.URLTestOutboundOptions{
				Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}, {Tag: "c"}}, Fallback: &option.URLTestFallbackOptions{Enabled: scenario.fallback},
			})
			manager.Add(u)
			u.group.fallbackProbeInterval = time.Hour
			if !scenario.cold {
				storeDelay(history, a, 10)
				storeDelay(history, b, 100)
				storeDelay(history, c, 200)
			}
			u.group.performUpdateCheck()

			first := map[N.Dialer]*atomic.Bool{a: {}, b: {}, c: {}}
			started, release := make(chan struct{}, len(first)), make(chan struct{})
			offline := errors.New("offline")
			u.group.testFunc = func(ctx context.Context, _ string, leaf N.Dialer) (uint16, error) {
				if !first[leaf].Swap(true) {
					started <- struct{}{}
					select {
					case <-release:
					case <-ctx.Done():
					}
					return 0, offline
				}
				if leaf == c {
					return 90, nil
				}
				return 0, offline
			}
			done := make(chan struct{})
			go func() {
				defer close(done)
				_, _ = u.URLTest(ctx)
			}()
			defer func() {
				cancel()
				<-done
			}()
			for range first {
				select {
				case <-started:
				case <-time.After(time.Second):
					t.Fatal("batch probes did not start")
				}
			}
			check := func(leaf adapter.Outbound) {
				t.Helper()
				u.CheckOutbound(leaf, N.NetworkTCP, M.ParseSocksaddr("example.org:443"))
				require.Eventually(t, func() bool {
					u.group.probeAccess.Lock()
					defer u.group.probeAccess.Unlock()
					return len(u.group.probing) == 0
				}, time.Second, time.Millisecond)
			}
			check(a)
			require.True(t, unavailable(history.LoadResult(a, "")))
			expected := a
			if scenario.cold {
				expected = b
			}
			require.Same(t, expected, u.Selected(N.NetworkTCP))
			require.Same(t, expected, u.Selected(N.NetworkUDP))
			check(c)
			require.Same(t, c, u.Selected(N.NetworkTCP))
			require.Same(t, c, u.Selected(N.NetworkUDP))
			close(release)
			<-done
			require.Same(t, c, u.Selected(N.NetworkTCP))
			require.Same(t, c, u.Selected(N.NetworkUDP))
		})
	}
}

func TestURLTestColdStartSkipsFailedLeafAliases(t *testing.T) {
	a, tcp, udp := newStubOutbound("a"), newStubOutbound("tcp", N.NetworkTCP), newStubOutbound("udp", N.NetworkUDP)
	manager := newStubOutboundManager(a, tcp, udp)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)
	first := newStartedURLTest(t, ctx, "first", option.URLTestOutboundOptions{Outbounds: []option.OutboundReference{{Tag: "a"}}})
	second := newStartedURLTest(t, ctx, "second", option.URLTestOutboundOptions{Outbounds: []option.OutboundReference{{Tag: "a"}}})
	manager.Add(first)
	manager.Add(second)
	group := newStartedURLTest(t, ctx, "group", option.URLTestOutboundOptions{
		Outbounds: []option.OutboundReference{{Tag: "first"}, {Tag: "second"}, {Tag: "tcp"}, {Tag: "udp"}}, Fallback: &option.URLTestFallbackOptions{Enabled: true},
	})
	group.group.lastFailureCheck.Store(time.Now().UnixNano())
	require.Same(t, first, group.Selected(N.NetworkTCP))
	history.MarkConnectionFailure(a)
	group.group.performUpdateCheck()
	require.Same(t, tcp, group.Selected(N.NetworkTCP))
	require.Same(t, udp, group.Selected(N.NetworkUDP))
	history.MarkConnectionFailure(udp)
	history.MarkConnectionFailure(tcp)
	group.group.performUpdateCheck()
	require.Same(t, tcp, group.Selected(N.NetworkTCP))
	require.Same(t, udp, group.Selected(N.NetworkUDP))
	storeDelay(history, a, 10)
	group.group.performUpdateCheck()
	require.Same(t, first, group.Selected(N.NetworkTCP))
	require.Same(t, first, group.Selected(N.NetworkUDP))
}

func TestURLTestStartsWithSharedUnavailableHistory(t *testing.T) {
	a, b := newStubOutbound("a"), newStubOutbound("b")
	manager := newStubOutboundManager(a, b)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)
	for _, leaf := range []adapter.Outbound{a, b} {
		probeDelay(t, history, leaf, 0, errors.New("offline"))
	}
	var groups []*URLTest
	for _, tag := range []string{"urltest", "fallback"} {
		group := newStartedURLTest(t, ctx, tag, option.URLTestOutboundOptions{
			Outbounds: []option.OutboundReference{{Tag: "a"}, {Tag: "b"}}, Fallback: &option.URLTestFallbackOptions{Enabled: tag == "fallback"},
		})
		manager.Add(group)
		group.group.lastFailureCheck.Store(time.Now().UnixNano())
		require.Same(t, a, group.Selected(N.NetworkUDP))
		group.group.performUpdateCheck()
		require.Same(t, a, group.Selected(N.NetworkUDP))
		groups = append(groups, group)
	}
	probeDelay(t, history, b, 90, nil)
	for _, group := range groups {
		group.group.performUpdateCheck()
		require.Same(t, b, group.Selected(N.NetworkTCP))
		require.Same(t, b, group.Selected(N.NetworkUDP))
	}
}

func TestURLTestNestedMemberLosesProtocol(t *testing.T) {
	both, tcp, udp := newStubOutbound("both"), newStubOutbound("tcp", N.NetworkTCP), newStubOutbound("udp", N.NetworkUDP)
	manager := newStubOutboundManager(both, tcp, udp)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)
	raw, err := NewSelector(ctx, nil, log.NewNOPFactory().Logger(), "selector", option.SelectorOutboundOptions{Outbounds: []option.OutboundReference{{Tag: "both"}, {Tag: "tcp"}}})
	require.NoError(t, err)
	selector := raw.(*Selector)
	require.NoError(t, selector.Start(adapter.StartStateStart, nil))
	manager.Add(selector)
	child := newStartedURLTest(t, ctx, "child", option.URLTestOutboundOptions{Outbounds: []option.OutboundReference{{Tag: "selector"}}})
	manager.Add(child)
	parent := newStartedURLTest(t, ctx, "parent", option.URLTestOutboundOptions{Outbounds: []option.OutboundReference{{Tag: "child"}, {Tag: "udp"}}})
	storeDelay(history, both, 10)
	storeDelay(history, tcp, 10)
	child.group.performUpdateCheck()
	parent.group.performUpdateCheck()
	require.Same(t, child, parent.Selected(N.NetworkUDP))
	require.True(t, selector.SelectOutbound("tcp"))
	require.Same(t, child, parent.Selected(N.NetworkTCP))
	require.Nil(t, child.Selected(N.NetworkUDP))
	require.Same(t, udp, parent.Selected(N.NetworkUDP))
	parent.group.performUpdateCheck()
	require.Same(t, udp, parent.Selected(N.NetworkUDP))
}
