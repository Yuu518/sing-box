package group

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/urltest"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

type countingTest struct {
	access sync.Mutex
	calls  map[N.Dialer]int
	block  map[N.Dialer]chan struct{}
	delay  map[N.Dialer]uint16
}

func newCountingTest() *countingTest {
	return &countingTest{
		calls: make(map[N.Dialer]int),
		block: make(map[N.Dialer]chan struct{}),
		delay: make(map[N.Dialer]uint16),
	}
}

func (c *countingTest) test(ctx context.Context, _ string, detour N.Dialer) (uint16, error) {
	c.access.Lock()
	c.calls[detour]++
	block := c.block[detour]
	delay, loaded := c.delay[detour]
	c.access.Unlock()
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	if !loaded {
		return 0, errors.New("unavailable")
	}
	return delay, nil
}

func (c *countingTest) count(detour N.Dialer) int {
	c.access.Lock()
	defer c.access.Unlock()
	return c.calls[detour]
}

func (c *countingTest) setDelay(detour N.Dialer, delay uint16) {
	c.access.Lock()
	defer c.access.Unlock()
	c.delay[detour] = delay
}

func (c *countingTest) setBlock(detour N.Dialer, block chan struct{}) {
	c.access.Lock()
	defer c.access.Unlock()
	c.block[detour] = block
}

func TestProviderReplacementIsRetested(t *testing.T) {
	previous, replacement := newStubOutbound("node"), newStubOutbound("node")
	history := urltest.NewHistoryStorage()
	defer history.Close()
	test := newCountingTest()
	test.setDelay(previous, 10)
	test.setDelay(replacement, 20)
	provider := &mutableTestProvider{members: []adapter.Outbound{previous}}
	u := newProviderURLTest(t, history, provider, test.test)
	require.Eventually(t, func() bool { return history.LoadLatest(previous) != nil }, time.Second, time.Millisecond)
	require.Eventually(t, func() bool { return u.Selected(N.NetworkTCP) == adapter.Outbound(previous) }, time.Second, time.Millisecond)

	provider.setMembers(replacement)
	history.Remove(previous)
	require.NoError(t, u.onProviderUpdated("p"))
	require.Eventually(t, func() bool { return history.LoadLatest(replacement) != nil }, time.Second, time.Millisecond)
	require.EqualValues(t, 20, history.LoadLatest(replacement).Delay)
	require.Equal(t, 1, test.count(replacement))
	require.False(t, history.LoadResult(previous, "").Known)
	require.Eventually(t, func() bool { return u.Selected(N.NetworkTCP) == adapter.Outbound(replacement) }, time.Second, time.Millisecond)
	require.Equal(t, []string{"node"}, u.All())
}

func TestProviderReplacementRetestedAfterOldCheckCompletes(t *testing.T) {
	previous, replacement := newStubOutbound("node"), newStubOutbound("node")
	history := urltest.NewHistoryStorage()
	defer history.Close()
	test := newCountingTest()
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseCheck := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseCheck()
	test.setBlock(previous, release)
	test.setDelay(previous, 10)
	test.setDelay(replacement, 20)
	provider := &mutableTestProvider{members: []adapter.Outbound{previous}}
	u := newProviderURLTest(t, history, provider, test.test)
	require.Eventually(t, func() bool { return test.count(previous) == 1 }, time.Second, time.Millisecond)

	provider.setMembers(replacement)
	require.NoError(t, u.onProviderUpdated("p"))
	history.Remove(previous)
	releaseCheck()
	require.Eventually(t, func() bool { return history.LoadLatest(replacement) != nil }, time.Second, time.Millisecond)
	require.Equal(t, 1, test.count(replacement))
	require.False(t, history.LoadResult(previous, "").Known)
}

func TestProviderUpdateRetestsOnlyUntestedMembers(t *testing.T) {
	kept, previous, replacement := newStubOutbound("kept"), newStubOutbound("node"), newStubOutbound("node")
	history := urltest.NewHistoryStorage()
	defer history.Close()
	test := newCountingTest()
	test.setDelay(kept, 10)
	test.setDelay(previous, 20)
	test.setDelay(replacement, 30)
	provider := &mutableTestProvider{members: []adapter.Outbound{kept, previous}}
	u := newProviderURLTest(t, history, provider, test.test)
	require.Eventually(t, func() bool {
		return history.LoadLatest(kept) != nil && history.LoadLatest(previous) != nil
	}, time.Second, time.Millisecond)

	provider.setMembers(kept, replacement)
	history.Remove(previous)
	require.NoError(t, u.onProviderUpdated("p"))
	require.Eventually(t, func() bool { return history.LoadLatest(replacement) != nil }, time.Second, time.Millisecond)
	require.Equal(t, 1, test.count(kept))
	require.Equal(t, 1, test.count(replacement))
}

func TestProviderUpdatesCoalesceIntoOneRefresh(t *testing.T) {
	first, second := newStubOutbound("first"), newStubOutbound("second")
	history := urltest.NewHistoryStorage()
	defer history.Close()
	test := newCountingTest()
	release := make(chan struct{})
	defer close(release)
	test.setBlock(first, release)
	test.setDelay(first, 10)
	test.setDelay(second, 20)
	provider := &mutableTestProvider{members: []adapter.Outbound{first}}
	u := newProviderURLTest(t, history, provider, test.test)
	require.Eventually(t, func() bool { return test.count(first) == 1 }, time.Second, time.Millisecond)

	provider.setMembers(first, second)
	for range 10 {
		require.NoError(t, u.onProviderUpdated("p"))
	}
	require.Never(t, func() bool { return test.count(second) > 0 }, 50*time.Millisecond, time.Millisecond)
	test.setBlock(first, nil)
	release <- struct{}{}
	require.Eventually(t, func() bool { return history.LoadLatest(second) != nil }, time.Second, time.Millisecond)
	require.Never(t, func() bool { return test.count(second) > 1 }, 50*time.Millisecond, time.Millisecond)
	require.Equal(t, 1, test.count(first))
}
