package group

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/urltest"
	"github.com/sagernet/sing-box/option"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

func TestURLTestIgnoresResultsOfOtherLinks(t *testing.T) {
	const (
		groupLink    = "https://group.test"
		providerLink = "https://provider.test"
	)
	a, b := newStubOutbound("a"), newStubOutbound("b")
	manager := newStubOutboundManager(a, b)
	history := urltest.NewHistoryStorage()
	ctx := newTestContext(t, manager, history)
	u := newStartedURLTest(t, ctx, "group", option.URLTestOutboundOptions{Outbounds: []string{"a", "b"}, URL: groupLink})
	manager.Add(u)
	history.StoreLinkHistory("a", providerLink, &adapter.URLTestHistory{Time: time.Now(), Delay: 10})
	history.StoreLinkHistory("b", groupLink, &adapter.URLTestHistory{Time: time.Now(), Delay: 100})
	u.PerformUpdateCheck()
	require.Same(t, b, u.Selected(N.NetworkTCP))

	var testAccess sync.Mutex
	var tested []string
	u.group.urlTestFunc = func(_ context.Context, link string, detour N.Dialer) (uint16, error) {
		testAccess.Lock()
		tested = append(tested, detour.(adapter.Outbound).Tag()+" "+link)
		testAccess.Unlock()
		return 20, nil
	}
	u.group.CheckOutbounds(ctx, false)
	require.Equal(t, []string{"a " + groupLink}, tested)
	require.Equal(t, uint16(20), history.LoadLinkHistory("a", groupLink).Delay)
	require.Equal(t, uint16(10), history.LoadLinkHistory("a", providerLink).Delay)
	require.Same(t, a, u.Selected(N.NetworkTCP))

	history.StoreLinkHistory("a", providerLink, nil)
	u.PerformUpdateCheck()
	require.Same(t, a, u.Selected(N.NetworkTCP))
	require.NotNil(t, history.LoadLinkHistory("a", groupLink))
}
