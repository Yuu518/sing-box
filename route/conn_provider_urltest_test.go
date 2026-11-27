package route

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/outbound"
	"github.com/sagernet/sing-box/common/urltest"
	"github.com/sagernet/sing-box/log"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service"

	"github.com/stretchr/testify/require"
)

type stubProviderOutbound struct {
	outbound.Adapter
}

func (s *stubProviderOutbound) DialContext(context.Context, string, M.Socksaddr) (net.Conn, error) {
	return nil, errors.New("dial failed")
}

func (s *stubProviderOutbound) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return nil, errors.New("listen failed")
}

// A provider outbound is not registered with the outbound manager: a failed
// connection through it must still reach the group that health checks it.
func TestFailedConnectionChecksProviderOutbound(t *testing.T) {
	ctx := service.ContextWithDefaultRegistry(context.Background())
	history := urltest.NewHistoryStorage()
	service.MustRegisterPtr(ctx, history)

	providerNode := &stubProviderOutbound{
		Adapter: outbound.NewAdapter("http", "node-1", []string{N.NetworkTCP}, nil),
	}
	history.AddProviderOutbound(providerNode)
	history.StoreURLTestHistoryForOutbound(providerNode, &adapter.URLTestHistory{
		Time:  time.Now(),
		Delay: 42,
	})

	group := newStubRouteURLTestGroup("auto")
	service.MustRegister[adapter.OutboundManager](ctx, &stubRouteOutboundManager{outbounds: []adapter.Outbound{group}})
	manager := NewConnectionManager(ctx, log.NewNOPFactory().NewLogger("connection"))
	manager.checkFailedOutbound([]adapter.Outbound{group, providerNode}, N.NetworkTCP, M.ParseSocksaddr("example.org:443"), errors.New("connection refused"))

	require.Equal(t, []string{"node-1"}, group.Reported())
	require.NotNil(t, history.LoadURLTestHistoryForOutbound(providerNode))
}
