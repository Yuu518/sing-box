package route

import (
	"context"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/trafficcontrol"
	"github.com/sagernet/sing-tun"
	"github.com/sagernet/sing/common/bufio"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

func TestPreMatchFakeIPTrackerReceivesSelectedAddress(t *testing.T) {
	router, metadata := newPreMatchQUICRouter(t, time.Minute)
	router.dnsTransport = &preMatchQUICDNSManager{fakeIP: &preMatchFakeIPTransport{}}
	router.dns = &stubResetDNSRouter{}
	router.outbound = &preMatchQUICOutbounds{outbound: &preMatchQUICOutbound{}}
	manager := trafficcontrol.NewManager()
	router.AppendTracker(manager)
	metadata.Destination = M.ParseSocksaddr("198.18.0.1:443")
	metadata.DestinationAddresses = []netip.Addr{netip.MustParseAddr("2001:db8::2"), netip.MustParseAddr("192.0.2.2")}
	result := router.PreMatch(metadata, nil)
	require.Equal(t, adapter.PreMatchFlow, result.Action)
	require.Equal(t, netip.MustParseAddrPort("192.0.2.2:443"), result.Destination)
	tracker := result.NewTracker()
	tracker.AttachFlow(&preMatchQUICHandle{tracker: tracker})
	defer tracker.CloseFlow(tun.FlowCloseFinished)
	connections := manager.Connections()
	require.Len(t, connections, 1)
	require.Equal(t, "dual.example", connections[0].Metadata.DomainHost())
	require.Equal(t, result.Destination.Addr(), connections[0].Metadata.DestinationIP())
}

func TestRouteConnectionTracksSelectedDestinationIP(t *testing.T) {
	for _, testCase := range []struct {
		name     string
		network  string
		remote   string
		expected netip.Addr
	}{
		{"tcp second candidate", N.NetworkTCP, "192.0.2.2:443", netip.MustParseAddr("192.0.2.2")},
		{"udp second candidate", N.NetworkUDP, "192.0.2.2:443", netip.MustParseAddr("192.0.2.2")},
		{"proxy address", N.NetworkTCP, "192.0.2.3:1080", netip.Addr{}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			router, metadata := newPreMatchQUICRouter(t, time.Minute)
			input, client := net.Pipe()
			defer client.Close()
			output, server := net.Pipe()
			defer server.Close()
			outbound := &destinationTestOutbound{conn: &destinationTestConn{Conn: output, remote: M.ParseSocksaddr(testCase.remote)}}
			router.outbound = &preMatchQUICOutbounds{outbound: outbound}
			router.connection = NewConnectionManager(router.ctx, logger.NOP())
			manager := trafficcontrol.NewManager()
			router.AppendTracker(manager)
			metadata.Destination = M.ParseSocksaddr("dual.example:443")
			metadata.DestinationAddresses = []netip.Addr{netip.MustParseAddr("2001:db8::2"), netip.MustParseAddr("192.0.2.2")}
			if testCase.network == N.NetworkUDP {
				router.RoutePacketConnectionEx(router.ctx, bufio.NewUnbindPacketConn(input), metadata, nil)
			} else {
				router.RouteConnectionEx(router.ctx, input, metadata, nil)
			}
			connections := manager.Connections()
			require.Len(t, connections, 1)
			require.Equal(t, testCase.expected, connections[0].Metadata.DestinationIP())
		})
	}
}

type destinationTestOutbound struct {
	preMatchQUICOutbound
	conn net.Conn
}

func (*destinationTestOutbound) Network() []string { return []string{N.NetworkTCP, N.NetworkUDP} }

func (o *destinationTestOutbound) DialContext(_ context.Context, _ string, destination M.Socksaddr) (net.Conn, error) {
	if destination.IsIPv6() {
		return nil, net.ErrClosed
	}
	return o.conn, nil
}

func (o *destinationTestOutbound) ListenPacket(_ context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	if destination.IsIPv6() {
		return nil, net.ErrClosed
	}
	return bufio.NewUnbindPacketConn(o.conn), nil
}

type destinationTestConn struct {
	net.Conn
	remote M.Socksaddr
}

func (c *destinationTestConn) RemoteAddr() net.Addr { return c.remote.TCPAddr() }

type preMatchFakeIPTransport struct{ adapter.FakeIPTransport }

func (*preMatchFakeIPTransport) Store() adapter.FakeIPStore { return &preMatchFakeIPStore{} }

type preMatchFakeIPStore struct{ adapter.FakeIPStore }

func (*preMatchFakeIPStore) Contains(netip.Addr) bool { return true }

func (*preMatchFakeIPStore) Lookup(netip.Addr) (string, bool) { return "dual.example", true }

func (*stubResetDNSRouter) LookupECHPublicName(string) string { return "" }
