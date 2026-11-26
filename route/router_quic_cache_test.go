package route

import (
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"os"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/expiringmap"
	"github.com/sagernet/sing-box/common/interrupt"
	"github.com/sagernet/sing-box/common/sniff"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/option"
	R "github.com/sagernet/sing-box/route/rule"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

func TestRouterQUICSniffCacheCloseWithoutParent(t *testing.T) {
	router := &Router{quicSniffCache: expiringmap.NewWithLimit[quicSniffCacheKey, quicSniffEntry](time.Minute, 16)}
	t.Cleanup(router.quicSniffCache.Close)
	metadata := quicCloseMetadata()
	router.recordQUICSniff(&metadata)
	onClose := router.wrapQUICSniffIdleCache(metadata, nil)
	require.NotNil(t, onClose)
	router.quicSniffCache.Clear()
	onClose(nil)
	entry, loaded := router.quicSniffCache.Load(newQUICSniffCacheKey(&metadata, metadata.Destination))
	require.True(t, loaded)
	require.Equal(t, quicSniffEntry{domain: metadata.Domain, client: metadata.Client}, entry)
}

func TestRoutePacketConnectionQUICResetDuringSniff(t *testing.T) {
	router, metadata := newPreMatchQUICRouter(t, time.Minute)
	router.dns = &stubResetDNSRouter{}
	router.httpClientManager = &stubHTTPClientManager{}
	outbound := &quicTestOutbound{}
	router.outbound = &preMatchQUICOutbounds{outbound: outbound}
	action := &R.RuleActionSniff{PacketSniffers: []sniff.PacketSniffer{
		func(_ context.Context, m *adapter.InboundContext, _ []byte) error {
			router.ResetNetwork()
			m.Protocol = C.ProtocolQUIC
			m.Domain = "old.example"
			return nil
		},
	}}
	router.rules = []adapter.Rule{&preMatchQUICRule{action: action}}
	router.RoutePacketConnectionEx(router.ctx, &quicTestPacketConn{packet: []byte{0xc0}}, metadata, nil)
	require.Equal(t, "old.example", outbound.metadata.Domain)
	action.PacketSniffers = nil
	router.RoutePacketConnectionEx(router.ctx, &quicTestPacketConn{packet: quicShortPacket()}, metadata, nil)
	require.Equal(t, metadata.Domain, outbound.metadata.Domain)
	require.Empty(t, outbound.metadata.Protocol)
}

func TestRoutePacketConnectionQUICDomainSource(t *testing.T) {
	for _, testCase := range []struct {
		name     string
		sni      string
		expected string
	}{
		{"no SNI", "", "current.example"},
		{"SNI matches reverse mapping", "reverse.example", "reverse.example"},
		{"different SNI", "sniffed.example", "sniffed.example"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			router, metadata := newPreMatchQUICRouter(t, time.Minute)
			outbound := &quicTestOutbound{}
			router.outbound = &preMatchQUICOutbounds{outbound: outbound}
			action := &R.RuleActionSniff{PacketSniffers: []sniff.PacketSniffer{
				func(_ context.Context, m *adapter.InboundContext, _ []byte) error {
					m.Protocol = C.ProtocolQUIC
					m.Client = C.ClientFirefox
					if testCase.sni != "" {
						m.Domain = testCase.sni
					}
					return nil
				},
			}}
			router.rules = []adapter.Rule{&preMatchQUICRule{action: action}}
			router.RoutePacketConnectionEx(router.ctx, &quicTestPacketConn{packet: []byte{0xc0}}, metadata, nil)
			if testCase.sni == "" {
				require.Equal(t, "reverse.example", outbound.metadata.DomainHost())
			}
			action.PacketSniffers = nil
			metadata.Domain = "current.example"
			router.RoutePacketConnectionEx(router.ctx, &quicTestPacketConn{packet: quicShortPacket()}, metadata, nil)
			require.Equal(t, C.ProtocolQUIC, outbound.metadata.Protocol)
			require.Equal(t, C.ClientFirefox, outbound.metadata.Client)
			require.Equal(t, testCase.expected, outbound.metadata.DomainHost())
		})
	}
}

func TestRoutePacketConnectionIncompleteQUICDoesNotRestoreDomain(t *testing.T) {
	router, metadata := newPreMatchQUICRouter(t, time.Minute)
	outbound := &quicTestOutbound{}
	router.outbound = &preMatchQUICOutbounds{outbound: outbound}
	action := &R.RuleActionSniff{PacketSniffers: []sniff.PacketSniffer{
		func(_ context.Context, m *adapter.InboundContext, _ []byte) error {
			m.Protocol = C.ProtocolQUIC
			return sniff.ErrNeedMoreData
		},
	}}
	router.rules = []adapter.Rule{&preMatchQUICRule{action: action}}
	router.RoutePacketConnectionEx(router.ctx, &quicTestPacketConn{packet: []byte{0xc0}}, metadata, nil)
	require.ErrorIs(t, outbound.metadata.SniffError, sniff.ErrNeedMoreData)
	action.PacketSniffers = nil
	metadata.Domain = "current.example"
	router.RoutePacketConnectionEx(router.ctx, &quicTestPacketConn{packet: quicShortPacket()}, metadata, nil)
	require.Equal(t, "current.example", outbound.metadata.Domain)
	require.Empty(t, outbound.metadata.Protocol)
}

func TestRoutePacketConnectionQUICHandshakeDuringRouting(t *testing.T) {
	router, metadata := newPreMatchQUICRouter(t, time.Minute)
	outbound := &quicTestOutbound{}
	router.outbound = &preMatchQUICOutbounds{outbound: outbound}
	action := &R.RuleActionSniff{PacketSniffers: []sniff.PacketSniffer{
		func(_ context.Context, m *adapter.InboundContext, packet []byte) error {
			m.Protocol = C.ProtocolQUIC
			if packet[0] == 0xc1 {
				return sniff.ErrNeedMoreData
			}
			m.Domain = "old.example"
			return nil
		},
	}}
	router.rules = []adapter.Rule{&preMatchQUICRule{action: action}}
	router.AppendTracker(&quicHandshakeTracker{onRoute: func() {
		require.Equal(t, adapter.PreMatchContinue, router.PreMatch(metadata, []byte{0xc1}).Action)
	}})
	router.RoutePacketConnectionEx(router.ctx, &quicTestPacketConn{packet: []byte{0xc0}}, metadata, nil)
	require.Equal(t, "old.example", outbound.metadata.DomainHost())
	action.PacketSniffers = nil
	router.RoutePacketConnectionEx(router.ctx, &quicTestPacketConn{packet: quicShortPacket()}, metadata, nil)
	require.Equal(t, metadata.Domain, outbound.metadata.DomainHost())
	require.Empty(t, outbound.metadata.Protocol)
}

type quicHandshakeTracker struct {
	adapter.ConnectionTracker
	onRoute func()
}

func (t *quicHandshakeTracker) RoutedPacketConnection(_ context.Context, conn N.PacketConn, _ adapter.InboundContext, _ adapter.Rule, _ adapter.Outbound) N.PacketConn {
	if t.onRoute != nil {
		t.onRoute()
		t.onRoute = nil
	}
	return conn
}

type quicTestPacketConn struct {
	quicClosePacketConn
	packet []byte
}

func (c *quicTestPacketConn) SetReadDeadline(time.Time) error { return nil }

func (c *quicTestPacketConn) ReadPacket(buffer *buf.Buffer) (M.Socksaddr, error) {
	if len(c.packet) == 0 {
		return M.Socksaddr{}, os.ErrDeadlineExceeded
	}
	_, err := buffer.Write(c.packet)
	c.packet = nil
	return M.ParseSocksaddr("1.1.1.1:443"), err
}

type quicTestOutbound struct {
	preMatchQUICOutbound
	metadata adapter.InboundContext
}

func (o *quicTestOutbound) NewPacketConnection(_ context.Context, conn N.PacketConn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	o.metadata = metadata
	conn.Close()
	if onClose != nil {
		onClose(nil)
	}
}

func TestRouterQUICSniffCacheInterrupt(t *testing.T) {
	for _, testCase := range []struct {
		name        string
		withParent  bool
		closedCache bool
	}{
		{name: "with parent", withParent: true},
		{name: "without parent"},
		{name: "closed cache", withParent: true, closedCache: true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			router := &Router{quicSniffCache: expiringmap.NewWithLimit[quicSniffCacheKey, quicSniffEntry](time.Minute, 16)}
			t.Cleanup(router.quicSniffCache.Close)
			metadata := quicCloseMetadata()
			router.recordQUICSniff(&metadata)
			outer := &quicCloseGroup{group: interrupt.NewGroup()}
			inner := &quicCloseGroup{group: interrupt.NewGroup()}
			conn := &quicClosePacketConn{}
			parentCalls := 0
			var parent N.CloseHandlerFunc
			if testCase.withParent {
				parent = func(err error) {
					parentCalls++
					require.NoError(t, err)
					require.Equal(t, 1, outer.removals)
					require.Equal(t, 1, inner.removals)
					_, loaded := router.quicSniffCache.Load(newQUICSniffCacheKey(&metadata, metadata.Destination))
					require.Equal(t, !testCase.closedCache, loaded)
				}
			}
			var err error
			conn.onClose, err = registerInterrupt(connectionAttachers{outer.AttachConnection, inner.AttachConnection}, conn, router.wrapQUICSniffIdleCache(metadata, parent))
			require.NoError(t, err)
			if testCase.closedCache {
				router.quicSniffCache.Close()
			} else {
				router.quicSniffCache.Clear()
			}
			outer.group.Interrupt(true)
			inner.group.Interrupt(true)
			outer.group.Interrupt(true)
			require.Equal(t, 1, conn.closes)
			require.Equal(t, 1, outer.removals)
			require.Equal(t, 1, inner.removals)
			if testCase.withParent {
				require.Equal(t, 1, parentCalls)
			}
			entry, loaded := router.quicSniffCache.Load(newQUICSniffCacheKey(&metadata, metadata.Destination))
			require.Equal(t, !testCase.closedCache, loaded)
			if loaded {
				require.Equal(t, quicSniffEntry{domain: metadata.Domain, client: metadata.Client}, entry)
			}
		})
	}
}

func TestRouterQUICSniffCacheHandshakeResponseFailure(t *testing.T) {
	router := &Router{quicSniffCache: expiringmap.NewWithLimit[quicSniffCacheKey, quicSniffEntry](time.Minute, 16)}
	t.Cleanup(router.quicSniffCache.Close)
	metadata := quicCloseMetadata()
	router.recordQUICSniff(&metadata)
	group := &quicCloseGroup{group: interrupt.NewGroup()}
	handshakeErr := errors.New("write handshake response")
	conn := &quicClosePacketConn{handshakeErr: handshakeErr}
	remote := &quicCloseRemotePacketConn{}
	parentCalls := 0
	onClose, err := registerInterrupt(connectionAttachers{group.AttachConnection}, conn, router.wrapQUICSniffIdleCache(metadata, func(err error) {
		parentCalls++
		require.ErrorIs(t, err, handshakeErr)
		require.Equal(t, 1, conn.closes)
		require.Equal(t, 1, remote.closes)
		require.Equal(t, 1, group.removals)
		entry, loaded := router.quicSniffCache.Load(newQUICSniffCacheKey(&metadata, metadata.Destination))
		require.True(t, loaded)
		require.Equal(t, quicSniffEntry{domain: metadata.Domain, client: metadata.Client}, entry)
	}))
	require.NoError(t, err)
	manager := NewConnectionManager(context.Background(), logger.NOP())
	router.quicSniffCache.Clear()
	manager.NewPacketConnection(context.Background(), &quicCloseDialer{remote: remote}, conn, metadata, onClose)
	require.Equal(t, 1, parentCalls)
	group.group.Interrupt(true)
	require.Equal(t, 1, conn.closes)
	manager.NewPacketConnection(context.Background(), &quicCloseDialer{remote: &quicCloseRemotePacketConn{}}, &quicClosePacketConn{handshakeErr: handshakeErr}, metadata, nil)
}

func quicCloseMetadata() adapter.InboundContext {
	destination := M.ParseSocksaddr("1.1.1.1:443")
	return adapter.InboundContext{
		Protocol:         C.ProtocolQUIC,
		Source:           M.ParseSocksaddr("127.0.0.1:10000"),
		Destination:      destination,
		SniffDestination: destination,
		Domain:           "example.com",
		Client:           C.ClientChromium,
	}
}

type quicCloseGroup struct {
	adapter.OutboundGroup
	group    *interrupt.Group
	removals int
}

func (g *quicCloseGroup) AttachConnection(conn io.Closer) func() {
	remove := g.group.Add(conn, true)
	return func() {
		g.removals++
		remove()
	}
}

type quicClosePacketConn struct {
	N.PacketConn
	closes       int
	onClose      N.CloseHandlerFunc
	handshakeErr error
}

func (c *quicClosePacketConn) Close() error {
	c.closes++
	if c.onClose != nil {
		c.onClose(nil)
	}
	return nil
}

func (c *quicClosePacketConn) HandshakeSuccess() error {
	return c.handshakeErr
}

type quicCloseRemotePacketConn struct {
	net.PacketConn
	closes int
}

func (c *quicCloseRemotePacketConn) Close() error {
	c.closes++
	return nil
}

type quicCloseDialer struct {
	N.Dialer
	remote net.PacketConn
}

func (d *quicCloseDialer) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return d.remote, nil
}

func TestRouterQUICSniffCacheRefreshAndExpiry(t *testing.T) {
	router := &Router{quicSniffCache: expiringmap.NewWithLimit[quicSniffCacheKey, quicSniffEntry](200*time.Millisecond, 16)}
	t.Cleanup(router.quicSniffCache.Close)
	source := M.ParseSocksaddr("127.0.0.1:10000")
	destination := M.ParseSocksaddr("1.1.1.1:443")
	router.quicSniffCache.Store(quicSniffCacheKey{source: source, destination: destination}, quicSniffEntry{domain: "old.example", client: C.ClientFirefox})
	time.Sleep(120 * time.Millisecond)
	router.quicSniffCache.Store(quicSniffCacheKey{source: source, destination: destination}, quicSniffEntry{domain: "new.example", client: C.ClientChromium})
	time.Sleep(120 * time.Millisecond)
	entry, loaded := router.quicSniffCache.LoadAndRefresh(quicSniffCacheKey{source: source, destination: destination})
	require.True(t, loaded)
	require.Equal(t, quicSniffEntry{domain: "new.example", client: C.ClientChromium}, entry)
	require.Eventually(t, func() bool {
		return router.quicSniffCache.Len() == 0
	}, 2*time.Second, 10*time.Millisecond)
}

func TestRouterQUICSniffCacheLookupRefreshesTTL(t *testing.T) {
	router := &Router{quicSniffCache: expiringmap.NewWithLimit[quicSniffCacheKey, quicSniffEntry](200*time.Millisecond, 16)}
	t.Cleanup(router.quicSniffCache.Close)
	source := M.ParseSocksaddr("127.0.0.1:10000")
	destination := M.ParseSocksaddr("1.1.1.1:443")
	expected := quicSniffEntry{domain: "example.com", client: C.ClientChromium}
	router.quicSniffCache.Store(quicSniffCacheKey{source: source, destination: destination}, expected)
	time.Sleep(120 * time.Millisecond)
	entry, loaded := router.quicSniffCache.LoadAndRefresh(quicSniffCacheKey{source: source, destination: destination})
	require.True(t, loaded)
	require.Equal(t, expected, entry)
	time.Sleep(120 * time.Millisecond)
	entry, loaded = router.quicSniffCache.LoadAndRefresh(quicSniffCacheKey{source: source, destination: destination})
	require.True(t, loaded)
	require.Equal(t, expected, entry)
	require.Eventually(t, func() bool {
		return router.quicSniffCache.Len() == 0
	}, 2*time.Second, 10*time.Millisecond)
}

func TestRouterQUICSniffCacheRefreshesOnCloseAfterOriginalExpiry(t *testing.T) {
	router := &Router{quicSniffCache: expiringmap.NewWithLimit[quicSniffCacheKey, quicSniffEntry](20*time.Millisecond, 16)}
	t.Cleanup(router.quicSniffCache.Close)
	source := M.ParseSocksaddr("127.0.0.1:10000")
	destination := M.ParseSocksaddr("1.1.1.1:443")
	expected := quicSniffEntry{domain: "example.com", client: C.ClientChromium}
	metadata := quicCloseMetadata()
	router.recordQUICSniff(&metadata)
	closed := false
	onClose := router.wrapQUICSniffIdleCache(metadata, func(error) {
		closed = true
	})
	require.Eventually(t, func() bool {
		return router.quicSniffCache.Len() == 0
	}, time.Second, 10*time.Millisecond)
	onClose(nil)
	require.True(t, closed)
	entry, loaded := router.quicSniffCache.LoadAndRefresh(quicSniffCacheKey{source: source, destination: destination})
	require.True(t, loaded)
	require.Equal(t, expected, entry)
}

func TestRouterQUICSniffCacheCloseKeepsNewerOrECHEntry(t *testing.T) {
	router := &Router{quicSniffCache: expiringmap.NewWithLimit[quicSniffCacheKey, quicSniffEntry](time.Second, 16)}
	t.Cleanup(router.quicSniffCache.Close)
	source := M.ParseSocksaddr("127.0.0.1:10000")
	destination := M.ParseSocksaddr("1.1.1.1:443")
	older := quicCloseMetadata()
	older.Domain = "old.example"
	router.recordQUICSniff(&older)
	onClose := router.wrapQUICSniffIdleCache(older, nil)
	require.NotNil(t, onClose)
	echMetadata := adapter.InboundContext{
		Protocol:    C.ProtocolQUIC,
		Source:      source,
		Destination: destination,
		Client:      C.ClientChromium,
	}
	router.recordQUICSniff(&echMetadata)
	onClose(nil)
	entry, loaded := router.quicSniffCache.LoadAndRefresh(quicSniffCacheKey{source: source, destination: destination})
	require.True(t, loaded)
	require.Equal(t, quicSniffEntry{domain: "", client: C.ClientChromium}, entry)
}

func TestRouterQUICSniffCacheCloseUsesSniffDestination(t *testing.T) {
	router := &Router{quicSniffCache: expiringmap.NewWithLimit[quicSniffCacheKey, quicSniffEntry](time.Second, 16)}
	t.Cleanup(router.quicSniffCache.Close)
	source := M.ParseSocksaddr("127.0.0.1:10000")
	originDestination := M.ParseSocksaddr("1.1.1.1:443")
	metadata := quicCloseMetadata()
	metadata.Client = C.ClientSafari
	router.recordQUICSniff(&metadata)
	metadata.Destination = M.ParseSocksaddr("192.0.2.1:443")
	metadata.RouteOriginalDestination = M.ParseSocksaddr("192.0.2.2:443")
	onClose := router.wrapQUICSniffIdleCache(metadata, nil)
	require.NotNil(t, onClose)
	router.quicSniffCache.Clear()
	onClose(nil)
	entry, loaded := router.quicSniffCache.Load(quicSniffCacheKey{source: source, destination: originDestination})
	require.True(t, loaded)
	require.Equal(t, quicSniffEntry{domain: "example.com", client: C.ClientSafari}, entry)
}

func TestRouterQUICSniffCacheUnmapsIPv4MappedKeys(t *testing.T) {
	router := &Router{quicSniffCache: expiringmap.NewWithLimit[quicSniffCacheKey, quicSniffEntry](time.Minute, 16)}
	t.Cleanup(router.quicSniffCache.Close)
	mappedSource := M.SocksaddrFrom(netip.AddrFrom16(netip.MustParseAddr("127.0.0.1").As16()), 10000)
	mappedDest := M.SocksaddrFrom(netip.AddrFrom16(netip.MustParseAddr("1.1.1.1").As16()), 443)
	plainSource := M.ParseSocksaddr("127.0.0.1:10000")
	plainDest := M.ParseSocksaddr("1.1.1.1:443")
	expected := quicSniffEntry{domain: "example.com", client: C.ClientChromium}
	router.recordQUICSniff(&adapter.InboundContext{Protocol: C.ProtocolQUIC, Source: mappedSource, Destination: mappedDest, Domain: expected.domain, Client: expected.client})
	entry, loaded := router.quicSniffCache.Load(quicSniffCacheKey{source: plainSource, destination: plainDest})
	require.True(t, loaded)
	require.Equal(t, expected, entry)
}

func TestRouterQUICSniffCacheResetNetworkAndNilSafety(t *testing.T) {
	nilRouter := &Router{logger: logger.NOP()}
	metadata := quicCloseMetadata()
	nilRouter.recordQUICSniff(&metadata)
	require.False(t, nilRouter.restoreQUICSniff(context.Background(), &metadata, nil, quicShortPacket()))
	nilRouter.refreshQUICSniff(newQUICSniffCacheKey(&metadata, metadata.Destination), &quicSniffEntry{domain: "example.com"})

	router := &Router{
		logger:            logger.NOP(),
		httpClientManager: &stubHTTPClientManager{},
		dns:               &stubResetDNSRouter{},
		quicSniffCache:    expiringmap.NewWithLimit[quicSniffCacheKey, quicSniffEntry](time.Minute, 16),
	}
	t.Cleanup(router.quicSniffCache.Close)
	router.quicSniffCache.Store(newQUICSniffCacheKey(&metadata, metadata.Destination), quicSniffEntry{domain: "example.com", client: C.ClientChromium})
	require.Equal(t, 1, router.quicSniffCache.Len())
	router.ResetNetwork()
	require.Zero(t, router.quicSniffCache.Len())
}

func TestActionSniffQUICShortHeaderRequiresCacheAndEnabledQUIC(t *testing.T) {
	router := &Router{
		logger:         logger.NOP(),
		quicSniffCache: expiringmap.NewWithLimit[quicSniffCacheKey, quicSniffEntry](time.Minute, 16),
	}
	t.Cleanup(router.quicSniffCache.Close)

	defaultAction, err := R.NewRuleAction(context.Background(), logger.NOP(), option.RuleAction{
		Action: C.RuleActionTypeSniff,
	})
	require.NoError(t, err)
	dnsOnlyAction, err := R.NewRuleAction(context.Background(), logger.NOP(), option.RuleAction{
		Action:       C.RuleActionTypeSniff,
		SniffOptions: option.RouteActionSniff{Sniffer: []string{C.ProtocolDNS}},
	})
	require.NoError(t, err)

	source := M.ParseSocksaddr("127.0.0.1:10000")
	destination := M.ParseSocksaddr("1.1.1.1:443")

	newBuffered := func(data []byte) []*N.PacketBuffer {
		buffer := buf.NewPacket()
		buffer.Write(data)
		return []*N.PacketBuffer{{Buffer: buffer, Destination: destination}}
	}

	utpSYN := make([]byte, 20)
	utpSYN[0] = 0x41
	utpMeta := adapter.InboundContext{Source: source, Destination: destination}
	utpBuffers := newBuffered(utpSYN)
	_, _, _, err = router.actionSniff(context.Background(), &utpMeta, defaultAction.(*R.RuleActionSniff), nil, &quicClosePacketConn{}, nil, utpBuffers)
	N.ReleaseMultiPacketBuffer(utpBuffers)
	require.NoError(t, err)
	require.Equal(t, C.ProtocolBitTorrent, utpMeta.Protocol)

	uncachedMeta := adapter.InboundContext{Source: source, Destination: destination}
	uncachedBuffers := newBuffered(quicShortPacket())
	_, _, _, err = router.actionSniff(context.Background(), &uncachedMeta, defaultAction.(*R.RuleActionSniff), nil, &quicClosePacketConn{}, nil, uncachedBuffers)
	N.ReleaseMultiPacketBuffer(uncachedBuffers)
	require.NoError(t, err)
	require.Empty(t, uncachedMeta.Protocol)
	require.Empty(t, uncachedMeta.Domain)
	require.Error(t, uncachedMeta.SniffError)

	router.quicSniffCache.Store(quicSniffCacheKey{source: source, destination: destination}, quicSniffEntry{domain: "example.com", client: C.ClientChromium})

	multiRuleMeta := adapter.InboundContext{Source: source, Destination: destination}
	cachedConn := bufio.NewCachedPacketConn(&quicClosePacketConn{}, buf.As(quicShortPacket()), destination)
	_, multiBuffers, packetConn, err := router.actionSniff(context.Background(), &multiRuleMeta, dnsOnlyAction.(*R.RuleActionSniff), nil, cachedConn, nil, nil)
	require.Same(t, cachedConn, packetConn)
	require.Len(t, multiBuffers, 1)
	require.Equal(t, destination, multiBuffers[0].Destination)
	require.NoError(t, err)
	require.Empty(t, multiRuleMeta.Protocol)
	require.Error(t, multiRuleMeta.SniffError)

	_, _, _, err = router.actionSniff(context.Background(), &multiRuleMeta, defaultAction.(*R.RuleActionSniff), nil, packetConn, nil, multiBuffers)
	N.ReleaseMultiPacketBuffer(multiBuffers)
	require.NoError(t, err)
	require.Equal(t, C.ProtocolQUIC, multiRuleMeta.Protocol)
	require.Equal(t, "example.com", multiRuleMeta.Domain)
	require.Equal(t, C.ClientChromium, multiRuleMeta.Client)
	require.NoError(t, multiRuleMeta.SniffError)

	var sniffMeta adapter.InboundContext
	require.Error(t, sniff.PeekPacket(context.Background(), &sniffMeta, quicShortPacket(), defaultPacketSniffers...))
	require.Empty(t, sniffMeta.Protocol)
}

type stubHTTPClientManager struct{ adapter.HTTPClientManager }

func (*stubHTTPClientManager) ResetNetwork() {}

type stubResetDNSRouter struct{ adapter.DNSRouter }

func (*stubResetDNSRouter) ResetNetwork() {}

func TestRouterQUICSniffRestoreKeepsReverseMappedDomain(t *testing.T) {
	router := &Router{
		logger:         logger.NOP(),
		quicSniffCache: expiringmap.NewWithLimit[quicSniffCacheKey, quicSniffEntry](time.Minute, 16),
	}
	t.Cleanup(router.quicSniffCache.Close)
	source := M.ParseSocksaddr("127.0.0.1:10000")
	destination := M.ParseSocksaddr("1.1.1.1:443")
	router.quicSniffCache.Store(quicSniffCacheKey{source: source, destination: destination}, quicSniffEntry{client: C.ClientChromium})
	metadata := adapter.InboundContext{
		Source:      source,
		Destination: destination,
		Domain:      "reverse.example",
	}
	require.True(t, router.restoreQUICSniff(context.Background(), &metadata, nil, quicShortPacket()))
	require.Equal(t, C.ProtocolQUIC, metadata.Protocol)
	require.Equal(t, "reverse.example", metadata.Domain)
	require.Equal(t, C.ClientChromium, metadata.Client)
	require.Equal(t, destination, metadata.SniffDestination)
}

func TestRouterQUICSniffCacheCloseRefreshesProtocolOnlyEntry(t *testing.T) {
	router := &Router{quicSniffCache: expiringmap.NewWithLimit[quicSniffCacheKey, quicSniffEntry](time.Minute, 16)}
	t.Cleanup(router.quicSniffCache.Close)
	metadata := quicCloseMetadata()
	metadata.Domain = ""
	metadata.Client = ""
	router.recordQUICSniff(&metadata)
	onClose := router.wrapQUICSniffIdleCache(metadata, nil)
	require.NotNil(t, onClose)
	router.quicSniffCache.Clear()
	onClose(nil)
	entry, loaded := router.quicSniffCache.Load(newQUICSniffCacheKey(&metadata, metadata.Destination))
	require.True(t, loaded)
	require.Equal(t, quicSniffEntry{}, entry)
}
