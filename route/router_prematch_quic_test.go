package route

import (
	"context"
	"net/netip"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/expiringmap"
	"github.com/sagernet/sing-box/common/interrupt"
	"github.com/sagernet/sing-box/common/sniff"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/option"
	R "github.com/sagernet/sing-box/route/rule"
	"github.com/sagernet/sing-tun"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	mDNS "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

func TestPreMatchQUICCacheDomainAndClientRules(t *testing.T) {
	for _, cached := range []bool{false, true} {
		router, metadata := newPreMatchQUICRouter(t, time.Minute)
		sniffAction := &R.RuleActionSniff{}
		if cached {
			router.quicSniffCache.Store(newQUICSniffCacheKey(&metadata, metadata.Destination), quicSniffEntry{
				domain: "example.com",
				client: C.ClientChromium,
			})
		} else {
			sniffAction.PacketSniffers = []sniff.PacketSniffer{func(_ context.Context, metadata *adapter.InboundContext, _ []byte) error {
				metadata.Protocol = C.ProtocolQUIC
				metadata.Domain = "example.com"
				metadata.Client = C.ClientChromium
				return nil
			}}
		}
		rejectRule, err := R.NewDefaultRule(context.Background(), logger.NOP(), option.DefaultRule{
			RawDefaultRule: option.RawDefaultRule{
				Domain: []string{"example.com"},
				Client: []string{C.ClientChromium},
			},
			RuleAction: option.RuleAction{
				Action:        C.RuleActionTypeReject,
				RejectOptions: option.RejectActionOptions{Method: C.RuleActionRejectMethodDrop},
			},
		})
		require.NoError(t, err)
		router.rules = []adapter.Rule{
			&preMatchQUICRule{action: sniffAction},
			rejectRule,
			&preMatchQUICRule{action: &R.RuleActionBypass{}},
		}
		result := router.PreMatch(metadata, quicShortPacket())
		require.Equal(t, adapter.PreMatchDrop, result.Action)
		entry, loaded := router.quicSniffCache.Load(newQUICSniffCacheKey(&metadata, metadata.Destination))
		require.True(t, loaded)
		require.Equal(t, quicSniffEntry{domain: "example.com", client: C.ClientChromium}, entry)
	}
}

func TestPreMatchQUICCacheIsolation(t *testing.T) {
	reject, err := R.NewDefaultRule(context.Background(), logger.NOP(), option.DefaultRule{
		RawDefaultRule: option.RawDefaultRule{Domain: []string{"first.example"}, Client: []string{C.ClientFirefox}},
		RuleAction: option.RuleAction{
			Action:        C.RuleActionTypeReject,
			RejectOptions: option.RejectActionOptions{Method: C.RuleActionRejectMethodDrop},
		},
	})
	require.NoError(t, err)
	for _, testCase := range []struct {
		name   string
		change func(*adapter.InboundContext)
	}{
		{"inbound", func(m *adapter.InboundContext) { m.Inbound = "second" }},
		{"user", func(m *adapter.InboundContext) { m.User = "bob" }},
		{"missing source", func(m *adapter.InboundContext) { m.Source = M.Socksaddr{} }},
		{"missing destination", func(m *adapter.InboundContext) { m.Destination = M.Socksaddr{} }},
		{"missing port", func(m *adapter.InboundContext) { m.Source.Port = 0 }},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			router, metadata := newPreMatchQUICRouter(t, time.Minute)
			metadata.Inbound = "first"
			metadata.User = "alice"
			other := metadata
			testCase.change(&other)
			action := &R.RuleActionSniff{PacketSniffers: []sniff.PacketSniffer{
				func(_ context.Context, m *adapter.InboundContext, _ []byte) error {
					m.Protocol = C.ProtocolQUIC
					m.Domain = "first.example"
					m.Client = C.ClientFirefox
					return nil
				},
			}}
			router.rules = []adapter.Rule{&preMatchQUICRule{action: action}, reject, &preMatchQUICRule{action: &R.RuleActionBypass{}}}
			require.Equal(t, adapter.PreMatchDrop, router.PreMatch(metadata, []byte{0xc0}).Action)
			if !other.Source.IsValid() || !other.Destination.IsValid() || other.Source.Port == 0 {
				require.Equal(t, adapter.PreMatchDrop, router.PreMatch(other, []byte{0xc0}).Action)
			}
			action.PacketSniffers = nil
			require.Equal(t, adapter.PreMatchBypass, router.PreMatch(other, quicShortPacket()).Action)
			require.Equal(t, adapter.PreMatchDrop, router.PreMatch(metadata, quicShortPacket()).Action)
		})
	}
}

func TestPreMatchUncachedShortPacketIsNotMarkedQUIC(t *testing.T) {
	router, metadata := newPreMatchQUICRouter(t, time.Minute)
	rejectQUICRule, err := R.NewDefaultRule(context.Background(), logger.NOP(), option.DefaultRule{
		RawDefaultRule: option.RawDefaultRule{
			Protocol: []string{C.ProtocolQUIC},
		},
		RuleAction: option.RuleAction{
			Action:        C.RuleActionTypeReject,
			RejectOptions: option.RejectActionOptions{Method: C.RuleActionRejectMethodDrop},
		},
	})
	require.NoError(t, err)
	router.rules = []adapter.Rule{
		&preMatchQUICRule{action: &R.RuleActionSniff{}},
		rejectQUICRule,
		&preMatchQUICRule{action: &R.RuleActionBypass{}},
	}
	result := router.PreMatch(metadata, quicShortPacket())
	require.Equal(t, adapter.PreMatchBypass, result.Action)
	require.Zero(t, router.quicSniffCache.Len())
}

func TestPreMatchQUICCacheLeavesUTPForNextSniffer(t *testing.T) {
	router, metadata := newPreMatchQUICRouter(t, time.Minute)
	router.quicSniffCache.Store(newQUICSniffCacheKey(&metadata, metadata.Destination), quicSniffEntry{domain: "example.com"})
	for _, protocol := range []string{C.ProtocolQUIC, C.ProtocolBitTorrent} {
		action, err := R.NewRuleAction(context.Background(), logger.NOP(), option.RuleAction{
			Action:       C.RuleActionTypeSniff,
			SniffOptions: option.RouteActionSniff{Sniffer: []string{protocol}},
		})
		require.NoError(t, err)
		router.rules = append(router.rules, &preMatchQUICRule{action: action})
	}
	reject, err := R.NewDefaultRule(context.Background(), logger.NOP(), option.DefaultRule{
		RawDefaultRule: option.RawDefaultRule{Protocol: []string{C.ProtocolBitTorrent}},
		RuleAction: option.RuleAction{
			Action:        C.RuleActionTypeReject,
			RejectOptions: option.RejectActionOptions{Method: C.RuleActionRejectMethodDrop},
		},
	})
	require.NoError(t, err)
	router.rules = append(router.rules, reject, &preMatchQUICRule{action: &R.RuleActionBypass{}})
	packet := make([]byte, 20)
	packet[0] = 0x41
	require.Equal(t, adapter.PreMatchDrop, router.PreMatch(metadata, packet).Action)
	packet[1] = 1
	packet = append(packet, 0, 4, 0, 0, 0, 0)
	require.Equal(t, adapter.PreMatchDrop, router.PreMatch(metadata, packet).Action)
}

func TestQUICCacheDefersToPacketSniffers(t *testing.T) {
	query := new(mDNS.Msg)
	query.SetQuestion("example.org.", mDNS.TypeA)
	query.Id = 0x4001
	dnsPacket, err := query.Pack()
	require.NoError(t, err)
	for _, testCase := range []struct {
		protocol string
		packet   []byte
	}{
		{C.ProtocolDNS, dnsPacket},
		{C.ProtocolTailscaleDisco, append([]byte("TS💬"), make([]byte, 56)...)},
		{C.ProtocolNTP, append([]byte{0x63}, make([]byte, 47)...)},
	} {
		t.Run(testCase.protocol, func(t *testing.T) {
			router, metadata := newPreMatchQUICRouter(t, time.Minute)
			outbound := &quicTestOutbound{}
			router.outbound = &preMatchQUICOutbounds{outbound: outbound}
			router.quicSniffCache.Store(newQUICSniffCacheKey(&metadata, metadata.Destination), quicSniffEntry{domain: "old.example"})
			for _, protocol := range []string{C.ProtocolQUIC, testCase.protocol} {
				action, err := R.NewRuleAction(context.Background(), logger.NOP(), option.RuleAction{
					Action:       C.RuleActionTypeSniff,
					SniffOptions: option.RouteActionSniff{Sniffer: []string{protocol}},
				})
				require.NoError(t, err)
				router.rules = append(router.rules, &preMatchQUICRule{action: action})
				router.RoutePacketConnectionEx(router.ctx, &quicTestPacketConn{packet: testCase.packet}, metadata, nil)
				if protocol == C.ProtocolQUIC {
					require.Empty(t, outbound.metadata.Protocol)
				} else {
					require.Equal(t, testCase.protocol, outbound.metadata.Protocol)
				}
				require.Equal(t, metadata.Domain, outbound.metadata.DomainHost())
			}
			reject, err := R.NewDefaultRule(context.Background(), logger.NOP(), option.DefaultRule{
				RawDefaultRule: option.RawDefaultRule{Protocol: []string{testCase.protocol}},
				RuleAction: option.RuleAction{
					Action:        C.RuleActionTypeReject,
					RejectOptions: option.RejectActionOptions{Method: C.RuleActionRejectMethodDrop},
				},
			})
			require.NoError(t, err)
			router.rules = append(router.rules, reject, &preMatchQUICRule{action: &R.RuleActionBypass{}})
			require.Equal(t, adapter.PreMatchDrop, router.PreMatch(metadata, testCase.packet).Action)
			require.Equal(t, adapter.PreMatchBypass, router.PreMatch(metadata, quicShortPacket()).Action)
			router.RoutePacketConnectionEx(router.ctx, &quicTestPacketConn{packet: quicShortPacket()}, metadata, nil)
			require.Equal(t, C.ProtocolQUIC, outbound.metadata.Protocol)
			require.Equal(t, "old.example", outbound.metadata.DomainHost())
		})
	}
}

func TestPreMatchQUICFlowCacheClose(t *testing.T) {
	for _, testCase := range []struct {
		name        string
		interrupt   bool
		newerHost   bool
		closedCache bool
		reset       bool
		noSNI       bool
	}{
		{name: "timeout"},
		{name: "reverse mapping without SNI", noSNI: true},
		{name: "group interrupt", interrupt: true},
		{name: "newer host", newerHost: true},
		{name: "closed cache", closedCache: true},
		{name: "network reset before tracker creation", reset: true},
		{name: "network reset with new flow", reset: true, newerHost: true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			router, metadata := newPreMatchQUICRouter(t, 30*time.Millisecond)
			expected := quicSniffEntry{domain: "example.com", client: C.ClientChromium}
			if testCase.noSNI {
				expected.domain = ""
			}
			router.quicSniffCache.Store(newQUICSniffCacheKey(&metadata, metadata.Destination), expected)
			group := &preMatchQUICGroup{
				quicCloseGroup: &quicCloseGroup{group: interrupt.NewGroup()},
				selected:       &preMatchQUICOutbound{},
			}
			router.outbound = &preMatchQUICOutbounds{outbound: group}
			router.rules = []adapter.Rule{
				&preMatchQUICRule{action: &R.RuleActionSniff{}},
				&preMatchQUICRule{action: &R.RuleActionRoute{RuleActionRouteOptions: R.RuleActionRouteOptions{
					OverrideAddress: M.ParseSocksaddr("192.0.2.1:0"),
				}}},
			}
			result := router.PreMatch(metadata, quicShortPacket())
			require.Equal(t, adapter.PreMatchFlow, result.Action)
			require.Equal(t, netip.MustParseAddrPort("192.0.2.1:443"), result.Destination)
			require.NotNil(t, result.NewTracker)
			if testCase.reset {
				router.httpClientManager = &stubHTTPClientManager{}
				router.dns = &stubResetDNSRouter{}
				router.ResetNetwork()
			}
			tracker := result.NewTracker()
			handle := &preMatchQUICHandle{tracker: tracker}
			tracker.AttachFlow(handle)
			require.Eventually(t, func() bool { return router.quicSniffCache.Len() == 0 }, time.Second, time.Millisecond)
			if testCase.newerHost {
				newer := metadata
				newer.SniffGeneration = router.quicSniffGeneration.Load()
				newer.Protocol = C.ProtocolQUIC
				newer.Domain = "new.example"
				newer.Client = C.ClientChromium
				router.recordQUICSniff(&newer)
			}
			if testCase.closedCache {
				router.quicSniffCache.Close()
			}
			if testCase.interrupt {
				group.group.Interrupt(true)
				require.Equal(t, 1, handle.closes)
			} else {
				tracker.CloseFlow(tun.FlowCloseTimeout)
			}
			require.Equal(t, 1, group.removals)
			group.group.Interrupt(true)
			entry, loaded := router.quicSniffCache.Load(newQUICSniffCacheKey(&metadata, metadata.Destination))
			require.Equal(t, !testCase.closedCache && (!testCase.reset || testCase.newerHost), loaded)
			if testCase.newerHost {
				require.Equal(t, "new.example", entry.domain)
				require.Equal(t, C.ClientChromium, entry.client)
			} else if loaded {
				require.Equal(t, expected, entry)
			}
			_, wrongKey := router.quicSniffCache.Load(newQUICSniffCacheKey(&metadata, M.ParseSocksaddr("192.0.2.1:443")))
			require.False(t, wrongKey)
			require.Eventually(t, func() bool { return router.quicSniffCache.Len() == 0 }, time.Second, time.Millisecond)
			tracker.CloseFlow(tun.FlowCloseFinished)
			require.Zero(t, router.quicSniffCache.Len())
		})
	}
}

func TestIncompleteQUICHandshakeInvalidatesPreviousFlow(t *testing.T) {
	for _, preMatch := range []bool{false, true} {
		router, metadata := newPreMatchQUICRouter(t, time.Minute)
		outbound := &quicTestOutbound{}
		router.outbound = &preMatchQUICOutbounds{outbound: outbound}
		action := &R.RuleActionSniff{PacketSniffers: []sniff.PacketSniffer{
			func(_ context.Context, m *adapter.InboundContext, _ []byte) error {
				m.Protocol = C.ProtocolQUIC
				m.Domain = "old.example"
				m.Client = C.ClientFirefox
				return nil
			},
		}}
		router.rules = []adapter.Rule{&preMatchQUICRule{action: action}}
		result := router.PreMatch(metadata, []byte{0xc0})
		require.Equal(t, adapter.PreMatchFlow, result.Action)
		var tracker tun.FlowTracker
		if !preMatch {
			tracker = result.NewTracker()
			tracker.AttachFlow(&preMatchQUICHandle{tracker: tracker})
		}
		action.PacketSniffers = []sniff.PacketSniffer{
			func(_ context.Context, m *adapter.InboundContext, _ []byte) error {
				m.Protocol = C.ProtocolQUIC
				return sniff.ErrNeedMoreData
			},
		}
		if preMatch {
			require.Equal(t, adapter.PreMatchContinue, router.PreMatch(metadata, []byte{0xc0}).Action)
			tracker = result.NewTracker()
			tracker.AttachFlow(&preMatchQUICHandle{tracker: tracker})
		} else {
			router.RoutePacketConnectionEx(router.ctx, &quicTestPacketConn{packet: []byte{0xc0}}, metadata, nil)
			require.ErrorIs(t, outbound.metadata.SniffError, sniff.ErrNeedMoreData)
		}
		action.PacketSniffers = nil
		checkShortPacket := func() {
			t.Helper()
			router.RoutePacketConnectionEx(router.ctx, &quicTestPacketConn{packet: quicShortPacket()}, metadata, nil)
			require.Equal(t, "reverse.example", outbound.metadata.DomainHost())
			require.Empty(t, outbound.metadata.Protocol)
			require.Empty(t, outbound.metadata.Client)
		}
		checkShortPacket()
		tracker.CloseFlow(tun.FlowCloseTimeout)
		checkShortPacket()
	}
}

func newPreMatchQUICRouter(t *testing.T, lifetime time.Duration) (*Router, adapter.InboundContext) {
	t.Helper()
	router := &Router{
		ctx:            context.Background(),
		logger:         logger.NOP(),
		dnsTransport:   &preMatchQUICDNSManager{},
		quicSniffCache: expiringmap.NewWithLimit[quicSniffCacheKey, quicSniffEntry](lifetime, 16),
	}
	t.Cleanup(router.quicSniffCache.Close)
	metadata := quicCloseMetadata()
	metadata.Network = N.NetworkUDP
	metadata.Protocol = ""
	metadata.SniffDestination = M.Socksaddr{}
	metadata.Client = ""
	metadata.Domain = "reverse.example"
	return router, metadata
}

func quicShortPacket() []byte {
	return append([]byte{0x40}, make([]byte, 20)...)
}

type preMatchQUICDNSManager struct {
	adapter.DNSTransportManager
	fakeIP adapter.FakeIPTransport
}

func (m *preMatchQUICDNSManager) FakeIP() adapter.FakeIPTransport { return m.fakeIP }

type preMatchQUICRule struct {
	adapter.Rule
	action adapter.RuleAction
}

func (r *preMatchQUICRule) Action() adapter.RuleAction { return r.action }

func (*preMatchQUICRule) String() string { return "" }

func (*preMatchQUICRule) Match(*adapter.InboundContext) bool { return true }

type preMatchQUICOutbounds struct {
	adapter.OutboundManager
	outbound adapter.Outbound
}

func (m *preMatchQUICOutbounds) Default() adapter.Outbound { return m.outbound }

type preMatchQUICOutbound struct{ adapter.FlowOutbound }

func (*preMatchQUICOutbound) Type() string { return "test" }

func (*preMatchQUICOutbound) Tag() string { return "test" }

func (*preMatchQUICOutbound) Network() []string { return []string{N.NetworkUDP} }

func (*preMatchQUICOutbound) PreMatchFlow(string, netip.Addr) adapter.PreMatchAction {
	return adapter.PreMatchFlow
}

type preMatchQUICGroup struct {
	*quicCloseGroup
	selected adapter.Outbound
}

func (g *preMatchQUICGroup) Selected(string) adapter.Outbound { return g.selected }

type preMatchQUICHandle struct {
	tracker tun.FlowTracker
	closes  int
}

func (h *preMatchQUICHandle) CloseFlow() {
	h.closes++
	h.tracker.CloseFlow(tun.FlowCloseReset)
}
