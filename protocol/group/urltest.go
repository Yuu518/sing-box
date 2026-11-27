package group

import (
	"context"
	"io"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/outbound"
	"github.com/sagernet/sing-box/common/interrupt"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/common/x/list"
	"github.com/sagernet/sing/service"

	"github.com/dlclark/regexp2/v2"
)

func RegisterURLTest(registry *outbound.Registry) {
	outbound.Register[option.URLTestOutboundOptions](registry, C.TypeURLTest, NewURLTest)
}

var (
	_ adapter.OutboundGroupWithConnectionSelection = (*URLTest)(nil)
	_ adapter.URLTestGroup                         = (*URLTest)(nil)
	_ adapter.InterfaceUpdateListener              = (*URLTest)(nil)
	_ adapter.Referrer                             = (*URLTest)(nil)
)

type URLTest struct {
	outbound.Adapter
	ctx          context.Context
	outbound     adapter.OutboundManager
	logger       log.ContextLogger
	tags         []string
	groupOptions URLTestGroupOptions
	group        *URLTestGroup
	checkAccess  sync.Mutex

	providerAccess      sync.Mutex
	providerUpdateCheck providerUpdateCheckScheduler
	provider            adapter.ProviderManager
	providers           map[string]adapter.Provider
	outboundsCache      map[string][]adapter.Outbound
	providerTags        []string
	exclude             *regexp2.Regexp
	include             *regexp2.Regexp
	useAllProviders     bool
	providerCallback    *list.Element[adapter.ProviderUpdateCallback]
	closed              bool
}

func NewURLTest(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, options option.URLTestOutboundOptions) (adapter.Outbound, error) {
	groupOptions := URLTestGroupOptions{
		Link:                         options.URL,
		Interval:                     time.Duration(options.Interval),
		Tolerance:                    options.Tolerance,
		IdleTimeout:                  time.Duration(options.IdleTimeout),
		InterruptExternalConnections: options.InterruptExistConnections,
	}
	if options.Fallback != nil {
		groupOptions.Fallback = options.Fallback.Enabled
		groupOptions.MaxDelay = time.Duration(options.Fallback.MaxDelay)
	}
	outbound := &URLTest{
		Adapter:      outbound.NewAdapter(C.TypeURLTest, tag, []string{N.NetworkTCP, N.NetworkUDP}, options.Outbounds),
		ctx:          ctx,
		outbound:     service.FromContext[adapter.OutboundManager](ctx),
		logger:       logger,
		tags:         options.Outbounds,
		groupOptions: groupOptions,

		provider:        service.FromContext[adapter.ProviderManager](ctx),
		providers:       make(map[string]adapter.Provider),
		outboundsCache:  make(map[string][]adapter.Outbound),
		providerTags:    options.Providers,
		exclude:         options.Exclude.Build(),
		include:         options.Include.Build(),
		useAllProviders: options.UseAllProviders,
	}
	tagSet := make(map[string]struct{}, len(outbound.tags))
	for _, tag := range outbound.tags {
		_, loaded := tagSet[tag]
		if loaded {
			return nil, E.New("duplicate tag: ", tag)
		}
		tagSet[tag] = struct{}{}
	}
	return outbound, nil
}

func (s *URLTest) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	switch stage {
	case adapter.StartStateStart:
		if scope != nil {
			scope.Add(s.close)
		}
		return s.start()
	case adapter.StartStatePostStart:
		s.group.prepareInitialCheck()
	case adapter.StartStateStarted:
		s.group.PostStart()
	}
	return nil
}

func (s *URLTest) All() []string {
	if s.group == nil {
		return slices.Clone(s.tags)
	}
	tags, _ := s.group.loadMemberTags()
	return slices.Clone(tags)
}

func (s *URLTest) Member(tag string) (adapter.Outbound, bool) {
	if s.group == nil {
		return nil, false
	}
	tags, outbounds := s.group.loadMemberTags()
	index := slices.Index(tags, tag)
	if index == -1 {
		return nil, false
	}
	return outbounds[index], true
}

func (s *URLTest) SelectedTag(network string) string {
	selected := s.Selected(network)
	if selected == nil {
		return ""
	}
	return selected.Tag()
}

func (s *URLTest) Selected(network string) adapter.Outbound {
	member, _ := s.selectedMember(network, false)
	return member
}

func (s *URLTest) selectedMember(network string, touch bool) (adapter.Outbound, adapter.Outbound) {
	if touch {
		s.group.Touch()
	}
	outbound := s.group.selected(network)
	if outbound != nil {
		if leaf := selectedOutbound(outbound, network, touch); leaf != nil {
			return outbound, leaf
		}
	}
	outbound, _ = s.group.Select(network)
	leaf := selectedOutbound(outbound, network, touch)
	if leaf == nil {
		return nil, nil
	}
	return outbound, leaf
}

type urlTestConnectionKey struct {
	network string
	leaf    adapter.Outbound
}

func (s *URLTest) selectForConnection(network string, track bool, resolve func(adapter.Outbound) adapter.Outbound) (adapter.Outbound, *interrupt.Group) {
	g := s.group
	if track {
		// Selection changes take the write lock, so a connection registers with the
		// leaf it resolved before an update can retire that leaf's connections.
		// Connections do not exclude each other.
		g.updateAccess.RLock()
		defer g.updateAccess.RUnlock()
	}
	member := g.selected(network)
	var leaf adapter.Outbound
	if member != nil {
		leaf = resolve(member)
	}
	if leaf == nil {
		if alternative, _ := g.Select(network); alternative != nil && alternative != member {
			leaf = resolve(alternative)
		}
	}
	if leaf == nil || !track {
		return leaf, nil
	}
	if network != N.NetworkUDP {
		network = N.NetworkTCP
	}
	key := urlTestConnectionKey{network, leaf}
	g.connectionAccess.Lock()
	connections := g.connectionGroups[key]
	if connections == nil {
		connections = interrupt.NewGroup()
		g.connectionGroups[key] = connections
	}
	g.connectionAccess.Unlock()
	return leaf, connections
}

func (s *URLTest) SelectForConnection(network string, resolve func(adapter.Outbound) adapter.Outbound) (adapter.Outbound, adapter.ConnectionAttacher) {
	leaf, connections := s.selectForConnection(network, s.group.interruptExternalConnections, resolve)
	return leaf, func(closer io.Closer) func() {
		s.group.Touch()
		if connections == nil {
			return func() {}
		}
		return connections.Add(closer, true)
	}
}

func (s *URLTest) AttachConnection(closer io.Closer) func() {
	network := N.NetworkTCP
	switch closer.(type) {
	case net.PacketConn, N.PacketConn:
		network = N.NetworkUDP
	}
	_, attach := s.SelectForConnection(network, func(member adapter.Outbound) adapter.Outbound {
		return selectedOutbound(member, network, false)
	})
	if remove := attach(closer); remove != nil {
		return remove
	}
	closer.Close()
	return func() {}
}

func (s *URLTest) References() ([]string, []string) {
	group := s.group
	if group == nil {
		return nil, nil
	}
	var references []string
	selectedOutboundTCP := group.selectedOutboundTCP.Load()
	selectedOutboundUDP := group.selectedOutboundUDP.Load()
	if selectedOutboundTCP != nil {
		references = append(references, selectedOutboundTCP.Tag())
	}
	if selectedOutboundUDP != nil && selectedOutboundUDP != selectedOutboundTCP {
		references = append(references, selectedOutboundUDP.Tag())
	}
	return references, nil
}

func (s *URLTest) URLTest(ctx context.Context) (map[string]uint16, error) {
	return s.group.URLTest(ctx)
}

func (s *URLTest) CheckOutbounds() {
	s.group.CheckOutbounds(s.ctx, true)
}

func (s *URLTest) PerformUpdateCheck() {
	if s.group != nil && !s.group.closed.Load() && s.group.performUpdateCheck() {
		s.group.history.NotifyUpdated()
	}
}

func (s *URLTest) Fallback() bool {
	return s.groupOptions.Fallback
}

func (s *URLTest) ReportFailure(tag string) {
	if tag == "" || s.group == nil || s.group.closed.Load() {
		return
	}
	link := s.group.resultLinkForTag(tag)
	if !s.group.history.IsLinkUnavailable(tag, link) {
		if !groupContains(s, tag, map[string]bool{s.Tag(): true}) {
			return
		}
		s.group.history.MarkUnavailableIfUnknown(tag, link)
	}
	s.group.reportFailure(tag)
}

func (s *URLTest) checkDialError(member adapter.Outbound, network string, destination M.Socksaddr, err error) {
	if _, group := member.(adapter.OutboundGroup); !group && !E.IsClosedOrCanceled(err) {
		s.CheckOutbound(member, network, destination)
	}
}

func (s *URLTest) CheckOutbound(leaf adapter.Outbound, network string, destination M.Socksaddr) {
	if leaf == nil || s.group == nil || !common.Contains(leaf.Network(), N.NetworkTCP) {
		return
	}
	s.group.startProbe(leaf, false, s.group)
	// The health check tests TCP, so it would restore an outbound marked
	// unavailable for UDP failures: let only TCP failures mark it in advance.
	if N.NetworkName(network) == N.NetworkTCP {
		s.group.recordConnectionFailure(leaf, destination)
	}
}

func (s *URLTest) InterfaceUpdated(ctx context.Context) {
	group := s.group
	if group == nil {
		return
	}
	group.resetFallbackProbeStates()
	if group.pause != nil && (group.pause.IsDevicePaused() || group.pause.IsNetworkPaused()) {
		return
	}
	go func() {
		s.checkAccess.Lock()
		defer s.checkAccess.Unlock()
		if ctx.Err() != nil {
			return
		}
		group.CheckOutbounds(ctx, true)
	}()
}

type urlTestDialSelection struct {
	leaf      adapter.Outbound
	owner     *URLTest
	attachers []interrupt.Attacher
}

func (s *URLTest) resolveDial(network string, external bool, uninterruptible bool) urlTestDialSelection {
	var selection urlTestDialSelection
	var resolve func(adapter.Outbound) adapter.Outbound
	resolve = func(member adapter.Outbound) adapter.Outbound {
		switch group := member.(type) {
		case *URLTest:
			group.group.Touch()
			// A switch closes the connections of the previous leaf, so provider and
			// URL test connections, which must survive it, are not tracked.
			track := (!external || group.group.interruptExternalConnections) && !uninterruptible
			leaf, connections := group.selectForConnection(network, track, resolve)
			if leaf != nil && selection.owner == nil {
				selection.owner = group
			}
			if connections != nil {
				selection.attachers = append(selection.attachers, connections.Attacher(external))
			}
			return leaf
		case *Selector:
			leaf := resolve(group.Selected(network))
			if leaf != nil {
				selection.attachers = append(selection.attachers, group.interruptGroup.AttacherFor(external, uninterruptible))
			}
			return leaf
		case adapter.OutboundGroupWithConnectionSelection:
			leaf, attach := group.SelectForConnection(network, resolve)
			if leaf != nil && !uninterruptible {
				selection.attachers = append(selection.attachers, attach)
			}
			return leaf
		case adapter.OutboundGroup:
			leaf := resolve(group.Selected(network))
			if leaf != nil && !uninterruptible {
				selection.attachers = append(selection.attachers, group.AttachConnection)
			}
			return leaf
		default:
			if member == nil || !common.Contains(member.Network(), network) {
				return nil
			}
			return member
		}
	}
	selection.leaf = resolve(s)
	return selection
}

// trackConn registers conn with every group on the dial path through one wrapper.
// It closes conn and returns nil if one of them is closed.
func (s urlTestDialSelection) trackConn(conn net.Conn) net.Conn {
	if len(s.attachers) == 0 {
		return conn
	}
	tracked := interrupt.AttachConn(conn, interrupt.CombineAttachers(s.attachers))
	if tracked == nil {
		conn.Close()
	}
	return tracked
}

func (s urlTestDialSelection) trackPacketConn(conn net.PacketConn) net.PacketConn {
	if len(s.attachers) == 0 {
		return conn
	}
	tracked := interrupt.AttachPacketConn(conn, interrupt.CombineAttachers(s.attachers))
	if tracked == nil {
		conn.Close()
	}
	return tracked
}

func (s *URLTest) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	networkName := N.NetworkName(network)
	if networkName != N.NetworkTCP && networkName != N.NetworkUDP {
		return nil, E.Extend(N.ErrUnknownNetwork, network)
	}
	external := interrupt.IsExternalConnectionFromContext(ctx)
	selection := s.resolveDial(networkName, external, interrupt.IsUninterruptibleConnectionFromContext(ctx))
	if selection.leaf == nil {
		return nil, E.New("missing supported outbound")
	}
	conn, err := selection.leaf.DialContext(ctx, network, destination)
	if err != nil {
		selection.owner.checkDialError(selection.leaf, networkName, destination, err)
		s.logger.ErrorContext(ctx, err)
		return nil, err
	}
	conn = selection.trackConn(conn)
	if conn == nil {
		return nil, net.ErrClosed
	}
	return conn, nil
}

func (s *URLTest) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	external := interrupt.IsExternalConnectionFromContext(ctx)
	selection := s.resolveDial(N.NetworkUDP, external, interrupt.IsUninterruptibleConnectionFromContext(ctx))
	if selection.leaf == nil {
		return nil, E.New("missing supported outbound")
	}
	conn, err := selection.leaf.ListenPacket(ctx, destination)
	if err != nil {
		selection.owner.checkDialError(selection.leaf, N.NetworkUDP, destination, err)
		s.logger.ErrorContext(ctx, err)
		return nil, err
	}
	conn = selection.trackPacketConn(conn)
	if conn == nil {
		return nil, net.ErrClosed
	}
	return conn, nil
}
