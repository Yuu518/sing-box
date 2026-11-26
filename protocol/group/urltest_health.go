package group

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/urltest"
	C "github.com/sagernet/sing-box/constant"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/common/x/list"
	"github.com/sagernet/sing/service/pause"
)

var errRepeatedConnectionFailure = E.New("repeated connection failures")

type connectionFailureState struct {
	first        time.Time
	destinations map[string]struct{}
}

// urlTestTuning holds the timings and limits of failure detection and
// recovery probing. Tests shorten them.
type urlTestTuning struct {
	fallbackProbeInterval     time.Duration
	probeTimeout              time.Duration
	verifyProbeTimeout        time.Duration
	verifyProbeCooldown       time.Duration
	fallbackFlapWindow        time.Duration
	fallbackFlapMaxBackoff    time.Duration
	fallbackFailureMaxBackoff time.Duration
	fallbackFailureBurstLimit int
	failureCheckCooldown      time.Duration
	failoverThreshold         int
	failoverWindow            time.Duration
}

func newURLTestTuning(interval time.Duration) urlTestTuning {
	probeInterval := min(defaultFallbackProbeInterval, interval)
	if probeInterval <= 0 {
		probeInterval = defaultFallbackProbeInterval
	}
	return urlTestTuning{
		fallbackProbeInterval:     probeInterval,
		probeTimeout:              C.TCPConnectTimeout,
		verifyProbeTimeout:        C.TCPTimeout,
		verifyProbeCooldown:       defaultVerifyProbeCooldown,
		fallbackFlapWindow:        defaultFallbackFlapWindow,
		fallbackFlapMaxBackoff:    min(interval, defaultFallbackFlapMaxBackoff),
		fallbackFailureMaxBackoff: min(interval, defaultFallbackFailureMaxBackoff),
		fallbackFailureBurstLimit: defaultFallbackFailureBurstLimit,
		failureCheckCooldown:      defaultFailureCheckCooldown,
		failoverThreshold:         defaultFailoverThreshold,
		failoverWindow:            defaultFailoverWindow,
	}
}

// urlTestFailover is the state of failure detection, recovery probing and
// fallback mode.
type urlTestFailover struct {
	urlTestTuning
	fallback              bool
	maxDelay              time.Duration
	fallbackPauseCallback *list.Element[pause.Callback]
	probeAccess           sync.Mutex
	fallbackTicker        *time.Ticker
	fallbackStop          chan struct{}
	fallbackWakeAt        time.Time
	fallbackRecheck       atomic.Bool
	probing               map[string]*activeProbe
	probeSlots            chan struct{}
	fallbackStates        map[string]*fallbackProbeState
	connectionFailures    map[string]*connectionFailureState
	lastVerifyProbe       map[string]time.Time
	lastFailureCheck      atomic.Int64
	urlTestFunc           urltest.TestFunc
}

func (g *URLTestGroup) initFailover(fallback bool, maxDelay time.Duration) {
	g.urlTestTuning = newURLTestTuning(g.interval)
	g.fallback = fallback
	g.maxDelay = maxDelay
	g.probing = make(map[string]*activeProbe)
	g.probeSlots = make(chan struct{}, defaultProbeConcurrency)
	g.fallbackStates = make(map[string]*fallbackProbeState)
	g.connectionFailures = make(map[string]*connectionFailureState)
	g.lastVerifyProbe = make(map[string]time.Time)
	g.urlTestFunc = urltest.URLTest
}

func TestOutbound(ctx context.Context, manager adapter.OutboundManager, history *urltest.HistoryStorage, link string, outbound adapter.Outbound) (uint16, error) {
	leaf := selectedOutbound(outbound, N.NetworkTCP, true)
	if leaf == nil {
		return 0, E.New("missing supported outbound")
	}
	result, err := history.Probe(ctx, leaf, link, urltest.ProbeOptions{Timeout: C.TCPTimeout, Fresh: true})
	if err != nil {
		return 0, err
	}
	if result.Applied {
		notifyTestResult(manager, leaf.Tag(), result.Err, nil)
		history.NotifyUpdated()
	}
	return result.Delay, result.Err
}

// closeContext returns a context of the group that is also canceled when the
// group closes.
func (g *URLTestGroup) closeContext() (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(g.ctx)
	go func() {
		select {
		case <-g.close:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

func notifyTestResult(manager adapter.OutboundManager, tag string, err error, source *URLTestGroup) {
	visitURLTestGroups(manager, func(member string) bool { return member == tag }, func(group adapter.URLTestGroup) {
		urlTest, isURLTest := group.(*URLTest)
		if isURLTest && urlTest.group == source {
			source = nil
		}
		if err != nil && isURLTest {
			urlTest.ReportFailure(tag)
		} else {
			group.PerformUpdateCheck()
		}
	})
	if source != nil {
		if err != nil {
			source.reportFailure(tag)
		} else {
			source.performUpdateCheck()
		}
	}
}

func visitURLTestGroups(manager adapter.OutboundManager, matches func(string) bool, onMatch func(adapter.URLTestGroup)) {
	if manager == nil {
		return
	}
	outbounds := manager.Outbounds()
	groups := make(map[string]adapter.OutboundGroup, len(outbounds))
	for _, outbound := range outbounds {
		if group, ok := outbound.(adapter.OutboundGroup); ok {
			groups[outbound.Tag()] = group
		}
	}
	contains := make(map[string]bool, len(groups))
	var visit func(adapter.OutboundGroup) bool
	visit = func(group adapter.OutboundGroup) bool {
		if found, visited := contains[group.Tag()]; visited {
			return found
		}
		contains[group.Tag()] = false
		var found bool
		for _, tag := range group.All() {
			if matches(tag) {
				found = true
			}
			nested, ok := groups[tag]
			if !ok {
				// A member that is not registered in the manager, such as one of a provider.
				if member, loaded := group.Member(tag); loaded {
					nested, ok = member.(adapter.OutboundGroup)
				}
			}
			if ok && visit(nested) {
				found = true
			}
		}
		contains[group.Tag()] = found
		if group, ok := group.(adapter.URLTestGroup); ok && found {
			onMatch(group)
		}
		return found
	}
	for _, outbound := range outbounds {
		if group, ok := groups[outbound.Tag()]; ok {
			visit(group)
		}
	}
}

// ResolveMember returns the member of group with the tag, looking it up in the
// group first since members may not be registered in the manager.
func ResolveMember(manager adapter.OutboundManager, group adapter.OutboundGroup, tag string) (adapter.Outbound, bool) {
	if member, loaded := group.Member(tag); loaded {
		return member, true
	}
	if manager == nil {
		return nil, false
	}
	return manager.Outbound(tag)
}

// outboundExists reports whether an outbound with the tag is registered in the
// manager or is a member of a registered group.
func outboundExists(manager adapter.OutboundManager, tag string) bool {
	if _, loaded := manager.Outbound(tag); loaded {
		return true
	}
	for _, outbound := range manager.Outbounds() {
		if group, isGroup := outbound.(adapter.OutboundGroup); isGroup {
			if _, loaded := group.Member(tag); loaded {
				return true
			}
		}
	}
	return false
}

func groupContains(outboundManager adapter.OutboundManager, outboundGroup adapter.OutboundGroup, tag string, visited map[string]bool) bool {
	for _, memberTag := range outboundGroup.All() {
		if memberTag == tag {
			return true
		}
		member, loaded := ResolveMember(outboundManager, outboundGroup, memberTag)
		if !loaded {
			continue
		}
		if RealTag(member, N.NetworkTCP) == tag || RealTag(member, N.NetworkUDP) == tag {
			return true
		}
		memberGroup, isGroup := member.(adapter.OutboundGroup)
		if !isGroup || visited[memberTag] {
			continue
		}
		visited[memberTag] = true
		if groupContains(outboundManager, memberGroup, tag, visited) {
			return true
		}
	}
	return false
}

func (g *URLTestGroup) resultLinkForTag(tag string) string {
	for _, detour := range g.loadMembers() {
		for _, network := range []string{N.NetworkTCP, N.NetworkUDP} {
			if leafTag, link := resultTag(detour, network, g.link); leafTag == tag {
				return link
			}
		}
	}
	return g.link
}

func (g *URLTestGroup) reportFailure(failedTag string) {
	if g.history.LoadLinkHistory(failedTag, g.resultLinkForTag(failedTag)) != nil {
		return
	}
	selected, needsCheck := g.performUpdateCheckWithFailed(failedTag, nil)
	if selected {
		g.history.NotifyUpdated()
	}
	if needsCheck {
		g.triggerFailureBackgroundCheck()
	}
}

func (g *URLTestGroup) recordConnectionFailure(leaf adapter.Outbound, destination M.Socksaddr) {
	if g.closed.Load() || g.failoverThreshold <= 0 {
		return
	}
	tag := leaf.Tag()
	now := time.Now()
	g.probeAccess.Lock()
	state := g.connectionFailures[tag]
	if state == nil || now.Sub(state.first) > g.failoverWindow {
		state = &connectionFailureState{first: now, destinations: make(map[string]struct{})}
		g.connectionFailures[tag] = state
	}
	state.destinations[destination.String()] = struct{}{}
	triggered := len(state.destinations) >= g.failoverThreshold
	if triggered {
		delete(g.connectionFailures, tag)
	}
	g.probeAccess.Unlock()
	if !triggered || !g.history.MarkOutboundUnavailable(leaf) {
		return
	}
	g.logger.Debug("outbound ", tag, " unavailable: ", errRepeatedConnectionFailure)
	notifyTestResult(g.outbound, tag, errRepeatedConnectionFailure, g)
	g.history.NotifyUpdated()
}

func (g *URLTestGroup) resetConnectionFailures(tag string) {
	g.probeAccess.Lock()
	delete(g.connectionFailures, tag)
	g.probeAccess.Unlock()
}

func (g *URLTestGroup) pruneRemovedOutbounds() {
	if g.outbound == nil {
		return
	}
	removed := func(tag string) bool {
		return !outboundExists(g.outbound, tag)
	}
	g.history.DeleteUnavailableURLTestHistory(removed)
	now := time.Now()
	g.probeAccess.Lock()
	defer g.probeAccess.Unlock()
	for tag := range g.fallbackStates {
		if removed(tag) {
			delete(g.fallbackStates, tag)
		}
	}
	for tag, state := range g.connectionFailures {
		if now.Sub(state.first) > g.failoverWindow || removed(tag) {
			delete(g.connectionFailures, tag)
		}
	}
	for tag, last := range g.lastVerifyProbe {
		if now.Sub(last) >= g.verifyProbeCooldown || removed(tag) {
			delete(g.lastVerifyProbe, tag)
		}
	}
}

func (g *URLTestGroup) triggerFailureBackgroundCheck() {
	if !g.started.Load() || g.closed.Load() || g.isChecking() {
		return
	}
	if g.pause != nil && (g.pause.IsDevicePaused() || g.pause.IsNetworkPaused()) {
		return
	}
	now := time.Now().UnixNano()
	last := g.lastFailureCheck.Load()
	if last != 0 && time.Duration(now-last) < g.failureCheckCooldown {
		return
	}
	if !g.lastFailureCheck.CompareAndSwap(last, now) {
		return
	}
	go g.CheckOutbounds(g.ctx, false)
}
