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
	fallback           bool
	maxDelay           time.Duration
	probeAccess        sync.Mutex
	probing            map[adapter.Outbound]*activeProbe
	probeSlots         chan struct{}
	fallbackStates     map[adapter.Outbound]*fallbackProbeState
	connectionFailures map[adapter.Outbound]*connectionFailureState
	lastVerifyProbe    map[adapter.Outbound]time.Time
	lastVerifySuccess  map[adapter.Outbound]time.Time
	lastFailureCheck   atomic.Int64
}

func (g *URLTestGroup) initFailover(fallback bool, maxDelay time.Duration) {
	g.urlTestTuning = newURLTestTuning(g.interval)
	g.fallback = fallback
	g.maxDelay = maxDelay
	g.probing = make(map[adapter.Outbound]*activeProbe)
	g.probeSlots = make(chan struct{}, defaultProbeConcurrency)
	g.fallbackStates = make(map[adapter.Outbound]*fallbackProbeState)
	g.connectionFailures = make(map[adapter.Outbound]*connectionFailureState)
	g.lastVerifyProbe = make(map[adapter.Outbound]time.Time)
	g.lastVerifySuccess = make(map[adapter.Outbound]time.Time)
}

func TestOutbound(ctx context.Context, history *urltest.HistoryStorage, link string, outbound adapter.Outbound) (uint16, error) {
	leaf := selectedOutbound(outbound, N.NetworkTCP, true)
	if leaf == nil {
		return 0, E.New("missing supported outbound")
	}
	result, err := history.Probe(ctx, leaf, link, urltest.ProbeOptions{Timeout: C.TCPTimeout, Fresh: true})
	if err != nil {
		return 0, err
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

func (g *URLTestGroup) recordConnectionFailure(leaf adapter.Outbound, destination M.Socksaddr) {
	if g.closed.Load() || g.failoverThreshold <= 0 {
		return
	}
	now := time.Now()
	g.probeAccess.Lock()
	if verified, loaded := g.lastVerifySuccess[leaf]; loaded && now.Sub(verified) <= g.failoverWindow {
		// A probe checking earlier failures just found the outbound working, so these
		// are likely failures of the destinations: leave the outbound to the next probe.
		delete(g.connectionFailures, leaf)
		g.probeAccess.Unlock()
		return
	}
	state := g.connectionFailures[leaf]
	if state == nil || now.Sub(state.first) > g.failoverWindow {
		state = &connectionFailureState{first: now, destinations: make(map[string]struct{})}
		g.connectionFailures[leaf] = state
	}
	state.destinations[destination.String()] = struct{}{}
	triggered := len(state.destinations) >= g.failoverThreshold
	if triggered {
		delete(g.connectionFailures, leaf)
	}
	g.probeAccess.Unlock()
	if !triggered || !g.history.MarkConnectionFailure(leaf) {
		return
	}
	g.logger.Debug("outbound ", leaf.Tag(), " unavailable: ", errRepeatedConnectionFailure)
	g.update(nil)
}

// recordProbeSuccess clears the connection failures of tag after a probe found it
// working, and remembers when a probe checking failures did.
func (g *URLTestGroup) recordProbeSuccess(leaf adapter.Outbound) {
	g.probeAccess.Lock()
	delete(g.connectionFailures, leaf)
	if probe := g.probing[leaf]; probe != nil && probe.verifyFailure {
		g.lastVerifySuccess[leaf] = time.Now()
	}
	g.probeAccess.Unlock()
}

func (g *URLTestGroup) reachableOutbounds() map[adapter.Outbound]struct{} {
	reachable := make(map[adapter.Outbound]struct{})
	var visit func(detour adapter.Outbound)
	visit = func(detour adapter.Outbound) {
		if _, loaded := reachable[detour]; loaded {
			return
		}
		reachable[detour] = struct{}{}
		if group, isGroup := detour.(adapter.OutboundGroup); isGroup {
			_, members := Members(group)
			for _, member := range members {
				visit(member)
			}
		}
	}
	for _, member := range g.loadMembers() {
		visit(member)
	}
	return reachable
}

func (g *URLTestGroup) pruneFailoverStates() {
	reachable := g.reachableOutbounds()
	now := time.Now()
	g.probeAccess.Lock()
	defer g.probeAccess.Unlock()
	for leaf := range g.fallbackStates {
		if _, loaded := reachable[leaf]; !loaded {
			delete(g.fallbackStates, leaf)
		}
	}
	for leaf, state := range g.connectionFailures {
		if now.Sub(state.first) > g.failoverWindow {
			delete(g.connectionFailures, leaf)
		}
	}
	for leaf, last := range g.lastVerifyProbe {
		if now.Sub(last) >= g.verifyProbeCooldown {
			delete(g.lastVerifyProbe, leaf)
		}
	}
	for leaf, verified := range g.lastVerifySuccess {
		if now.Sub(verified) > g.failoverWindow {
			delete(g.lastVerifySuccess, leaf)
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
