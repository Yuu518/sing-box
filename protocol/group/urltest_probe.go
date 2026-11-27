package group

import (
	"slices"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/urltest"
	C "github.com/sagernet/sing-box/constant"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service/pause"
)

const (
	defaultFallbackProbeInterval     = time.Second
	defaultFallbackFlapWindow        = 10 * time.Second
	defaultFallbackFlapMaxBackoff    = 30 * time.Second
	defaultFallbackFailureMaxBackoff = 60 * time.Second
	defaultFallbackFailureBurstLimit = 5
	defaultFailureCheckCooldown      = C.TCPConnectTimeout
	defaultVerifyProbeCooldown       = C.TCPConnectTimeout
	defaultProbeConcurrency          = 10
	defaultFailoverThreshold         = 3
	defaultFailoverWindow            = 10 * time.Second
)

type activeProbe struct {
	outbound      adapter.Outbound
	verifyFailure bool
}

type verifyProbeRecord struct {
	outbound adapter.Outbound
	time     time.Time
}

type fallbackProbeState struct {
	outbound            adapter.Outbound
	consecutiveFailures int
	lastRecovered       time.Time
	flapBackoff         time.Duration
	nextProbe           time.Time
}

func (g *URLTestGroup) onTouch() {
	if g.fallback {
		g.ensureFallbackProbeLoop()
	}
}

func (g *URLTestGroup) stopFallbackProbeLocked() {
	if g.fallbackTicker != nil {
		close(g.fallbackStop)
		g.fallbackStop = nil
		g.fallbackTicker.Stop()
		g.fallbackTicker = nil
		if g.pause != nil && g.fallbackPauseCallback != nil {
			g.pause.UnregisterCallback(g.fallbackPauseCallback)
		}
		g.fallbackPauseCallback = nil
	}
}

func (g *URLTestGroup) fallbackProbeStateLocked(outbound adapter.Outbound) *fallbackProbeState {
	tag := outbound.Tag()
	state, loaded := g.fallbackStates[tag]
	if !loaded || state.outbound != outbound {
		state = &fallbackProbeState{outbound: outbound}
		g.fallbackStates[tag] = state
	}
	return state
}

func (g *URLTestGroup) loadFallbackProbeStateLocked(outbound adapter.Outbound) *fallbackProbeState {
	state := g.fallbackStates[outbound.Tag()]
	if state == nil || state.outbound != outbound {
		return nil
	}
	return state
}

func (g *URLTestGroup) recordFlapFailure(tag string) {
	now := time.Now()
	g.probeAccess.Lock()
	defer g.probeAccess.Unlock()
	state, loaded := g.fallbackStates[tag]
	if !loaded || state.lastRecovered.IsZero() || g.history.IsStale(state.outbound) {
		return
	}
	if now.Sub(state.lastRecovered) <= g.fallbackFlapWindow {
		if state.flapBackoff == 0 {
			state.flapBackoff = g.fallbackProbeInterval * 2
		} else {
			state.flapBackoff *= 2
		}
		if state.flapBackoff > g.fallbackFlapMaxBackoff {
			state.flapBackoff = g.fallbackFlapMaxBackoff
		}
		state.nextProbe = now.Add(state.flapBackoff)
	} else {
		state.flapBackoff = 0
		state.lastRecovered = time.Time{}
		state.consecutiveFailures = 0
		state.nextProbe = time.Time{}
	}
}

func (g *URLTestGroup) recordProbeFailure(outbound adapter.Outbound) {
	now := time.Now()
	g.probeAccess.Lock()
	defer g.probeAccess.Unlock()
	state := g.fallbackProbeStateLocked(outbound)
	state.consecutiveFailures++
	backoff := g.fallbackProbeInterval
	if state.consecutiveFailures > g.fallbackFailureBurstLimit {
		shift := state.consecutiveFailures - g.fallbackFailureBurstLimit
		if shift > 10 {
			shift = 10
		}
		backoff = g.fallbackProbeInterval << shift
		if backoff > g.fallbackFailureMaxBackoff {
			backoff = g.fallbackFailureMaxBackoff
		}
	}
	if state.flapBackoff > backoff {
		backoff = state.flapBackoff
	}
	state.nextProbe = now.Add(backoff)
}

func (g *URLTestGroup) recordProbeRecovery(outbound adapter.Outbound) {
	now := time.Now()
	g.probeAccess.Lock()
	defer g.probeAccess.Unlock()
	state := g.fallbackProbeStateLocked(outbound)
	state.consecutiveFailures = 0
	state.nextProbe = time.Time{}
	state.lastRecovered = now
}

func (g *URLTestGroup) resetFallbackProbeStates() {
	g.probeAccess.Lock()
	clear(g.fallbackStates)
	g.probeAccess.Unlock()
}

func (g *URLTestGroup) fallbackRecoveryTargets() []adapter.Outbound {
	if !g.fallback {
		return nil
	}
	batch := g.runningTest.Load()
	seen := make(map[string]struct{})
	var targets []adapter.Outbound
	appendTarget := func(detour adapter.Outbound) {
		tag := detour.Tag()
		if _, exists := seen[tag]; exists {
			return
		}
		seen[tag] = struct{}{}
		targets = append(targets, detour)
	}
	for _, network := range []string{N.NetworkTCP, N.NetworkUDP} {
		candidates := g.selectionCandidates(network, batch)
		if len(candidates) == 0 {
			continue
		}
		if !slices.ContainsFunc(candidates, func(it selectionCandidate) bool { return it.result.History != nil }) {
			for _, candidate := range candidates {
				if !candidate.pending {
					appendTarget(candidate.outbound)
				}
			}
			continue
		}
		current := g.selected(network)
		if current == nil {
			continue
		}
		for _, candidate := range candidates[:max(candidateIndex(candidates, current), 0)] {
			if candidate.result.History == nil {
				appendTarget(candidate.outbound)
			}
		}
	}
	return targets
}

func (g *URLTestGroup) ensureFallbackProbeLoop() {
	if !g.fallback || !g.started.Load() || g.closed.Load() {
		return
	}
	g.access.Lock()
	defer g.access.Unlock()
	if g.closed.Load() {
		return
	}
	if g.ticker != nil && g.fallbackTicker != nil {
		// The loop may be waiting out a long backoff: wake it soon so that an
		// outbound that just became unavailable is probed without that delay.
		g.scheduleFallbackProbeLocked(g.fallbackTicker, g.fallbackProbeInterval, true)
		return
	}
	g.fallbackRecheck.Store(false)
	if g.ticker == nil || len(g.fallbackRecoveryTargets()) == 0 {
		g.stopFallbackProbeLocked()
		return
	}
	ticker := time.NewTicker(g.fallbackProbeInterval)
	g.fallbackTicker = ticker
	g.fallbackWakeAt = time.Now().Add(g.fallbackProbeInterval)
	if g.pause != nil {
		g.fallbackPauseCallback = pause.RegisterTicker(g.pause, ticker, g.fallbackProbeInterval, nil)
	}
	g.fallbackStop = make(chan struct{})
	go g.loopFallbackProbe(ticker, g.fallbackStop)
}

// scheduleFallbackProbeLocked sets when the probe loop wakes next. With earlierOnly,
// it only moves a later wake-up earlier. It leaves a ticker stopped by pause alone.
func (g *URLTestGroup) scheduleFallbackProbeLocked(ticker *time.Ticker, wait time.Duration, earlierOnly bool) {
	if g.fallbackTicker != ticker || wait <= 0 {
		return
	}
	wakeAt := time.Now().Add(wait)
	if earlierOnly && !g.fallbackWakeAt.After(wakeAt) {
		return
	}
	if g.pause != nil && g.pause.IsPaused() {
		return
	}
	ticker.Reset(wait)
	g.fallbackWakeAt = wakeAt
}

func (g *URLTestGroup) stopIdleFallbackProbe(ticker *time.Ticker) bool {
	g.access.Lock()
	defer g.access.Unlock()
	if g.fallbackTicker != ticker {
		return true
	}
	if g.ticker != nil && len(g.fallbackRecoveryTargets()) > 0 {
		return false
	}
	g.stopFallbackProbeLocked()
	return true
}

func (g *URLTestGroup) stopFallbackProbeTicker(ticker *time.Ticker) {
	g.access.Lock()
	if g.fallbackTicker == ticker {
		g.stopFallbackProbeLocked()
		// Stopped without a selection change: let the next connection restart it.
		g.fallbackRecheck.Store(true)
	}
	g.access.Unlock()
}

func (g *URLTestGroup) loopFallbackProbe(ticker *time.Ticker, closeChan <-chan struct{}) {
	for {
		select {
		case <-closeChan:
			return
		case <-ticker.C:
		}
		if time.Since(g.lastActive.Load()) > g.idleTimeout {
			g.stopFallbackProbeTicker(ticker)
			return
		}
		g.access.Lock()
		active := !g.closed.Load() && g.ticker != nil && g.fallbackTicker == ticker
		g.access.Unlock()
		if !active {
			return
		}
		wait := g.fallbackProbeInterval
		targets := g.fallbackRecoveryTargets()
		if len(targets) == 0 {
			if g.stopIdleFallbackProbe(ticker) {
				return
			}
		} else {
			wait = g.probeFallbackTargets(targets)
		}
		g.access.Lock()
		g.scheduleFallbackProbeLocked(ticker, wait, false)
		g.access.Unlock()
	}
}

// probeFallbackTargets starts recovery probes for the unavailable outbounds behind
// targets and returns how long to wait until one of them can be probed again.
func (g *URLTestGroup) probeFallbackTargets(targets []adapter.Outbound) time.Duration {
	visited := make(map[string]bool)
	var wait time.Duration
	for _, target := range targets {
		g.probeUnavailable(target, g, visited, &wait)
	}
	if wait <= 0 {
		return g.fallbackProbeInterval
	}
	return wait
}

func (g *URLTestGroup) probeUnavailable(detour adapter.Outbound, parent *URLTestGroup, visited map[string]bool, wait *time.Duration) {
	tag := detour.Tag()
	if visited[tag] {
		return
	}
	visited[tag] = true
	if group, ok := detour.(adapter.OutboundGroup); ok {
		owner := g
		if nested, ok := group.(*URLTest); ok {
			owner = nested.group
		}
		_, members := Members(group)
		for _, member := range members {
			owner.probeUnavailable(member, parent, visited, wait)
		}
		return
	}
	if g.history.LoadLinkHistory(tag, g.link) == nil {
		g.startProbe(detour, true, parent)
		if next := g.nextRecoveryProbeDelay(detour, parent.fallbackProbeInterval); *wait <= 0 || next < *wait {
			*wait = next
		}
	}
}

// nextRecoveryProbeDelay returns how long until tag can be probed for recovery again:
// interval while a probe is running or none is held back, else the rest of its backoff.
func (g *URLTestGroup) nextRecoveryProbeDelay(outbound adapter.Outbound, interval time.Duration) time.Duration {
	g.probeAccess.Lock()
	defer g.probeAccess.Unlock()
	if probe := g.probing[outbound.Tag()]; probe != nil && probe.outbound == outbound {
		return interval
	}
	if state := g.loadFallbackProbeStateLocked(outbound); state != nil {
		if remaining := time.Until(state.nextProbe); remaining > 0 {
			return remaining
		}
	}
	return interval
}

// similarDelay reports whether a new delay is within tolerance of the previous one
// and on the same side of max_delay, so it cannot change another group's choice much.
func (g *URLTestGroup) similarDelay(previous, current uint16) bool {
	if max(previous, current)-min(previous, current) > g.tolerance {
		return false
	}
	if g.fallback && g.maxDelay > 0 {
		limit := g.maxDelay
		return (time.Duration(previous)*time.Millisecond <= limit) == (time.Duration(current)*time.Millisecond <= limit)
	}
	return true
}

func (g *URLTestGroup) startProbe(leaf adapter.Outbound, recovery bool, parent *URLTestGroup) {
	if g.closed.Load() || g.ctx.Err() != nil || g.history.IsStale(leaf) {
		return
	}
	tag := leaf.Tag()
	g.probeAccess.Lock()
	defer g.probeAccess.Unlock()
	if probe := g.probing[tag]; probe != nil && probe.outbound == leaf {
		if !recovery {
			probe.verifyFailure = true
		}
		return
	}
	if recovery {
		if state := g.loadFallbackProbeStateLocked(leaf); state != nil && time.Now().Before(state.nextProbe) {
			return
		}
	} else if last, loaded := g.lastVerifyProbe[tag]; loaded && last.outbound == leaf && time.Since(last.time) < g.verifyProbeCooldown {
		// A failure was just verified: repeated failures to unreachable
		// destinations should not keep probing a working outbound.
		return
	}
	probe := &activeProbe{outbound: leaf, verifyFailure: !recovery}
	g.probing[tag] = probe
	go g.probeLeaf(probe, recovery, parent)
}

func (g *URLTestGroup) probeLeaf(probe *activeProbe, recovery bool, parent *URLTestGroup) {
	detour := probe.outbound
	tag := detour.Tag()
	defer func() {
		g.probeAccess.Lock()
		if g.probing[tag] == probe {
			if probe.verifyFailure {
				g.lastVerifyProbe[tag] = verifyProbeRecord{outbound: detour, time: time.Now()}
			}
			delete(g.probing, tag)
		}
		g.probeAccess.Unlock()
	}()
	select {
	case g.probeSlots <- struct{}{}:
	case <-g.close:
		return
	case <-g.ctx.Done():
		return
	}
	defer func() {
		<-g.probeSlots
	}()
	// Recovery probes only restore an outbound, so a short timeout just delays that.
	// A failure verification may mark the outbound unavailable, so it allows as much
	// time as a regular test: otherwise a slow outbound flips between both states.
	timeout := g.verifyProbeTimeout
	if recovery {
		timeout = g.probeTimeout
	}
	probeCtx, cancel := g.closeContext()
	defer cancel()
	testResult, err := g.history.Probe(probeCtx, detour, g.link, urltest.ProbeOptions{Timeout: timeout, Test: g.urlTestFunc, Fresh: true})
	if err != nil {
		return
	}
	if g.closed.Load() || g.ctx.Err() != nil {
		return
	}
	previous := testResult.Previous
	if !testResult.Applied {
		return
	}
	if testResult.Err != nil {
		g.logger.Debug("outbound ", tag, " unavailable: ", testResult.Err)
		if recovery {
			g.recordProbeFailure(detour)
			g.probeAccess.Lock()
			verifyFailure := probe.verifyFailure
			g.probeAccess.Unlock()
			if previous == nil && !verifyFailure {
				return
			}
		}
	} else {
		g.logger.Debug("outbound ", tag, " available: ", testResult.Delay, "ms")
		g.resetConnectionFailures(detour)
		if recovery {
			g.recordProbeRecovery(detour)
		}
		if previous != nil && g.similarDelay(previous.Delay, testResult.Delay) {
			// Still available at about the same delay: no other group needs to
			// reconsider, so only update the groups that started this probe.
			selected := g.performUpdateCheck()
			if parent != g && parent.performUpdateCheck() {
				selected = true
			}
			if selected {
				g.history.NotifyUpdated()
			}
			return
		}
	}
	notifyTestResult(g.outbound, tag, testResult.Err, g)
	if parent != g {
		parent.performUpdateCheck()
	}
	g.history.NotifyUpdated()
}
