package group

import (
	"slices"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/urltest"
	C "github.com/sagernet/sing-box/constant"
	N "github.com/sagernet/sing/common/network"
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
	verifyFailure bool
}

type fallbackProbeState struct {
	consecutiveFailures int
	lastRecovered       time.Time
	flapBackoff         time.Duration
	nextProbe           time.Time
	failedSequence      uint64
}

func (g *URLTestGroup) fallbackProbeStateLocked(leaf adapter.Outbound) *fallbackProbeState {
	state, loaded := g.fallbackStates[leaf]
	if !loaded {
		state = &fallbackProbeState{}
		g.fallbackStates[leaf] = state
	}
	return state
}

func (g *URLTestGroup) recordFlapFailure(leaf adapter.Outbound, sequence uint64) {
	now := time.Now()
	g.probeAccess.Lock()
	defer g.probeAccess.Unlock()
	state, loaded := g.fallbackStates[leaf]
	if !loaded || state.lastRecovered.IsZero() || state.failedSequence == sequence {
		return
	}
	state.failedSequence = sequence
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

func (g *URLTestGroup) recordProbeFailure(leaf adapter.Outbound) {
	now := time.Now()
	g.probeAccess.Lock()
	defer g.probeAccess.Unlock()
	state := g.fallbackProbeStateLocked(leaf)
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

func (g *URLTestGroup) recordProbeRecovery(leaf adapter.Outbound) {
	now := time.Now()
	g.probeAccess.Lock()
	defer g.probeAccess.Unlock()
	state := g.fallbackProbeStateLocked(leaf)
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
	seen := make(map[adapter.Outbound]struct{})
	var targets []adapter.Outbound
	appendTarget := func(detour adapter.Outbound) {
		if _, exists := seen[detour]; exists {
			return
		}
		seen[detour] = struct{}{}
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

func (g *URLTestGroup) probeRecoveryTargets() time.Duration {
	if !g.fallback || g.closed.Load() {
		return 0
	}
	targets := g.fallbackRecoveryTargets()
	if len(targets) == 0 {
		return 0
	}
	return g.probeFallbackTargets(targets)
}

// probeFallbackTargets starts recovery probes for the unavailable outbounds behind
// targets and returns how long to wait until one of them can be probed again.
func (g *URLTestGroup) probeFallbackTargets(targets []adapter.Outbound) time.Duration {
	visited := make(map[adapter.Outbound]bool)
	var wait time.Duration
	for _, target := range targets {
		g.probeUnavailable(target, g, visited, &wait)
	}
	if wait <= 0 {
		return g.fallbackProbeInterval
	}
	return wait
}

func (g *URLTestGroup) probeUnavailable(detour adapter.Outbound, parent *URLTestGroup, visited map[adapter.Outbound]bool, wait *time.Duration) {
	if visited[detour] {
		return
	}
	visited[detour] = true
	if group, ok := detour.(adapter.OutboundGroup); ok {
		if g.outbound == nil {
			return
		}
		owner := g
		if nested, ok := group.(*URLTest); ok {
			owner = nested.group
		}
		for _, memberTag := range group.All() {
			if member, loaded := ResolveMember(g.outbound, group, memberTag); loaded {
				owner.probeUnavailable(member, parent, visited, wait)
			}
		}
		return
	}
	if g.history.LoadResult(detour, g.link).History == nil {
		g.startProbe(detour, true, parent)
		if next := g.nextRecoveryProbeDelay(detour, parent.fallbackProbeInterval); *wait <= 0 || next < *wait {
			*wait = next
		}
	}
}

// nextRecoveryProbeDelay returns how long until tag can be probed for recovery again:
// interval while a probe is running or none is held back, else the rest of its backoff.
func (g *URLTestGroup) nextRecoveryProbeDelay(leaf adapter.Outbound, interval time.Duration) time.Duration {
	g.probeAccess.Lock()
	defer g.probeAccess.Unlock()
	if _, probing := g.probing[leaf]; probing {
		return interval
	}
	if state := g.fallbackStates[leaf]; state != nil {
		if remaining := time.Until(state.nextProbe); remaining > 0 {
			return remaining
		}
	}
	return interval
}

func (g *URLTestGroup) startProbe(leaf adapter.Outbound, recovery bool, parent *URLTestGroup) {
	if g.closed.Load() || g.ctx.Err() != nil {
		return
	}
	g.probeAccess.Lock()
	defer g.probeAccess.Unlock()
	if probe, probing := g.probing[leaf]; probing {
		if !recovery {
			probe.verifyFailure = true
		}
		return
	}
	if recovery {
		if state := g.fallbackStates[leaf]; state != nil && time.Now().Before(state.nextProbe) {
			return
		}
	} else if last, loaded := g.lastVerifyProbe[leaf]; loaded && time.Since(last) < g.verifyProbeCooldown {
		// A failure was just verified: repeated failures to unreachable
		// destinations should not keep probing a working outbound.
		return
	}
	g.probing[leaf] = &activeProbe{verifyFailure: !recovery}
	go g.probeLeaf(leaf, recovery, parent)
}

func (g *URLTestGroup) probeLeaf(detour adapter.Outbound, recovery bool, parent *URLTestGroup) {
	tag := detour.Tag()
	defer func() {
		g.probeAccess.Lock()
		if probe := g.probing[detour]; probe != nil && probe.verifyFailure {
			g.lastVerifyProbe[detour] = time.Now()
		}
		delete(g.probing, detour)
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
	testResult, err := g.history.Probe(probeCtx, detour, g.link, urltest.ProbeOptions{Timeout: timeout, Test: g.testFunc, Fresh: true})
	if err != nil || !testResult.Applied {
		return
	}
	if g.closed.Load() || g.ctx.Err() != nil {
		return
	}
	if testResult.Err != nil {
		g.logger.Debug("outbound ", tag, " unavailable: ", testResult.Err)
		if recovery {
			g.recordProbeFailure(detour)
		}
	} else {
		g.logger.Debug("outbound ", tag, " available: ", testResult.Delay, "ms")
		g.recordProbeSuccess(detour)
		if recovery {
			g.recordProbeRecovery(detour)
		}
	}
	g.update(nil)
	if parent != g {
		parent.update(nil)
	}
}
