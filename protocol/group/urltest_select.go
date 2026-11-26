package group

import (
	"slices"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/interrupt"
	"github.com/sagernet/sing-box/common/urltest"
	"github.com/sagernet/sing/common"
	N "github.com/sagernet/sing/common/network"
)

func (g *URLTestGroup) Select(network string) (adapter.Outbound, bool) {
	return g.selectOutbound(network, nil, g.runningTest.Load())
}

func (g *URLTestGroup) selected(network string) adapter.Outbound {
	if network == N.NetworkUDP {
		return g.selectedOutboundUDP.Load()
	}
	return g.selectedOutboundTCP.Load()
}

type selectionCandidate struct {
	outbound adapter.Outbound
	tag      string
	link     string
	result   urltest.Result
	pending  bool
}

func (g *URLTestGroup) selectionCandidates(network string, batch *urlTestBatch) []selectionCandidate {
	members := g.loadMembers()
	candidates := make([]selectionCandidate, 0, len(members))
	keys := make([]urltest.HistoryKey, 0, len(members))
	for _, detour := range members {
		if !common.Contains(detour.Network(), network) {
			continue
		}
		tag, link := resultTag(detour, network, g.link)
		candidates = append(candidates, selectionCandidate{outbound: detour, tag: tag, link: link})
		keys = append(keys, urltest.HistoryKey{Tag: tag, Link: link})
	}
	for i, result := range g.history.LoadLinkResults(keys) {
		candidates[i].result = result
	}
	batch.markPending(candidates)
	return candidates
}

func candidateIndex(candidates []selectionCandidate, outbound adapter.Outbound) int {
	return slices.IndexFunc(candidates, func(it selectionCandidate) bool {
		return it.outbound == outbound
	})
}

func (g *URLTestGroup) selectOutbound(network string, failedOutbound adapter.Outbound, batch *urlTestBatch) (adapter.Outbound, bool) {
	current := g.selected(network)
	return g.selectFromCandidates(network, g.selectionCandidates(network, batch), current, failedOutbound, batch)
}

func (g *URLTestGroup) selectFromCandidates(network string, candidates []selectionCandidate, current adapter.Outbound, failedOutbound adapter.Outbound, batch *urlTestBatch) (adapter.Outbound, bool) {
	if g.fallback {
		return g.selectFallbackOutbound(network, candidates, current, failedOutbound, batch)
	}
	var (
		minDelay    uint16
		minOutbound adapter.Outbound
	)
	if current != nil && current != failedOutbound {
		if index := candidateIndex(candidates, current); index >= 0 && candidates[index].result.History != nil {
			minOutbound = current
			minDelay = candidates[index].result.History.Delay
		}
	}
	for _, candidate := range candidates {
		if candidate.outbound != current && candidate.pending {
			continue
		}
		history := candidate.result.History
		if history == nil {
			continue
		}
		if minOutbound == nil {
			minDelay = history.Delay
			minOutbound = candidate.outbound
		} else if current != nil && minOutbound == current {
			if uint32(minDelay) > uint32(history.Delay)+uint32(g.tolerance) {
				minDelay = history.Delay
				minOutbound = candidate.outbound
			}
		} else if history.Delay < minDelay {
			minDelay = history.Delay
			minOutbound = candidate.outbound
		}
	}
	if minOutbound == nil {
		return g.selectWithoutHistory(network, candidates, current, failedOutbound, batch), false
	}
	return minOutbound, true
}

func (g *URLTestGroup) selectFallbackOutbound(network string, candidates []selectionCandidate, current adapter.Outbound, failedOutbound adapter.Outbound, batch *urlTestBatch) (adapter.Outbound, bool) {
	var (
		currentPrevious      uint16
		currentAvailable     bool
		bestExceededDelay    uint16
		bestExceededOutbound adapter.Outbound
	)
	if g.maxDelay > 0 && current != nil && current != failedOutbound {
		if index := candidateIndex(candidates, current); index >= 0 && candidates[index].result.History != nil {
			currentPrevious = candidates[index].result.PreviousDelay
			currentAvailable = true
		}
	}
	beforeCurrent := true
	for _, candidate := range candidates {
		if candidate.outbound == current {
			beforeCurrent = false
		} else if candidate.pending {
			continue
		}
		history := candidate.result.History
		if history == nil {
			continue
		}
		if currentAvailable && candidate.outbound != current && !g.preferFallbackDelay(candidate.result.PreviousDelay, currentPrevious, beforeCurrent) {
			continue
		}
		if g.maxDelay == 0 || time.Duration(history.Delay)*time.Millisecond <= g.maxDelay {
			return candidate.outbound, true
		}
		if bestExceededOutbound == nil || history.Delay < bestExceededDelay {
			bestExceededOutbound = candidate.outbound
			bestExceededDelay = history.Delay
		}
	}
	if bestExceededOutbound != nil {
		return bestExceededOutbound, true
	}
	return g.selectWithoutHistory(network, candidates, current, failedOutbound, batch), false
}

func (g *URLTestGroup) preferFallbackDelay(candidate, current uint16, candidateFirst bool) bool {
	candidateWithinLimit := time.Duration(candidate)*time.Millisecond <= g.maxDelay
	currentWithinLimit := time.Duration(current)*time.Millisecond <= g.maxDelay
	if candidateWithinLimit != currentWithinLimit {
		return candidateWithinLimit
	}
	if !candidateWithinLimit && candidate != current {
		return candidate < current
	}
	return candidateFirst
}

func (g *URLTestGroup) selectWithoutHistory(network string, candidates []selectionCandidate, current adapter.Outbound, failedOutbound adapter.Outbound, batch *urlTestBatch) adapter.Outbound {
	hadHistory := batch != nil && batch.hadHistory[network]
	var firstUnknown, retained adapter.Outbound
	for _, candidate := range candidates {
		if candidate.tag == "" {
			continue
		}
		if retained == nil || candidate.outbound == current {
			retained = candidate.outbound
		}
		if candidate.outbound == failedOutbound || (candidate.result.Known && candidate.result.History == nil) {
			continue
		}
		if candidate.pending && hadHistory {
			continue
		}
		if candidate.outbound == current {
			return current
		}
		if firstUnknown == nil {
			firstUnknown = candidate.outbound
		}
	}
	if firstUnknown != nil {
		return firstUnknown
	}
	return retained
}

func (g *URLTestGroup) handleBatchResult(tag string, link string, batch *urlTestBatch) {
	var failedTag string
	if history := g.history.LoadLinkHistory(tag, link); history == nil {
		failedTag = tag
	} else if !g.shouldSwitchMidBatchOnSuccess(tag, history.Delay, batch) {
		return
	}
	if selected, _ := g.performUpdateCheckWithFailed(failedTag, batch); selected {
		g.history.NotifyUpdated()
	}
}

func (g *URLTestGroup) shouldSwitchMidBatchOnSuccess(tag string, delay uint16, batch *urlTestBatch) bool {
	if g.fallback {
		return g.shouldSwitchMidBatchFallback(tag, delay, batch, N.NetworkTCP) ||
			g.shouldSwitchMidBatchFallback(tag, delay, batch, N.NetworkUDP)
	}
	return g.selectedUnavailableAndNotInFlight(N.NetworkTCP, batch) ||
		g.selectedUnavailableAndNotInFlight(N.NetworkUDP, batch)
}

func (g *URLTestGroup) shouldSwitchMidBatchFallback(tag string, delay uint16, batch *urlTestBatch, network string) bool {
	current := g.selected(network)
	if current == nil {
		candidates := g.selectionCandidates(network, batch)
		index := slices.IndexFunc(candidates, func(it selectionCandidate) bool {
			return it.tag == tag || it.outbound.Tag() == tag
		})
		return index >= 0 && !slices.ContainsFunc(candidates[:index], func(it selectionCandidate) bool {
			return it.pending
		})
	}
	// Called for every result of a batch: find both positions without loading
	// the history of every member.
	index, currentIndex, position := -1, -1, 0
	for _, detour := range g.loadMembers() {
		if !common.Contains(detour.Network(), network) {
			continue
		}
		if index < 0 && (detour.Tag() == tag || RealTag(detour, network) == tag) {
			index = position
		}
		if detour == current {
			currentIndex = position
		}
		position++
	}
	if index < 0 {
		return false
	}
	if currentIndex >= 0 && index < currentIndex && (g.maxDelay == 0 || time.Duration(delay)*time.Millisecond <= g.maxDelay) {
		return true
	}
	return g.selectedUnavailableAndNotInFlight(network, batch)
}

func (g *URLTestGroup) selectedUnavailableAndNotInFlight(network string, batch *urlTestBatch) bool {
	selectedOutbound := g.selected(network)
	if selectedOutbound == nil {
		return false
	}
	tag, link := resultTag(selectedOutbound, network, g.link)
	if g.history.LoadLinkHistory(tag, link) != nil {
		return false
	}
	return !batch.pending(selectedOutbound, tag, link)
}

func (g *URLTestGroup) performUpdateCheck() bool {
	selected, _ := g.performUpdateCheckWithFailed("", nil)
	return selected
}

func (g *URLTestGroup) performUpdateCheckWithFailed(failedTag string, batch *urlTestBatch) (bool, bool) {
	g.updateAccess.Lock()
	if batch == nil {
		batch = g.runningTest.Load()
	}
	var (
		retired   []*interrupt.Group
		updateTCP networkUpdate
		updateUDP networkUpdate
	)
	updateTCP, retired = g.updateNetworkLocked(N.NetworkTCP, failedTag, batch, retired)
	updateUDP, retired = g.updateNetworkLocked(N.NetworkUDP, failedTag, batch, retired)
	if g.fallback && (updateTCP.failed != nil || updateUDP.failed != nil) {
		g.recordFlapFailure(failedTag)
	}
	g.updateAccess.Unlock()
	for _, connections := range retired {
		connections.Close()
	}
	if g.fallback {
		g.ensureFallbackProbeLoop()
	}
	selected := updateTCP.changed || updateUDP.changed
	return selected, (updateTCP.failed != nil && !updateTCP.exists) || (updateUDP.failed != nil && !updateUDP.exists)
}

type networkUpdate struct {
	failed  adapter.Outbound
	exists  bool
	changed bool
}

// updateNetworkLocked selects the outbound for network from one candidate list,
// shared by every step, and stores it. It must hold updateAccess.
func (g *URLTestGroup) updateNetworkLocked(network string, failedTag string, batch *urlTestBatch, retired []*interrupt.Group) (networkUpdate, []*interrupt.Group) {
	var update networkUpdate
	current := g.selected(network)
	candidates := g.selectionCandidates(network, batch)
	update.failed = failedCandidate(network, candidates, current, failedTag)
	var outbound adapter.Outbound
	outbound, update.exists = g.selectFromCandidates(network, candidates, current, update.failed, batch)
	retired = g.takeOldConnections(network, outbound, retired)
	if outbound != nil && outbound != current {
		if network == N.NetworkUDP {
			g.selectedOutboundUDP.Store(outbound)
		} else {
			g.selectedOutboundTCP.Store(outbound)
		}
		update.changed = true
	}
	return update, retired
}

// failedCandidate returns the member that tag failed in: the current selection if
// tag is its outbound, or with nothing selected, the first member using tag.
func failedCandidate(network string, candidates []selectionCandidate, current adapter.Outbound, tag string) adapter.Outbound {
	if tag == "" {
		return nil
	}
	if current == nil {
		for _, candidate := range candidates {
			if candidate.tag == tag {
				return candidate.outbound
			}
		}
		return nil
	}
	currentTag := ""
	if index := candidateIndex(candidates, current); index >= 0 {
		currentTag = candidates[index].tag
	} else {
		currentTag = RealTag(current, network)
	}
	if currentTag == tag {
		return current
	}
	return nil
}

func (g *URLTestGroup) takeOldConnections(network string, selected adapter.Outbound, retired []*interrupt.Group) []*interrupt.Group {
	g.connectionAccess.Lock()
	defer g.connectionAccess.Unlock()
	if len(g.connectionGroups) == 0 {
		return retired
	}
	leaf := selectedOutbound(selected, network, false)
	for key, connections := range g.connectionGroups {
		if key.network == network && key.leaf != leaf {
			delete(g.connectionGroups, key)
			retired = append(retired, connections)
		}
	}
	return retired
}
