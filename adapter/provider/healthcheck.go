package provider

import (
	"context"
	"sync"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/urltest"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing/common/batch"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/service"
	"github.com/sagernet/sing/service/pause"
)

func (a *Adapter) startHealthCheck() {
	a.healthCheckAccess.Lock()
	defer a.healthCheckAccess.Unlock()
	if a.ticker != nil {
		return
	}
	a.ticker = time.NewTicker(a.interval)
	if a.pause != nil {
		a.pauseCallback = pause.RegisterTicker(a.pause, a.ticker, a.interval, nil)
	}
	a.done = make(chan struct{})
	go a.loopCheck(a.ticker, a.done)
}

func (a *Adapter) loopCheck(ticker *time.Ticker, done chan struct{}) {
	a.healthcheck(a.ctx, a.link, a.timeout, true)
	for {
		select {
		case <-a.ctx.Done():
			return
		case <-done:
			return
		case <-ticker.C:
			a.healthcheck(a.ctx, a.link, a.timeout, true)
		}
	}
}

func (a *Adapter) HealthCheck(ctx context.Context) (map[string]uint16, error) {
	return a.HealthCheckWithOptions(ctx, "", 0)
}

func (a *Adapter) HealthCheckWithOptions(ctx context.Context, link string, timeout time.Duration) (map[string]uint16, error) {
	a.healthCheckAccess.Lock()
	if a.ticker != nil {
		select {
		case <-a.done:
		default:
			a.ticker.Reset(a.interval)
		}
	}
	a.healthCheckAccess.Unlock()
	if link == "" {
		link = a.link
	}
	if timeout <= 0 {
		timeout = a.timeout
	}
	return a.healthcheck(ctx, link, timeout, false)
}

// healthcheck tests every member and returns the delays of those available. A
// periodic check is skipped while another check runs; other checks, such as a
// manual one or one after an update, always run: tests of a member that is being
// tested already are shared through the history storage.
func (a *Adapter) healthcheck(ctx context.Context, link string, timeout time.Duration, periodic bool) (map[string]uint16, error) {
	return a.healthcheckOutbounds(ctx, link, timeout, periodic, a.Outbounds())
}

func (a *Adapter) healthcheckOutbounds(ctx context.Context, link string, timeout time.Duration, periodic bool, outbounds []adapter.Outbound) (map[string]uint16, error) {
	result := make(map[string]uint16)
	if a.history == nil {
		return result, E.New("missing URL test history storage")
	}
	if periodic {
		if !a.checks.CompareAndSwap(0, 1) {
			return result, nil
		}
	} else {
		a.checks.Add(1)
	}
	defer a.checks.Add(-1)
	outboundManager := service.FromContext[adapter.OutboundManager](a.ctx)
	b, _ := batch.New(ctx, batch.WithConcurrencyNum[any](10))
	var resultAccess sync.Mutex
	for _, detour := range outbounds {
		tag := detour.Tag()
		b.Go(tag, func() (any, error) {
			urltest.WaitDetourInitialCheck(ctx, outboundManager, a.OutboundScope().Outbound, detour)
			probeResult, err := a.history.Probe(ctx, detour, link, urltest.ProbeOptions{Timeout: timeout})
			if err == nil && probeResult.Inconclusive {
				probeResult, err = a.history.Probe(ctx, detour, link, urltest.ProbeOptions{Timeout: C.TCPTimeout})
			}
			if err != nil || probeResult.Sequence == 0 && probeResult.Err != nil {
				// Canceled, or the test never ran: nothing was learned.
				return nil, nil
			}
			if probeResult.Err != nil {
				a.logger.Debug("outbound ", tag, " unavailable: ", probeResult.Err)
				return nil, nil
			}
			a.logger.Debug("outbound ", tag, " available: ", probeResult.Delay, "ms")
			if probeResult.Applied || !a.history.IsStale(detour) {
				resultAccess.Lock()
				result[tag] = probeResult.Delay
				resultAccess.Unlock()
			}
			return nil, nil
		})
	}
	b.Wait()
	a.history.NotifyUpdated()
	if outboundManager != nil {
		memberSet := make(map[adapter.Outbound]bool, len(outbounds))
		for _, detour := range outbounds {
			memberSet[detour] = true
		}
		for _, ob := range outboundManager.Outbounds() {
			urlTestGroup, isURLTestGroup := ob.(adapter.URLTestGroup)
			if !isURLTestGroup {
				continue
			}
			if checker, ok := ob.(interface{ IsChecking() bool }); ok && checker.IsChecking() {
				continue
			}
			if pending, ok := ob.(interface{ IsInitialCheckPending() bool }); ok && pending.IsInitialCheckPending() {
				continue
			}
			if !groupContainsAny(urlTestGroup, memberSet, map[adapter.Outbound]bool{ob: true}) {
				continue
			}
			urlTestGroup.PerformUpdateCheck()
		}
	}
	return result, nil
}

func groupContainsAny(outboundGroup adapter.OutboundGroup, targets map[adapter.Outbound]bool, visited map[adapter.Outbound]bool) bool {
	for _, tag := range outboundGroup.All() {
		member, loaded := outboundGroup.Member(tag)
		if !loaded || member == nil {
			continue
		}
		if targets[member] {
			return true
		}
		memberGroup, isGroup := member.(adapter.OutboundGroup)
		if !isGroup || visited[member] {
			continue
		}
		visited[member] = true
		if groupContainsAny(memberGroup, targets, visited) {
			return true
		}
	}
	return false
}
