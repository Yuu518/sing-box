package urltest

import (
	"context"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/interrupt"
	C "github.com/sagernet/sing-box/constant"
	N "github.com/sagernet/sing/common/network"
)

const defaultURLTestLink = "https://www.gstatic.com/generate_204"

type inflightKey struct {
	outbound adapter.Outbound
	link     string
}

type inflightCall struct {
	done     chan struct{}
	cancel   context.CancelFunc
	waiters  int
	finished bool
	delay    uint16
	err      error
}

type initialCheckWaiter interface {
	IsInitialCheckPending() bool
	WaitInitialCheck(ctx context.Context) error
}

func normalizeURLTestLink(link string) string {
	if link == "" {
		return defaultURLTestLink
	}
	return link
}

func (s *HistoryStorage) closeInflight() {
	s.inflightAccess.Lock()
	s.closed = true
	var cancels []context.CancelFunc
	for key, call := range s.inflight {
		cancels = append(cancels, call.cancel)
		delete(s.inflight, key)
	}
	s.inflightAccess.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
}

func (s *HistoryStorage) URLTest(ctx context.Context, link string, detour adapter.Outbound) (uint16, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if s == nil || detour == nil {
		return URLTest(interrupt.ContextWithIsURLTestConnection(ctx), link, detour)
	}
	normalizedLink := normalizeURLTestLink(link)
	key := inflightKey{
		outbound: detour,
		link:     normalizedLink,
	}
	s.inflightAccess.Lock()
	if s.closed {
		s.inflightAccess.Unlock()
		return 0, context.Canceled
	}
	if s.inflight == nil {
		s.inflight = make(map[inflightKey]*inflightCall)
	}
	call, exists := s.inflight[key]
	if !exists {
		probeCtx, cancel := context.WithTimeout(interrupt.ContextWithIsURLTestConnection(context.WithoutCancel(ctx)), C.TCPTimeout)
		call = &inflightCall{
			done:    make(chan struct{}),
			cancel:  cancel,
			waiters: 1,
		}
		s.inflight[key] = call
		s.inflightAccess.Unlock()
		go func() {
			defer cancel()
			delay, err := URLTest(probeCtx, normalizedLink, detour)
			s.inflightAccess.Lock()
			call.delay = delay
			call.err = err
			call.finished = true
			if s.inflight[key] == call {
				delete(s.inflight, key)
			}
			close(call.done)
			s.inflightAccess.Unlock()
		}()
	} else {
		call.waiters++
		s.inflightAccess.Unlock()
	}
	select {
	case <-call.done:
		s.inflightAccess.Lock()
		call.waiters--
		s.inflightAccess.Unlock()
		return call.delay, call.err
	case <-ctx.Done():
		s.inflightAccess.Lock()
		call.waiters--
		shouldCancel := call.waiters == 0 && !call.finished
		if shouldCancel && s.inflight[key] == call {
			delete(s.inflight, key)
		}
		s.inflightAccess.Unlock()
		if shouldCancel {
			call.cancel()
		}
		return 0, ctx.Err()
	}
}

func (s *HistoryStorage) UpdateURLTestHistoryForOutboundsWithStart(stored map[adapter.Outbound]*adapter.URLTestHistory, deleted map[adapter.Outbound]time.Time) map[adapter.Outbound]bool {
	if s == nil {
		return nil
	}
	s.access.Lock()
	defer s.access.Unlock()
	if len(s.retiredProviderOutbounds) > 0 {
		s.pruneRetiredLocked(time.Now())
	}
	for outbound, startedAt := range deleted {
		if outbound == nil {
			continue
		}
		if _, loaded := s.providerOutbounds[outbound]; loaded {
			if existing := s.providerHistory[outbound]; existing == nil || !existing.Time.After(startedAt) {
				delete(s.providerHistory, outbound)
			}
		} else if _, retired := s.retiredProviderOutbounds[outbound]; !retired {
			if existing := s.delayHistory[outbound.Tag()]; existing == nil || !existing.Time.After(startedAt) {
				delete(s.delayHistory, outbound.Tag())
			}
		}
	}
	storedOutbounds := make(map[adapter.Outbound]bool, len(stored))
	for outbound, history := range stored {
		if outbound == nil || history == nil {
			continue
		}
		if _, loaded := s.providerOutbounds[outbound]; loaded {
			if existing := s.providerHistory[outbound]; existing == nil || !existing.Time.After(history.Time) {
				s.providerHistory[outbound] = history
			}
			storedOutbounds[outbound] = true
		} else if _, retired := s.retiredProviderOutbounds[outbound]; !retired {
			if existing := s.delayHistory[outbound.Tag()]; existing == nil || !existing.Time.After(history.Time) {
				s.delayHistory[outbound.Tag()] = history
			}
			storedOutbounds[outbound] = true
		}
	}
	return storedOutbounds
}

func WaitDetourInitialCheck(ctx context.Context, outboundManager adapter.OutboundManager, resolve func(string) (adapter.Outbound, bool), outbound adapter.Outbound, exclude ...adapter.Outbound) {
	if outbound == nil || ctx.Err() != nil {
		return
	}
	resolveDep := func(tag string) (adapter.Outbound, bool) {
		if resolve != nil {
			if dep, loaded := resolve(tag); loaded {
				return dep, true
			}
		}
		if outboundManager != nil {
			if dep, loaded := outboundManager.Outbound(tag); loaded {
				return dep, true
			}
		}
		return adapter.ProviderOutbound(ctx, tag)
	}
	excluded := make(map[adapter.Outbound]bool, len(exclude)+1)
	excluded[outbound] = true
	for _, it := range exclude {
		if it != nil {
			excluded[it] = true
		}
	}
	visited := make(map[adapter.Outbound]bool, len(excluded))
	for it := range excluded {
		visited[it] = true
	}
	var waiters []initialCheckWaiter
	var collect func(current adapter.Outbound)
	collect = func(current adapter.Outbound) {
		for _, depTag := range current.Dependencies() {
			dep, loaded := resolveDep(depTag)
			if !loaded || dep == nil || visited[dep] {
				continue
			}
			visited[dep] = true
			if waiter, ok := dep.(initialCheckWaiter); ok {
				if waiter.IsInitialCheckPending() {
					if group, isGroup := dep.(adapter.OutboundGroup); !isGroup || !groupReachesAny(group, excluded, resolveDep) {
						waiters = append(waiters, waiter)
					}
				}
				continue
			}
			if group, isGroup := dep.(adapter.OutboundGroup); isGroup {
				if selected := group.Selected(N.NetworkTCP); selected != nil && !visited[selected] {
					visited[selected] = true
					if waiter, ok := selected.(initialCheckWaiter); ok {
						if waiter.IsInitialCheckPending() {
							if waiterGroup, isWaiterGroup := selected.(adapter.OutboundGroup); !isWaiterGroup || !groupReachesAny(waiterGroup, excluded, resolveDep) {
								waiters = append(waiters, waiter)
							}
						}
						continue
					}
					collect(selected)
				}
				continue
			}
			collect(dep)
		}
	}
	collect(outbound)
	if len(waiters) == 0 {
		return
	}
	waitCtx, cancel := context.WithTimeout(ctx, C.TCPTimeout)
	defer cancel()
	for _, waiter := range waiters {
		if err := waiter.WaitInitialCheck(waitCtx); err != nil {
			return
		}
	}
}

func groupReachesAny(root adapter.OutboundGroup, targets map[adapter.Outbound]bool, resolve func(string) (adapter.Outbound, bool)) bool {
	visited := map[adapter.Outbound]bool{root: true}
	var walk func(current adapter.Outbound) bool
	walk = func(current adapter.Outbound) bool {
		if _, isURLTest := current.(adapter.URLTestGroup); isURLTest {
			group := current.(adapter.OutboundGroup)
			for _, tag := range group.All() {
				member, loaded := group.Member(tag)
				if !loaded || member == nil {
					continue
				}
				if targets[member] {
					return true
				}
				if visited[member] {
					continue
				}
				visited[member] = true
				if walk(member) {
					return true
				}
			}
			return false
		}
		if group, isGroup := current.(adapter.OutboundGroup); isGroup {
			selected := group.Selected(N.NetworkTCP)
			if selected != nil {
				if targets[selected] {
					return true
				}
				if !visited[selected] {
					visited[selected] = true
					if walk(selected) {
						return true
					}
				}
			}
			return false
		}
		for _, depTag := range current.Dependencies() {
			dep, loaded := resolve(depTag)
			if !loaded || dep == nil {
				continue
			}
			if targets[dep] {
				return true
			}
			if visited[dep] {
				continue
			}
			visited[dep] = true
			if walk(dep) {
				return true
			}
		}
		return false
	}
	return walk(root)
}
