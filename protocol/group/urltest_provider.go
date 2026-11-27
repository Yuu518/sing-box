package group

import (
	"context"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing/common"
	E "github.com/sagernet/sing/common/exceptions"
)

func (s *URLTest) start() error {
	s.providerAccess.Lock()
	defer s.providerAccess.Unlock()
	if s.useAllProviders {
		var providerTags []string
		for _, provider := range s.provider.Providers() {
			providerTags = append(providerTags, provider.Tag())
			s.providers[provider.Tag()] = provider
		}
		s.providerTags = providerTags
	} else {
		for i, tag := range s.providerTags {
			provider, loaded := s.provider.Get(tag)
			if !loaded {
				return E.New("outbound provider ", i, " not found: ", tag)
			}
			s.providers[tag] = provider
		}
	}
	if len(s.tags)+len(s.providerTags) == 0 {
		return E.New("missing outbound and provider tags")
	}
	tags, outbounds, cache, err := collectProviderOutbounds("", s.Dependencies(), s.outbound, s.providers, s.providerTags, s.outboundsCache, s.exclude, s.include)
	if err != nil {
		return err
	}
	s.outboundsCache = cache
	group, err := NewURLTestGroup(s.ctx, s.outbound, s.logger, tags, outbounds, s.groupOptions)
	if err != nil {
		return err
	}
	group.self = s
	s.group = group
	if len(s.providerTags) > 0 || s.useAllProviders {
		s.providerCallback = s.provider.RegisterCallback(s.onProviderUpdated)
	}
	return nil
}

func (s *URLTest) close() error {
	s.providerAccess.Lock()
	s.closed = true
	if s.providerCallback != nil {
		s.provider.UnregisterCallback(s.providerCallback)
		s.providerCallback = nil
	}
	s.providerAccess.Unlock()
	return common.Close(
		common.PtrOrNil(s.group),
	)
}

func (s *URLTest) isGroupActive() bool {
	if !s.group.started.Load() {
		return false
	}
	return time.Since(s.group.lastActive.Load()) <= s.group.idleTimeout
}

func (s *URLTest) onProviderUpdated(tag string) error {
	s.providerAccess.Lock()
	if s.closed {
		s.providerAccess.Unlock()
		return nil
	}
	providerTags, relevant := refreshProvider(s.provider, s.providers, s.providerTags, s.useAllProviders, tag)
	if !relevant {
		s.providerAccess.Unlock()
		return nil
	}
	s.providerTags = providerTags
	tags, outbounds, outboundsCache, err := collectProviderOutbounds(
		tag,
		s.Dependencies(),
		s.outbound,
		s.providers,
		s.providerTags,
		s.outboundsCache,
		s.exclude,
		s.include,
	)
	if err != nil {
		s.providerAccess.Unlock()
		return E.Cause(err, s.Tag())
	}
	s.outboundsCache = outboundsCache
	s.group.replaceOutbounds(tags, outbounds)
	s.providerAccess.Unlock()
	if s.isGroupActive() && !s.group.closed.Load() {
		s.group.access.Lock()
		if s.group.ticker != nil {
			s.group.ticker.Reset(s.group.interval)
		}
		s.group.access.Unlock()
		s.providerUpdateCheck.Schedule(func() {
			if s.group.closed.Load() {
				return
			}
			// A check on the previous instances may still be in flight. Wait for
			// it, then replace its results instead of accepting its cached tags.
			_, _ = s.group.runURLTest(s.ctx, false, true)
		})
	}
	return nil
}

// loadMemberTags returns the member tags and outbounds, in the same order.
func (g *URLTestGroup) loadMemberTags() ([]string, []adapter.Outbound) {
	g.membersAccess.RLock()
	defer g.membersAccess.RUnlock()
	return g.tags, g.outbounds
}

func (g *URLTestGroup) storeOutbounds(tags []string, outbounds []adapter.Outbound) {
	g.membersAccess.Lock()
	g.tags = tags
	g.outbounds = outbounds
	g.membersAccess.Unlock()
}

func (s *URLTest) IsChecking() bool {
	return s.group != nil && s.group.isChecking()
}

func (s *URLTest) IsInitialCheckPending() bool {
	return s.group != nil && s.group.isInitialCheckPending()
}

func (s *URLTest) WaitInitialCheck(ctx context.Context) error {
	if s.group == nil {
		return nil
	}
	return s.group.waitInitialCheck(ctx)
}

func (g *URLTestGroup) prepareInitialCheck() {
	g.expectInitialCheck.Store(true)
}

func (g *URLTestGroup) markInitialCheckDone() {
	if g.initialCheckDone == nil {
		return
	}
	g.initialCheckOnce.Do(func() {
		close(g.initialCheckDone)
	})
}

func (g *URLTestGroup) isInitialCheckPending() bool {
	if (!g.started.Load() && !g.expectInitialCheck.Load()) || g.closed.Load() || g.initialCheckDone == nil {
		return false
	}
	select {
	case <-g.initialCheckDone:
		return false
	default:
		return true
	}
}

func (g *URLTestGroup) waitInitialCheck(ctx context.Context) error {
	if (!g.started.Load() && !g.expectInitialCheck.Load()) || g.closed.Load() || g.initialCheckDone == nil {
		return nil
	}
	select {
	case <-g.initialCheckDone:
		return nil
	case <-g.close:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// replaceOutbounds updates the members after a provider update, and selects again
// for a network whose selected member was removed.
func (g *URLTestGroup) replaceOutbounds(tags []string, outbounds []adapter.Outbound) {
	g.storeOutbounds(tags, outbounds)
	if containsOutbound(outbounds, g.selectedOutboundTCP.Load()) && containsOutbound(outbounds, g.selectedOutboundUDP.Load()) {
		return
	}
	if g.performUpdateCheck() && g.history != nil {
		g.history.NotifyUpdated()
	}
}

func containsOutbound(outbounds []adapter.Outbound, selected adapter.Outbound) bool {
	if selected == nil {
		return true
	}
	for _, outbound := range outbounds {
		if outbound == selected {
			return true
		}
	}
	return false
}
