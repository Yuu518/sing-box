package group

import (
	"context"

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
	_, outbounds, cache, err := collectProviderOutbounds("", s.Dependencies(), s.outbound, s.providers, s.providerTags, s.outboundsCache, s.exclude, s.include)
	if err != nil {
		return err
	}
	s.outboundsCache = cache
	group, err := NewURLTestGroup(s.ctx, s.outbound, s.logger, outbounds, s.groupOptions)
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
	_, outbounds, outboundsCache, err := collectProviderOutbounds(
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
	s.group.ReplaceMembers(outbounds)
	s.providerAccess.Unlock()
	return nil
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
