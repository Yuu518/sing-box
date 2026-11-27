package urltest

import (
	"context"
	"crypto/tls"
	"maps"
	"net"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/sagernet/sing-anytls"
	"github.com/sagernet/sing-box/adapter"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-mux"
	"github.com/sagernet/sing-snell"
	"github.com/sagernet/sing/common"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/common/ntp"
	"github.com/sagernet/sing/common/observable"
)

const retiredProviderOutboundTTL = 5 * time.Minute

type HistoryStorage struct {
	access                   sync.RWMutex
	delayHistory             map[string]*adapter.URLTestHistory
	providerHistory          map[adapter.Outbound]*adapter.URLTestHistory
	providerOutbounds        map[adapter.Outbound]struct{}
	retiredProviderOutbounds map[adapter.Outbound]time.Time
	updateHooks              []*observable.Subscriber[struct{}]
	inflightAccess           sync.Mutex
	inflight                 map[inflightKey]*inflightCall
	closed                   bool
}

func NewHistoryStorage() *HistoryStorage {
	return &HistoryStorage{
		delayHistory:             make(map[string]*adapter.URLTestHistory),
		providerHistory:          make(map[adapter.Outbound]*adapter.URLTestHistory),
		providerOutbounds:        make(map[adapter.Outbound]struct{}),
		retiredProviderOutbounds: make(map[adapter.Outbound]time.Time),
	}
}

func (s *HistoryStorage) AddProviderOutbound(outbound adapter.Outbound) {
	s.access.Lock()
	defer s.access.Unlock()
	s.providerOutbounds[outbound] = struct{}{}
}

func (s *HistoryStorage) pruneRetiredLocked(now time.Time) {
	for retired, removedAt := range s.retiredProviderOutbounds {
		if now.Sub(removedAt) > retiredProviderOutboundTTL {
			delete(s.retiredProviderOutbounds, retired)
		}
	}
}

func (s *HistoryStorage) RemoveProviderOutbound(outbound adapter.Outbound) {
	s.access.Lock()
	defer s.access.Unlock()
	if _, loaded := s.providerOutbounds[outbound]; !loaded {
		return
	}
	delete(s.providerOutbounds, outbound)
	delete(s.providerHistory, outbound)
	now := time.Now()
	s.pruneRetiredLocked(now)
	s.retiredProviderOutbounds[outbound] = now
	s.notifyUpdated()
}

func (s *HistoryStorage) LoadURLTestHistoryForOutbound(outbound adapter.Outbound) *adapter.URLTestHistory {
	if s == nil || outbound == nil {
		return nil
	}
	s.access.RLock()
	defer s.access.RUnlock()
	if _, loaded := s.providerOutbounds[outbound]; loaded {
		return s.providerHistory[outbound]
	}
	if _, retired := s.retiredProviderOutbounds[outbound]; retired {
		return nil
	}
	return s.delayHistory[outbound.Tag()]
}

func (s *HistoryStorage) StoreURLTestHistoryForOutbound(outbound adapter.Outbound, history *adapter.URLTestHistory) bool {
	if s == nil || outbound == nil {
		return false
	}
	s.access.Lock()
	defer s.access.Unlock()
	if len(s.retiredProviderOutbounds) > 0 {
		s.pruneRetiredLocked(time.Now())
	}
	if _, loaded := s.providerOutbounds[outbound]; loaded {
		if history == nil {
			delete(s.providerHistory, outbound)
		} else {
			s.providerHistory[outbound] = history
		}
	} else {
		if _, retired := s.retiredProviderOutbounds[outbound]; retired {
			return false
		}
		if history == nil {
			delete(s.delayHistory, outbound.Tag())
		} else {
			s.delayHistory[outbound.Tag()] = history
		}
	}
	s.notifyUpdated()
	return true
}

func (s *HistoryStorage) AddUpdateHook(hook *observable.Subscriber[struct{}]) {
	s.access.Lock()
	defer s.access.Unlock()
	s.updateHooks = append(s.updateHooks, hook)
}

func (s *HistoryStorage) NotifyUpdated() {
	s.access.RLock()
	defer s.access.RUnlock()
	s.notifyUpdated()
}

func (s *HistoryStorage) LoadURLTestHistory(tag string) *adapter.URLTestHistory {
	if s == nil {
		return nil
	}
	s.access.RLock()
	defer s.access.RUnlock()
	return s.delayHistory[tag]
}

func (s *HistoryStorage) DeleteURLTestHistory(tag string) {
	s.access.Lock()
	delete(s.delayHistory, tag)
	s.notifyUpdated()
	s.access.Unlock()
}

func (s *HistoryStorage) StoreURLTestHistory(tag string, history *adapter.URLTestHistory) {
	s.access.Lock()
	s.delayHistory[tag] = history
	s.notifyUpdated()
	s.access.Unlock()
}

func (s *HistoryStorage) UpdateURLTestHistory(stored map[string]*adapter.URLTestHistory, deleted []string) {
	s.access.Lock()
	defer s.access.Unlock()
	for _, tag := range deleted {
		delete(s.delayHistory, tag)
	}
	maps.Copy(s.delayHistory, stored)
}

func (s *HistoryStorage) UpdateURLTestHistoryForOutbounds(stored map[adapter.Outbound]*adapter.URLTestHistory, deleted []adapter.Outbound) map[adapter.Outbound]bool {
	if s == nil {
		return nil
	}
	s.access.Lock()
	defer s.access.Unlock()
	if len(s.retiredProviderOutbounds) > 0 {
		s.pruneRetiredLocked(time.Now())
	}
	for _, outbound := range deleted {
		if outbound == nil {
			continue
		}
		if _, loaded := s.providerOutbounds[outbound]; loaded {
			delete(s.providerHistory, outbound)
		} else if _, retired := s.retiredProviderOutbounds[outbound]; !retired {
			delete(s.delayHistory, outbound.Tag())
		}
	}
	storedOutbounds := make(map[adapter.Outbound]bool, len(stored))
	for outbound, history := range stored {
		if outbound == nil {
			continue
		}
		if _, loaded := s.providerOutbounds[outbound]; loaded {
			s.providerHistory[outbound] = history
			storedOutbounds[outbound] = true
		} else if _, retired := s.retiredProviderOutbounds[outbound]; !retired {
			s.delayHistory[outbound.Tag()] = history
			storedOutbounds[outbound] = true
		}
	}
	return storedOutbounds
}

func (s *HistoryStorage) notifyUpdated() {
	for _, updateHook := range s.updateHooks {
		updateHook.Emit(struct{}{})
	}
}

func (s *HistoryStorage) Close() error {
	s.access.Lock()
	s.updateHooks = nil
	s.access.Unlock()
	s.closeInflight()
	return nil
}

func URLTest(ctx context.Context, link string, detour N.Dialer) (uint16, error) {
	multiplexOutbound, isMultiplexOutbound := common.Cast[adapter.OutboundWithMultiplex](detour)
	if isMultiplexOutbound && multiplexOutbound.MultiplexEnabled() {
		warmContext := adapter.ContextWithKeepSession(ctx)
		warmContext = mux.ContextWithKeepSession(warmContext)
		warmContext = anytls.ContextWithKeepSession(warmContext)
		warmContext = contextWithQUICKeepSession(warmContext)
		warmContext = snell.ContextWithKeepSession(warmContext)
		_, err := urlTest(warmContext, link, detour)
		if err != nil {
			return 0, err
		}
	}
	return urlTest(ctx, link, detour)
}

func urlTest(ctx context.Context, link string, detour N.Dialer) (t uint16, err error) {
	if link == "" {
		link = "https://www.gstatic.com/generate_204"
	}
	linkURL, err := url.Parse(link)
	if err != nil {
		return
	}
	hostname := linkURL.Hostname()
	port := linkURL.Port()
	if port == "" {
		switch linkURL.Scheme {
		case "http":
			port = "80"
		case "https":
			port = "443"
		}
	}

	start := time.Now()
	instance, err := detour.DialContext(ctx, "tcp", M.ParseSocksaddrHostPortStr(hostname, port))
	if err != nil {
		return
	}
	defer instance.Close()
	if N.NeedHandshakeForWrite(instance) {
		start = time.Now()
	}
	req, err := http.NewRequest(http.MethodHead, link, nil)
	if err != nil {
		return
	}
	client := http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				return instance, nil
			},
			TLSClientConfig: &tls.Config{
				Time:    ntp.TimeFuncFromContext(ctx),
				RootCAs: adapter.RootPoolFromContext(ctx),
			},
		},
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
		Timeout: C.TCPTimeout,
	}
	defer client.CloseIdleConnections()
	resp, err := client.Do(req.WithContext(ctx))
	if err != nil {
		return
	}
	resp.Body.Close()
	t = uint16(time.Since(start) / time.Millisecond)
	return
}
