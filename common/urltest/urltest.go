package urltest

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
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

type HistoryStorage struct {
	access      sync.RWMutex
	results     map[string]historyEntry
	retired     map[adapter.Outbound]time.Time
	sequence    atomic.Uint64
	updateHooks []*observable.Subscriber[struct{}]
	probeScheduler
}

type historyEntry struct {
	history       *adapter.URLTestHistory
	previousDelay uint16
	sequence      uint64
}

type Result struct {
	History       *adapter.URLTestHistory
	PreviousDelay uint16
	Sequence      uint64
	Known         bool
}

func NewHistoryStorage() *HistoryStorage {
	return &HistoryStorage{
		results: make(map[string]historyEntry),
	}
}

// retiredOutboundLifetime is how long the results of a retired outbound are
// still recognized and discarded: longer than any probe can run.
const retiredOutboundLifetime = 5 * time.Minute

// RetireOutbound marks an outbound instance as replaced or removed. Results of
// probes or connection failures of it that arrive later are discarded, so they
// cannot be stored for a new outbound that reuses its tag.
func (s *HistoryStorage) RetireOutbound(outbound adapter.Outbound) {
	if s == nil || outbound == nil {
		return
	}
	now := time.Now()
	s.access.Lock()
	defer s.access.Unlock()
	if s.retired == nil {
		s.retired = make(map[adapter.Outbound]time.Time)
	}
	for retired, at := range s.retired {
		if now.Sub(at) > retiredOutboundLifetime {
			delete(s.retired, retired)
		}
	}
	s.retired[outbound] = now
}

func (s *HistoryStorage) isRetiredLocked(outbound adapter.Outbound) bool {
	at, retired := s.retired[outbound]
	return retired && time.Since(at) <= retiredOutboundLifetime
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
	return s.results[tag].history
}

func (s *HistoryStorage) IsUnavailable(tag string) bool {
	s.access.RLock()
	defer s.access.RUnlock()
	entry, found := s.results[tag]
	return found && entry.history == nil
}

func (s *HistoryStorage) MarkUnavailableIfUnknown(tag string) {
	s.access.Lock()
	defer s.access.Unlock()
	if _, found := s.results[tag]; !found {
		s.results[tag] = historyEntry{sequence: s.sequence.Add(1)}
	}
}

// BeginProbe returns the sequence of a probe that starts now. A result stored
// later, by FinishProbe or the store methods, replaces only older results.
func (s *HistoryStorage) BeginProbe() uint64 {
	return s.sequence.Add(1)
}

func (s *HistoryStorage) HasResultAfter(tag string, sequence uint64) bool {
	s.access.RLock()
	defer s.access.RUnlock()
	return s.results[tag].sequence > sequence
}

func (s *HistoryStorage) LoadURLTestResults(tags []string) []Result {
	results := make([]Result, len(tags))
	if s == nil {
		return results
	}
	s.access.RLock()
	defer s.access.RUnlock()
	for i, tag := range tags {
		entry, known := s.results[tag]
		results[i] = Result{
			History:  entry.history,
			Sequence: entry.sequence,
			Known:    known,
		}
		if entry.history != nil {
			results[i].PreviousDelay = entry.previousDelay
		}
	}
	return results
}

func (s *HistoryStorage) MarkURLTestUnavailable(tag string) bool {
	s.access.Lock()
	defer s.access.Unlock()
	return s.markUnavailableLocked(tag)
}

// MarkOutboundUnavailable marks the outbound unavailable unless it is retired.
func (s *HistoryStorage) MarkOutboundUnavailable(outbound adapter.Outbound) bool {
	s.access.Lock()
	defer s.access.Unlock()
	if s.isRetiredLocked(outbound) {
		return false
	}
	return s.markUnavailableLocked(outbound.Tag())
}

func (s *HistoryStorage) markUnavailableLocked(tag string) bool {
	entry, found := s.results[tag]
	if found && entry.history == nil {
		return false
	}
	entry.history = nil
	entry.previousDelay = 0
	s.results[tag] = entry
	return true
}

func (s *HistoryStorage) DeleteUnavailableURLTestHistory(filter func(tag string) bool) {
	s.access.RLock()
	var tags []string
	for tag, entry := range s.results {
		if entry.history == nil {
			tags = append(tags, tag)
		}
	}
	s.access.RUnlock()
	tags = common.Filter(tags, filter)
	if len(tags) == 0 {
		return
	}
	s.access.Lock()
	defer s.access.Unlock()
	for _, tag := range tags {
		if entry, found := s.results[tag]; found && entry.history == nil {
			delete(s.results, tag)
		}
	}
}

func (s *HistoryStorage) storeResultLocked(tag string, sequence uint64, history *adapter.URLTestHistory) {
	entry := s.results[tag]
	switch {
	case history == nil:
		entry.previousDelay = 0
	case entry.history == nil:
		entry.previousDelay = history.Delay
	case entry.history != history:
		entry.previousDelay = entry.history.Delay
	}
	entry.history = history
	entry.sequence = sequence
	s.results[tag] = entry
}

// FinishProbe stores the result of a probe started with BeginProbe unless a newer
// result exists. It returns whether the result was applied and the history it replaced,
// which is nil if the outbound was not available before.
func (s *HistoryStorage) FinishProbe(tag string, sequence uint64, delay uint16, err error) (applied bool, previous *adapter.URLTestHistory) {
	s.access.Lock()
	defer s.access.Unlock()
	return s.finishProbeLocked(tag, sequence, delay, err)
}

// FinishOutboundProbe is FinishProbe for an outbound instance: the result is
// discarded if the outbound was retired.
func (s *HistoryStorage) FinishOutboundProbe(outbound adapter.Outbound, sequence uint64, delay uint16, err error) (applied bool, previous *adapter.URLTestHistory) {
	s.access.Lock()
	defer s.access.Unlock()
	if s.isRetiredLocked(outbound) {
		return false, nil
	}
	return s.finishProbeLocked(outbound.Tag(), sequence, delay, err)
}

func (s *HistoryStorage) finishProbeLocked(tag string, sequence uint64, delay uint16, err error) (applied bool, previous *adapter.URLTestHistory) {
	entry := s.results[tag]
	if sequence <= entry.sequence {
		return false, nil
	}
	previous = entry.history
	var history *adapter.URLTestHistory
	if err == nil {
		history = &adapter.URLTestHistory{Time: time.Now(), Delay: delay}
	}
	s.storeResultLocked(tag, sequence, history)
	return true, previous
}

func (s *HistoryStorage) DeleteURLTestHistory(tag string) {
	s.access.Lock()
	s.storeResultLocked(tag, s.sequence.Add(1), nil)
	s.notifyUpdated()
	s.access.Unlock()
}

func (s *HistoryStorage) StoreURLTestHistory(tag string, history *adapter.URLTestHistory) {
	s.access.Lock()
	s.storeResultLocked(tag, s.sequence.Add(1), history)
	s.notifyUpdated()
	s.access.Unlock()
}

func (s *HistoryStorage) UpdateURLTestHistory(stored map[string]*adapter.URLTestHistory, deleted []string) {
	s.access.Lock()
	defer s.access.Unlock()
	sequence := s.sequence.Add(1)
	for _, tag := range deleted {
		s.storeResultLocked(tag, sequence, nil)
	}
	for tag, history := range stored {
		s.storeResultLocked(tag, sequence, history)
	}
}

func (s *HistoryStorage) notifyUpdated() {
	for _, updateHook := range s.updateHooks {
		updateHook.Emit(struct{}{})
	}
}

func (s *HistoryStorage) Close() error {
	s.closeProbes()
	s.access.Lock()
	defer s.access.Unlock()
	s.updateHooks = nil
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
		link = defaultLink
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
