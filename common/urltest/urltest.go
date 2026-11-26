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
	results     map[adapter.Outbound]*outboundHistory
	sequence    atomic.Uint64
	updateHooks []*observable.Subscriber[struct{}]
	probeScheduler
}

type historyEntry struct {
	history       *adapter.URLTestHistory
	previousDelay uint16
	sequence      uint64
}

type outboundHistory struct {
	links          map[string]historyEntry
	failedSequence uint64
}

type HistoryKey struct {
	Outbound adapter.Outbound
	Link     string
}

type Result struct {
	History       *adapter.URLTestHistory
	PreviousDelay uint16
	Sequence      uint64
	Known         bool
}

func NewHistoryStorage() *HistoryStorage {
	return &HistoryStorage{
		results: make(map[adapter.Outbound]*outboundHistory),
	}
}

func (s *HistoryStorage) AddUpdateHook(hook *observable.Subscriber[struct{}]) {
	s.access.Lock()
	defer s.access.Unlock()
	s.updateHooks = append(s.updateHooks, hook)
}

func (s *HistoryStorage) NotifyUpdated() {
	if s == nil {
		return
	}
	s.access.RLock()
	defer s.access.RUnlock()
	for _, updateHook := range s.updateHooks {
		updateHook.Emit(struct{}{})
	}
}

func (s *HistoryStorage) BeginProbe() uint64 {
	return s.sequence.Add(1)
}

func (s *HistoryStorage) loadEntryLocked(outbound adapter.Outbound, link string) (historyEntry, bool) {
	outboundResults := s.results[outbound]
	if outboundResults == nil {
		return historyEntry{}, false
	}
	entry, found := outboundResults.links[link]
	if outboundResults.failedSequence > entry.sequence {
		return historyEntry{sequence: outboundResults.failedSequence}, true
	}
	return entry, found
}

func (s *HistoryStorage) loadLatestLocked(outbound adapter.Outbound) (historyEntry, bool) {
	outboundResults := s.results[outbound]
	if outboundResults == nil {
		return historyEntry{}, false
	}
	var (
		latest historyEntry
		found  bool
	)
	for _, entry := range outboundResults.links {
		if !found || entry.sequence > latest.sequence {
			latest = entry
			found = true
		}
	}
	if outboundResults.failedSequence > latest.sequence {
		return historyEntry{sequence: outboundResults.failedSequence}, true
	}
	return latest, found
}

func newResult(entry historyEntry, known bool) Result {
	result := Result{
		History:  entry.history,
		Sequence: entry.sequence,
		Known:    known,
	}
	if entry.history != nil {
		result.PreviousDelay = entry.previousDelay
	}
	return result
}

func (s *HistoryStorage) LoadResult(outbound adapter.Outbound, link string) Result {
	if s == nil {
		return Result{}
	}
	s.access.RLock()
	defer s.access.RUnlock()
	return newResult(s.loadEntryLocked(outbound, normalizeLink(link)))
}

func (s *HistoryStorage) LoadResults(keys []HistoryKey) []Result {
	results := make([]Result, len(keys))
	if s == nil {
		return results
	}
	s.access.RLock()
	defer s.access.RUnlock()
	for i, key := range keys {
		results[i] = newResult(s.loadEntryLocked(key.Outbound, normalizeLink(key.Link)))
	}
	return results
}

func (s *HistoryStorage) LoadLatest(outbound adapter.Outbound) *adapter.URLTestHistory {
	if s == nil {
		return nil
	}
	s.access.RLock()
	defer s.access.RUnlock()
	entry, _ := s.loadLatestLocked(outbound)
	return entry.history
}

func (s *HistoryStorage) HasResultAfter(outbound adapter.Outbound, link string, sequence uint64) bool {
	s.access.RLock()
	defer s.access.RUnlock()
	entry, _ := s.loadEntryLocked(outbound, normalizeLink(link))
	return entry.sequence > sequence
}

func (s *HistoryStorage) storeLocked(outbound adapter.Outbound, link string, sequence uint64, history *adapter.URLTestHistory) *adapter.URLTestHistory {
	outboundResults := s.results[outbound]
	if outboundResults == nil {
		outboundResults = &outboundHistory{links: make(map[string]historyEntry)}
		s.results[outbound] = outboundResults
	}
	current, _ := s.loadEntryLocked(outbound, link)
	entry := historyEntry{history: history, sequence: sequence}
	if history != nil {
		entry.previousDelay = history.Delay
		if current.history != nil {
			entry.previousDelay = current.history.Delay
		}
		outboundResults.failedSequence = 0
	}
	outboundResults.links[link] = entry
	return current.history
}

func (s *HistoryStorage) Store(outbound adapter.Outbound, link string, history *adapter.URLTestHistory) {
	s.access.Lock()
	s.storeLocked(outbound, normalizeLink(link), s.sequence.Add(1), history)
	s.access.Unlock()
	s.NotifyUpdated()
}

func (s *HistoryStorage) MarkConnectionFailure(outbound adapter.Outbound) bool {
	s.access.Lock()
	outboundResults := s.results[outbound]
	if outboundResults == nil {
		outboundResults = &outboundHistory{links: make(map[string]historyEntry)}
		s.results[outbound] = outboundResults
	}
	changed := len(outboundResults.links) == 0 && outboundResults.failedSequence == 0
	for link := range outboundResults.links {
		if entry, _ := s.loadEntryLocked(outbound, link); entry.history != nil {
			changed = true
		}
	}
	if changed {
		outboundResults.failedSequence = s.sequence.Add(1)
	}
	s.access.Unlock()
	if changed {
		s.NotifyUpdated()
	}
	return changed
}

func (s *HistoryStorage) Remove(outbound adapter.Outbound) {
	s.access.Lock()
	_, found := s.results[outbound]
	delete(s.results, outbound)
	calls := s.removeProbes(outbound)
	s.access.Unlock()
	for _, call := range calls {
		call.cancel(context.Canceled)
	}
	if found {
		s.NotifyUpdated()
	}
}

func (s *HistoryStorage) finishProbe(call *probeCall, outbound adapter.Outbound, link string, sequence uint64, delay uint16, err error, keepAvailable bool) (applied bool, previous *adapter.URLTestHistory, inconclusive bool) {
	s.access.Lock()
	defer s.access.Unlock()
	s.probeAccess.Lock()
	removed := call.removed
	s.probeAccess.Unlock()
	if removed {
		return false, nil, false
	}
	if outboundResults := s.results[outbound]; outboundResults != nil && sequence <= outboundResults.links[link].sequence {
		return false, nil, false
	}
	current, _ := s.loadEntryLocked(outbound, link)
	if err != nil && keepAvailable && current.history != nil {
		return false, nil, true
	}
	var history *adapter.URLTestHistory
	if err == nil {
		history = &adapter.URLTestHistory{Time: time.Now(), Delay: delay}
	}
	return true, s.storeLocked(outbound, link, sequence, history), false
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
