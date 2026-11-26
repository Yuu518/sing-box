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
	results     map[string]*tagHistory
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

type tagHistory struct {
	links       map[string]historyEntry
	unavailable bool
}

type HistoryKey struct {
	Tag  string
	Link string
}

type Result struct {
	History       *adapter.URLTestHistory
	PreviousDelay uint16
	Sequence      uint64
	Known         bool
}

func NewHistoryStorage() *HistoryStorage {
	return &HistoryStorage{
		results: make(map[string]*tagHistory),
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

func (s *HistoryStorage) loadEntryLocked(tag string, link string) (historyEntry, bool) {
	tagResults := s.results[tag]
	if tagResults == nil {
		return historyEntry{}, false
	}
	if entry, found := tagResults.links[link]; found {
		return entry, true
	}
	return historyEntry{}, tagResults.unavailable
}

func (s *HistoryStorage) loadLatestLocked(tag string) (historyEntry, bool) {
	tagResults := s.results[tag]
	if tagResults == nil {
		return historyEntry{}, false
	}
	var (
		latest historyEntry
		found  bool
	)
	for _, entry := range tagResults.links {
		if !found || entry.sequence > latest.sequence {
			latest = entry
			found = true
		}
	}
	if found {
		return latest, true
	}
	return historyEntry{}, tagResults.unavailable
}

func (s *HistoryStorage) tagHistoryLocked(tag string) *tagHistory {
	tagResults := s.results[tag]
	if tagResults == nil {
		tagResults = &tagHistory{links: make(map[string]historyEntry)}
		s.results[tag] = tagResults
	}
	return tagResults
}

func (s *HistoryStorage) LoadURLTestHistory(tag string) *adapter.URLTestHistory {
	if s == nil {
		return nil
	}
	s.access.RLock()
	defer s.access.RUnlock()
	entry, _ := s.loadLatestLocked(tag)
	return entry.history
}

func (s *HistoryStorage) LoadLinkHistory(tag string, link string) *adapter.URLTestHistory {
	if s == nil {
		return nil
	}
	s.access.RLock()
	defer s.access.RUnlock()
	entry, _ := s.loadEntryLocked(tag, normalizeLink(link))
	return entry.history
}

func (s *HistoryStorage) IsUnavailable(tag string) bool {
	s.access.RLock()
	defer s.access.RUnlock()
	entry, found := s.loadLatestLocked(tag)
	return found && entry.history == nil
}

func (s *HistoryStorage) IsLinkUnavailable(tag string, link string) bool {
	s.access.RLock()
	defer s.access.RUnlock()
	entry, found := s.loadEntryLocked(tag, normalizeLink(link))
	return found && entry.history == nil
}

func (s *HistoryStorage) MarkUnavailableIfUnknown(tag string, link string) {
	link = normalizeLink(link)
	s.access.Lock()
	defer s.access.Unlock()
	if _, found := s.loadEntryLocked(tag, link); !found {
		s.tagHistoryLocked(tag).links[link] = historyEntry{sequence: s.sequence.Add(1)}
	}
}

// BeginProbe returns the sequence of a probe that starts now. A result stored
// later, by FinishProbe or the store methods, replaces only older results.
func (s *HistoryStorage) BeginProbe() uint64 {
	return s.sequence.Add(1)
}

func (s *HistoryStorage) HasResultAfter(tag string, link string, sequence uint64) bool {
	s.access.RLock()
	defer s.access.RUnlock()
	entry, _ := s.loadEntryLocked(tag, normalizeLink(link))
	return entry.sequence > sequence
}

func (s *HistoryStorage) LoadURLTestResults(tags []string) []Result {
	results := make([]Result, len(tags))
	if s == nil {
		return results
	}
	s.access.RLock()
	defer s.access.RUnlock()
	for i, tag := range tags {
		results[i] = newResult(s.loadLatestLocked(tag))
	}
	return results
}

func (s *HistoryStorage) LoadLinkResults(keys []HistoryKey) []Result {
	results := make([]Result, len(keys))
	if s == nil {
		return results
	}
	s.access.RLock()
	defer s.access.RUnlock()
	for i, key := range keys {
		results[i] = newResult(s.loadEntryLocked(key.Tag, normalizeLink(key.Link)))
	}
	return results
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
	tagResults := s.tagHistoryLocked(tag)
	changed := len(tagResults.links) == 0 && !tagResults.unavailable
	for link, entry := range tagResults.links {
		if entry.history == nil {
			continue
		}
		entry.history = nil
		entry.previousDelay = 0
		tagResults.links[link] = entry
		changed = true
	}
	tagResults.unavailable = true
	return changed
}

func (s *HistoryStorage) DeleteUnavailableURLTestHistory(filter func(tag string) bool) {
	s.access.RLock()
	var tags []string
	for tag, tagResults := range s.results {
		if tagResults.hasUnavailable() {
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
		tagResults := s.results[tag]
		if tagResults == nil {
			continue
		}
		tagResults.unavailable = false
		for link, entry := range tagResults.links {
			if entry.history == nil {
				delete(tagResults.links, link)
			}
		}
		if len(tagResults.links) == 0 {
			delete(s.results, tag)
		}
	}
}

func (h *tagHistory) hasUnavailable() bool {
	if h.unavailable {
		return true
	}
	for _, entry := range h.links {
		if entry.history == nil {
			return true
		}
	}
	return false
}

func (s *HistoryStorage) storeResultLocked(tag string, link string, sequence uint64, history *adapter.URLTestHistory) {
	tagResults := s.tagHistoryLocked(tag)
	if history != nil {
		tagResults.unavailable = false
	}
	entry := tagResults.links[link]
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
	tagResults.links[link] = entry
}

// FinishProbe stores the result of a probe started with BeginProbe unless a newer
// result exists. It returns whether the result was applied and the history it replaced,
// which is nil if the outbound was not available before.
func (s *HistoryStorage) FinishProbe(tag string, sequence uint64, delay uint16, err error) (applied bool, previous *adapter.URLTestHistory) {
	s.access.Lock()
	defer s.access.Unlock()
	applied, previous, _ = s.finishProbeLocked(tag, defaultLink, sequence, delay, err, false)
	return
}

// FinishOutboundProbe is FinishProbe for an outbound instance: the result is
// discarded if the outbound was retired.
func (s *HistoryStorage) FinishOutboundProbe(outbound adapter.Outbound, link string, sequence uint64, delay uint16, err error, keepAvailable bool) (applied bool, previous *adapter.URLTestHistory, inconclusive bool) {
	s.access.Lock()
	defer s.access.Unlock()
	if s.isRetiredLocked(outbound) {
		return false, nil, false
	}
	return s.finishProbeLocked(outbound.Tag(), normalizeLink(link), sequence, delay, err, keepAvailable)
}

func (s *HistoryStorage) finishProbeLocked(tag string, link string, sequence uint64, delay uint16, err error, keepAvailable bool) (applied bool, previous *adapter.URLTestHistory, inconclusive bool) {
	entry, _ := s.loadEntryLocked(tag, link)
	if sequence <= entry.sequence {
		return false, nil, false
	}
	if err != nil && keepAvailable && entry.history != nil {
		return false, nil, true
	}
	previous = entry.history
	var history *adapter.URLTestHistory
	if err == nil {
		history = &adapter.URLTestHistory{Time: time.Now(), Delay: delay}
	}
	s.storeResultLocked(tag, link, sequence, history)
	return true, previous, false
}

func (s *HistoryStorage) DeleteURLTestHistory(tag string) {
	s.access.Lock()
	s.storeResultLocked(tag, defaultLink, s.sequence.Add(1), nil)
	s.notifyUpdated()
	s.access.Unlock()
}

func (s *HistoryStorage) StoreURLTestHistory(tag string, history *adapter.URLTestHistory) {
	s.access.Lock()
	s.storeResultLocked(tag, defaultLink, s.sequence.Add(1), history)
	s.notifyUpdated()
	s.access.Unlock()
}

func (s *HistoryStorage) StoreLinkHistory(tag string, link string, history *adapter.URLTestHistory) {
	s.access.Lock()
	s.storeResultLocked(tag, normalizeLink(link), s.sequence.Add(1), history)
	s.notifyUpdated()
	s.access.Unlock()
}

func (s *HistoryStorage) UpdateURLTestHistory(stored map[string]*adapter.URLTestHistory, deleted []string) {
	s.access.Lock()
	defer s.access.Unlock()
	sequence := s.sequence.Add(1)
	for _, tag := range deleted {
		s.storeResultLocked(tag, defaultLink, sequence, nil)
	}
	for tag, history := range stored {
		s.storeResultLocked(tag, defaultLink, sequence, history)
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
