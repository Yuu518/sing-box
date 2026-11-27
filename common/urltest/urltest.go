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

const retiredProviderOutboundTTL = 5 * time.Minute

// HistoryStorage keeps URL test results by outbound tag. Provider outbounds share
// tags across updates, so the storage also tracks which instance owns a provider
// tag: results of a replaced or removed instance are ignored, and a replacement
// starts without the previous instance's result.
type HistoryStorage struct {
	access                   sync.RWMutex
	results                  map[string]*tagHistory
	resetSequence            map[string]uint64
	providerOutbounds        map[string]adapter.Outbound
	retiredProviderOutbounds map[adapter.Outbound]time.Time
	sequence                 atomic.Uint64
	updateHooks              []*observable.Subscriber[struct{}]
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
		results:                  make(map[string]*tagHistory),
		resetSequence:            make(map[string]uint64),
		providerOutbounds:        make(map[string]adapter.Outbound),
		retiredProviderOutbounds: make(map[adapter.Outbound]time.Time),
	}
}

// AddProviderOutbound registers outbound as the owner of its tag. A previous owner
// of the tag is retired and its result discarded.
func (s *HistoryStorage) AddProviderOutbound(outbound adapter.Outbound) {
	if s == nil || outbound == nil {
		return
	}
	s.access.Lock()
	defer s.access.Unlock()
	tag := outbound.Tag()
	previous, loaded := s.providerOutbounds[tag]
	if loaded && previous == outbound {
		return
	}
	now := time.Now()
	s.pruneRetiredLocked(now)
	if loaded {
		s.retiredProviderOutbounds[previous] = now
	}
	delete(s.retiredProviderOutbounds, outbound)
	s.providerOutbounds[tag] = outbound
	if s.resetLocked(tag) {
		s.notifyUpdated()
	}
}

// RemoveProviderOutbound retires outbound and discards its result if it still owns
// its tag.
func (s *HistoryStorage) RemoveProviderOutbound(outbound adapter.Outbound) {
	if s == nil || outbound == nil {
		return
	}
	s.access.Lock()
	defer s.access.Unlock()
	tag := outbound.Tag()
	if s.providerOutbounds[tag] != outbound {
		return
	}
	delete(s.providerOutbounds, tag)
	now := time.Now()
	s.pruneRetiredLocked(now)
	s.retiredProviderOutbounds[outbound] = now
	s.resetLocked(tag)
	s.notifyUpdated()
}

func (s *HistoryStorage) pruneRetiredLocked(now time.Time) {
	for retired, removedAt := range s.retiredProviderOutbounds {
		if now.Sub(removedAt) > retiredProviderOutboundTTL {
			delete(s.retiredProviderOutbounds, retired)
		}
	}
}

// resetLocked forgets the result of tag and rejects probes that started before.
func (s *HistoryStorage) resetLocked(tag string) bool {
	_, found := s.results[tag]
	delete(s.results, tag)
	s.resetSequence[tag] = s.sequence.Add(1)
	return found
}

// outboundTagLocked returns the tag that stores the result of outbound, or false if
// outbound is a retired or replaced provider outbound.
func (s *HistoryStorage) outboundTagLocked(outbound adapter.Outbound) (string, bool) {
	if outbound == nil {
		return "", false
	}
	if _, retired := s.retiredProviderOutbounds[outbound]; retired {
		return "", false
	}
	tag := outbound.Tag()
	if owner, loaded := s.providerOutbounds[tag]; loaded && owner != outbound {
		return "", false
	}
	return tag, true
}

// IsStale reports whether outbound is a retired or replaced provider outbound, whose
// results are ignored.
func (s *HistoryStorage) IsStale(outbound adapter.Outbound) bool {
	if s == nil || outbound == nil {
		return false
	}
	s.access.RLock()
	defer s.access.RUnlock()
	_, ok := s.outboundTagLocked(outbound)
	return !ok
}

func (s *HistoryStorage) LoadURLTestHistoryForOutbound(outbound adapter.Outbound) *adapter.URLTestHistory {
	if s == nil || outbound == nil {
		return nil
	}
	s.access.RLock()
	defer s.access.RUnlock()
	tag, ok := s.outboundTagLocked(outbound)
	if !ok {
		return nil
	}
	entry, _ := s.loadLatestLocked(tag)
	return entry.history
}

// StoreURLTestHistoryForOutbound stores the result of outbound, where nil marks it
// unavailable. It returns false if outbound is a retired or replaced provider outbound.
func (s *HistoryStorage) StoreURLTestHistoryForOutbound(outbound adapter.Outbound, history *adapter.URLTestHistory) bool {
	if s == nil || outbound == nil {
		return false
	}
	s.access.Lock()
	defer s.access.Unlock()
	tag, ok := s.outboundTagLocked(outbound)
	if !ok {
		return false
	}
	s.storeResultLocked(tag, defaultLink, s.sequence.Add(1), history)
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

// MarkOutboundUnavailable marks outbound unavailable unless it is a retired or
// replaced provider outbound.
func (s *HistoryStorage) MarkOutboundUnavailable(outbound adapter.Outbound) bool {
	s.access.Lock()
	defer s.access.Unlock()
	tag, ok := s.outboundTagLocked(outbound)
	if !ok {
		return false
	}
	return s.markUnavailableLocked(tag)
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
	delete(s.resetSequence, tag)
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

// FinishOutboundProbe is FinishProbe for the result of outbound, which is ignored if
// outbound is a retired or replaced provider outbound.
func (s *HistoryStorage) FinishOutboundProbe(outbound adapter.Outbound, link string, sequence uint64, delay uint16, err error, keepAvailable bool) (applied bool, previous *adapter.URLTestHistory, inconclusive bool) {
	s.access.Lock()
	defer s.access.Unlock()
	tag, ok := s.outboundTagLocked(outbound)
	if !ok {
		return false, nil, false
	}
	return s.finishProbeLocked(tag, normalizeLink(link), sequence, delay, err, keepAvailable)
}

func (s *HistoryStorage) finishProbeLocked(tag string, link string, sequence uint64, delay uint16, err error, keepAvailable bool) (applied bool, previous *adapter.URLTestHistory, inconclusive bool) {
	entry, _ := s.loadEntryLocked(tag, link)
	if sequence <= entry.sequence || sequence <= s.resetSequence[tag] {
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
	s.updateHooks = nil
	s.access.Unlock()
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
