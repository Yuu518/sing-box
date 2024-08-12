package route

import (
	"context"
	"os"
	"runtime"
	"runtime/debug"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/expiringmap"
	"github.com/sagernet/sing-box/common/process"
	"github.com/sagernet/sing-box/common/sniff"
	"github.com/sagernet/sing-box/common/taskmonitor"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	R "github.com/sagernet/sing-box/route/rule"
	"github.com/sagernet/sing/common"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	"github.com/sagernet/sing/common/task"
	"github.com/sagernet/sing/contrab/freelru"
	"github.com/sagernet/sing/contrab/maphash"
	"github.com/sagernet/sing/service"
	"github.com/sagernet/sing/service/pause"
)

var _ adapter.Router = (*Router)(nil)

type Router struct {
	ctx                           context.Context
	logger                        log.ContextLogger
	inbound                       adapter.InboundManager
	outbound                      adapter.OutboundManager
	dns                           adapter.DNSRouter
	dnsTransport                  adapter.DNSTransportManager
	connection                    adapter.ConnectionManager
	network                       adapter.NetworkManager
	httpClientManager             adapter.HTTPClientManager
	rules                         []adapter.Rule
	staticFindProcessLevel        process.FindLevel
	ruleSetFindProcessLevel       atomic.Uint32
	ruleSetFindProcessLevelAccess sync.Mutex
	hasUpdatableRuleSet           bool
	needFindNeighbor              bool
	leaseFiles                    []string
	ruleSets                      []adapter.RuleSet
	ruleSetMap                    map[string]adapter.RuleSet
	ruleSetUpdater                *R.RuleSetUpdater
	processSearcher               process.Searcher
	processCache                  *freelru.Cache[processCacheKey, processCacheEntry]
	neighborResolver              adapter.NeighborResolver
	pauseManager                  pause.Manager
	trackers                      []adapter.ConnectionTracker
	platformInterface             adapter.PlatformInterface

	quicSniffCache      *expiringmap.Map[quicSniffCacheKey, quicSniffEntry]
	quicSniffGeneration atomic.Uint64
	quicSniffAccess     sync.Mutex
	quicSniffActive     map[quicSniffCacheKey]*quicSniffEntry
}

func NewRouter(ctx context.Context, logFactory log.Factory, options option.RouteOptions, dnsOptions option.DNSOptions) *Router {
	platformInterface := service.FromContext[adapter.PlatformInterface](ctx)
	var findProcessLevel process.FindLevel
	if options.FindProcess || hasRule(options.Rules, isProcessPathRule) || hasDNSRule(dnsOptions.Rules, isProcessPathDNSRule) {
		findProcessLevel = process.FindLevelPath
	} else if hasRule(options.Rules, isProcessOwnerRule) || hasDNSRule(dnsOptions.Rules, isProcessOwnerDNSRule) || C.IsAndroid && platformInterface != nil {
		findProcessLevel = process.FindLevelOwner
	}
	return &Router{
		ctx:                    ctx,
		logger:                 logFactory.NewLogger("router"),
		inbound:                service.FromContext[adapter.InboundManager](ctx),
		outbound:               service.FromContext[adapter.OutboundManager](ctx),
		dns:                    service.FromContext[adapter.DNSRouter](ctx),
		dnsTransport:           service.FromContext[adapter.DNSTransportManager](ctx),
		connection:             service.FromContext[adapter.ConnectionManager](ctx),
		network:                service.FromContext[adapter.NetworkManager](ctx),
		httpClientManager:      service.FromContext[adapter.HTTPClientManager](ctx),
		rules:                  make([]adapter.Rule, 0, len(options.Rules)),
		ruleSetMap:             make(map[string]adapter.RuleSet),
		staticFindProcessLevel: findProcessLevel,
		needFindNeighbor:       hasRule(options.Rules, isNeighborRule) || hasDNSRule(dnsOptions.Rules, isNeighborDNSRule) || hasLocalNeighborDNSServer(dnsOptions.Servers) || options.FindNeighbor,
		leaseFiles:             options.DHCPLeaseFiles,
		pauseManager:           service.FromContext[pause.Manager](ctx),
		platformInterface:      platformInterface,
	}
}

func (r *Router) Initialize(rules []option.Rule, ruleSets []option.RuleSet) error {
	for i, options := range rules {
		err := R.ValidateNoNestedRuleActions(options)
		if err != nil {
			return E.Cause(err, "parse rule[", i, "]")
		}
		rule, err := R.NewRule(r.ctx, r.logger, options, true)
		if err != nil {
			return E.Cause(err, "parse rule[", i, "]")
		}
		r.rules = append(r.rules, rule)
	}
	for i, options := range ruleSets {
		for _, tag := range options.Tag {
			if _, exists := r.ruleSetMap[tag]; exists {
				return E.New("duplicate rule-set tag: ", tag)
			}
			ruleSet, err := R.NewRuleSet(r.ctx, r.logger, tag, options)
			if err != nil {
				return E.Cause(err, "parse rule-set[", i, "]")
			}
			r.ruleSets = append(r.ruleSets, ruleSet)
			r.ruleSetMap[tag] = ruleSet
			if options.Type != C.RuleSetTypeInline {
				r.hasUpdatableRuleSet = true
			}
		}
	}
	return nil
}

func (r *Router) ValidateRuleActions() error {
	for i, rule := range r.rules {
		var outboundTag, serverTag string
		switch action := rule.Action().(type) {
		case *R.RuleActionRoute:
			outboundTag = action.Outbound
		case *R.RuleActionBypass:
			outboundTag = action.Outbound
		case *R.RuleActionResolve:
			serverTag = action.Server
		}
		if outboundTag != "" {
			if _, loaded := r.outbound.Outbound(outboundTag); !loaded {
				return E.New("rule[", i, "]: outbound not found: ", outboundTag)
			}
		}
		if serverTag != "" {
			if _, loaded := r.dnsTransport.Transport(serverTag); !loaded {
				return E.New("rule[", i, "]: DNS server not found: ", serverTag)
			}
		}
	}
	return nil
}

func (r *Router) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	monitor := taskmonitor.New(r.logger, C.StartTimeout)
	switch stage {
	case adapter.StartStateInitialize:
		r.quicSniffCache = expiringmap.NewWithLimit[quicSniffCacheKey, quicSniffEntry](quicSniffCacheTTL, quicSniffCacheMaxEntries)
		scope.Add(func() error {
			r.quicSniffCache.Close()
			return nil
		})
		for _, ruleSet := range r.ruleSets {
			scope.Add(ruleSet.Close)
		}
		if r.needFindNeighbor {
			if r.platformInterface != nil && r.platformInterface.UsePlatformNeighborResolver() {
				monitor.Start("initialize neighbor resolver")
				resolver := newPlatformNeighborResolver(r.logger, r.platformInterface)
				err := resolver.Start()
				monitor.Finish()
				if err != nil {
					r.logger.Error(E.Cause(err, "start neighbor resolver"))
				} else {
					r.neighborResolver = resolver
					scope.Add(resolver.Close)
				}
			} else {
				monitor.Start("initialize neighbor resolver")
				resolver, err := newNeighborResolver(r.logger, r.leaseFiles)
				monitor.Finish()
				if err != nil {
					if err != os.ErrInvalid {
						r.logger.Error(E.Cause(err, "create neighbor resolver"))
					}
				} else {
					err = resolver.Start()
					if err != nil {
						r.logger.Error(E.Cause(err, "start neighbor resolver"))
					} else {
						r.neighborResolver = resolver
						scope.Add(resolver.Close)
					}
				}
			}
		}
	case adapter.StartStateStart:
		var startContext *adapter.HTTPStartContext
		if len(r.ruleSets) > 0 {
			monitor.Start("initialize rule-set")
			startContext = adapter.NewHTTPStartContext()
			var ruleSetStartGroup task.Group
			for i, ruleSet := range r.ruleSets {
				ruleSetInPlace := ruleSet
				ruleSetStartGroup.Append0(func(ctx context.Context) error {
					err := ruleSetInPlace.StartContext(ctx, startContext)
					if err != nil {
						return E.Cause(err, "initialize rule-set[", i, "]")
					}
					return nil
				})
			}
			if C.IsIos {
				ruleSetStartGroup.Concurrency(1)
			} else {
				ruleSetStartGroup.Concurrency(5)
			}
			ruleSetStartGroup.FastFail()
			err := ruleSetStartGroup.Run(r.ctx)
			monitor.Finish()
			if err != nil {
				return err
			}
			if C.IsIos {
				debug.FreeOSMemory()
			}
		}
		if startContext != nil {
			startContext.Close()
		}
		r.ruleSetUpdater = R.NewRuleSetUpdater(r.ctx, r.logger, r.ruleSets)
		if r.ruleSetUpdater != nil {
			scope.Add(r.ruleSetUpdater.Close)
		}
		r.network.Initialize(r.ruleSets)
		for _, ruleSet := range r.ruleSets {
			ruleSet.RegisterCallback(func(adapter.RuleSet) {
				r.updateRuleSetFindProcessLevel()
			})
		}
		r.updateRuleSetFindProcessLevel()
		if r.NeedFindProcess() || r.hasUpdatableRuleSet {
			if r.platformInterface != nil && r.platformInterface.UsePlatformConnectionOwnerFinder() {
				r.processSearcher = newPlatformSearcher(r.platformInterface)
			} else {
				monitor.Start("initialize process searcher")
				searcher, err := process.NewSearcher(process.Config{
					Logger:         r.logger,
					PackageManager: r.network.PackageManager(),
				})
				monitor.Finish()
				if err != nil {
					if err != os.ErrInvalid {
						r.logger.Warn(E.Cause(err, "create process searcher"))
					}
				} else {
					r.processSearcher = searcher
				}
			}
		}
		if r.processSearcher != nil {
			scope.Add(r.processSearcher.Close)
			processCache := common.Must1(freelru.New[processCacheKey, processCacheEntry](256, maphash.NewHasher[processCacheKey]().Hash32, true))
			processCache.SetLifetime(200 * time.Millisecond)
			r.processCache = processCache
		}
		for i, rule := range r.rules {
			scope.Add(rule.Close)
			monitor.Start("initialize rule[", i, "]")
			err := rule.Start()
			monitor.Finish()
			if err != nil {
				return E.Cause(err, "initialize rule[", i, "]")
			}
		}
	case adapter.StartStatePostStart:
		if r.ruleSetUpdater != nil {
			r.ruleSetUpdater.Start()
		}
		return nil
	case adapter.StartStateStarted:
		for _, ruleSet := range r.ruleSets {
			ruleSet.Cleanup()
		}
		runtime.GC()
	}
	return nil
}

func (r *Router) RuleSets() []adapter.RuleSet {
	return r.ruleSets
}

func (r *Router) RuleSet(tag string) (adapter.RuleSet, bool) {
	ruleSet, loaded := r.ruleSetMap[tag]
	return ruleSet, loaded
}

func (r *Router) Rules() []adapter.Rule {
	return r.rules
}

func (r *Router) AppendTracker(tracker adapter.ConnectionTracker) {
	r.trackers = append(r.trackers, tracker)
}

func (r *Router) NeedFindProcess() bool {
	return r.findProcessLevel() != process.FindLevelNone
}

func (r *Router) findProcessLevel() process.FindLevel {
	return max(r.staticFindProcessLevel, process.FindLevel(r.ruleSetFindProcessLevel.Load()))
}

func (r *Router) updateRuleSetFindProcessLevel() {
	r.ruleSetFindProcessLevelAccess.Lock()
	defer r.ruleSetFindProcessLevelAccess.Unlock()
	level := process.FindLevelNone
	for _, ruleSet := range r.ruleSets {
		metadata := ruleSet.Metadata()
		if metadata.ContainsProcessPathRule {
			level = process.FindLevelPath
			break
		}
		if metadata.ContainsProcessOwnerRule {
			level = process.FindLevelOwner
		}
	}
	r.ruleSetFindProcessLevel.Store(uint32(level))
}

func (r *Router) NeedFindNeighbor() bool {
	return r.needFindNeighbor
}

func (r *Router) NeighborResolver() adapter.NeighborResolver {
	return r.neighborResolver
}

func (r *Router) ResetNetwork() {
	r.httpClientManager.ResetNetwork()
	r.dns.ResetNetwork()
	if r.processCache != nil {
		r.processCache.Purge()
	}
	if r.processSearcher != nil {
		r.processSearcher.ResetCache()
	}
	if r.quicSniffCache != nil {
		r.quicSniffAccess.Lock()
		r.quicSniffGeneration.Add(1)
		r.quicSniffCache.Clear()
		r.quicSniffActive = nil
		r.quicSniffAccess.Unlock()
	}
}

const (
	quicSniffCacheTTL        = 5 * time.Minute
	quicSniffCacheMaxEntries = 4096
)

type quicSniffCacheKey struct {
	inbound     string
	user        string
	source      M.Socksaddr
	destination M.Socksaddr
}

type quicSniffEntry struct {
	domain     string
	client     string
	generation uint64
}

func newQUICSniffCacheKey(metadata *adapter.InboundContext, destination M.Socksaddr) quicSniffCacheKey {
	return quicSniffCacheKey{
		inbound:     metadata.Inbound,
		user:        metadata.User,
		source:      metadata.Source.Unwrap(),
		destination: destination.Unwrap(),
	}
}

func (k quicSniffCacheKey) valid() bool {
	return k.source.IsValid() && k.source.Port != 0 && !k.source.Addr.IsUnspecified() &&
		k.destination.IsValid() && k.destination.Port != 0 && !k.destination.Addr.IsUnspecified()
}

func (r *Router) recordQUICSniff(metadata *adapter.InboundContext) {
	if metadata.Protocol != C.ProtocolQUIC || r.quicSniffCache == nil {
		return
	}
	key := newQUICSniffCacheKey(metadata, metadata.Destination)
	if !key.valid() {
		return
	}
	r.quicSniffAccess.Lock()
	defer r.quicSniffAccess.Unlock()
	if metadata.SniffGeneration != r.quicSniffGeneration.Load() {
		return
	}
	delete(r.quicSniffActive, key)
	if metadata.SniffError != nil {
		r.quicSniffCache.Delete(key)
		return
	}
	entry := quicSniffEntry{
		domain:     metadata.Domain,
		client:     metadata.Client,
		generation: metadata.SniffGeneration,
	}
	if r.quicSniffCache.Store(key, entry) {
		metadata.SniffDestination = metadata.Destination
		metadata.SniffDomain = entry.domain
	}
}

func (r *Router) restoreQUICSniff(ctx context.Context, metadata *adapter.InboundContext, snifferNames []string, packet []byte) bool {
	if len(snifferNames) > 0 && !slices.Contains(snifferNames, C.ProtocolQUIC) {
		return false
	}
	if r.quicSniffCache == nil || !sniff.IsQUICShortHeader(packet) {
		return false
	}
	key := newQUICSniffCacheKey(metadata, metadata.Destination)
	if !key.valid() || metadata.SniffGeneration != r.quicSniffGeneration.Load() {
		return false
	}
	if len(snifferNames) > 0 {
		var probe adapter.InboundContext
		if !slices.Contains(snifferNames, C.ProtocolDNS) && sniff.DomainNameQuery(ctx, &probe, packet) == nil ||
			!slices.Contains(snifferNames, C.ProtocolTailscaleDisco) && sniff.TailscaleDisco(ctx, &probe, packet) == nil ||
			!slices.Contains(snifferNames, C.ProtocolBitTorrent) && sniff.UTP(ctx, &probe, packet) == nil ||
			!slices.Contains(snifferNames, C.ProtocolNTP) && sniff.NTP(ctx, &probe, packet) == nil {
			return false
		}
	}
	entry, loaded := r.quicSniffCache.LoadAndRefresh(key)
	if !loaded || entry.generation != metadata.SniffGeneration {
		return false
	}
	metadata.Protocol = C.ProtocolQUIC
	if entry.domain != "" {
		metadata.Domain = entry.domain
	}
	metadata.Client = entry.client
	metadata.SniffDestination = metadata.Destination
	metadata.SniffDomain = entry.domain
	if entry.domain != "" && entry.client != "" {
		r.logger.DebugContext(ctx, "restored QUIC sniff from cache: domain: ", entry.domain, ", client: ", entry.client)
	} else if entry.domain != "" {
		r.logger.DebugContext(ctx, "restored QUIC sniff from cache: domain: ", entry.domain)
	} else if entry.client != "" {
		r.logger.DebugContext(ctx, "restored QUIC sniff from cache: client: ", entry.client)
	} else {
		r.logger.DebugContext(ctx, "restored QUIC sniff from cache")
	}
	return true
}

func (r *Router) refreshQUICSniff(key quicSniffCacheKey, entry *quicSniffEntry) {
	r.quicSniffAccess.Lock()
	defer r.quicSniffAccess.Unlock()
	if entry == nil || r.quicSniffActive[key] != entry {
		return
	}
	delete(r.quicSniffActive, key)
	r.quicSniffCache.StoreIf(key, *entry, func(current quicSniffEntry, loaded bool) bool {
		return !loaded || current == *entry
	})
}
