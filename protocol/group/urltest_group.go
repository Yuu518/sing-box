package group

import (
	"context"
	"maps"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/interrupt"
	"github.com/sagernet/sing-box/common/urltest"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing/common"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/x/list"
	"github.com/sagernet/sing/service"
	"github.com/sagernet/sing/service/pause"
)

type URLTestGroup struct {
	ctx                          context.Context
	outbound                     adapter.OutboundManager
	pause                        pause.Manager
	pauseCallback                *list.Element[pause.Callback]
	logger                       log.Logger
	membersAccess                sync.RWMutex
	tags                         []string
	outbounds                    []adapter.Outbound
	link                         string
	interval                     time.Duration
	tolerance                    uint16
	idleTimeout                  time.Duration
	history                      *urltest.HistoryStorage
	runningTest                  atomic.Pointer[urlTestBatch]
	selectedOutboundTCP          common.TypedValue[adapter.Outbound]
	selectedOutboundUDP          common.TypedValue[adapter.Outbound]
	connectionGroups             map[urlTestConnectionKey]*interrupt.Group
	interruptExternalConnections bool
	access                       sync.Mutex
	updateAccess                 sync.RWMutex
	connectionAccess             sync.Mutex
	ticker                       *time.Ticker
	close                        chan struct{}
	started                      atomic.Bool
	closed                       atomic.Bool
	lastActive                   common.TypedValue[time.Time]
	expectInitialCheck           atomic.Bool
	initialCheckOnce             sync.Once
	initialCheckDone             chan struct{}
	// self is the URLTest outbound that owns the group, excluded when waiting for
	// the initial checks of detour groups.
	self adapter.Outbound
	urlTestFailover
}

// URLTestGroupOptions configures a URLTestGroup. Zero values select the defaults.
type URLTestGroupOptions struct {
	Link                         string
	Interval                     time.Duration
	Tolerance                    uint16
	IdleTimeout                  time.Duration
	InterruptExternalConnections bool
	Fallback                     bool
	MaxDelay                     time.Duration
}

func NewURLTestGroup(ctx context.Context, outboundManager adapter.OutboundManager, logger log.Logger, tags []string, outbounds []adapter.Outbound, options URLTestGroupOptions) (*URLTestGroup, error) {
	interval := options.Interval
	if interval == 0 {
		interval = C.DefaultURLTestInterval
	}
	tolerance := options.Tolerance
	if tolerance == 0 {
		tolerance = 50
	}
	idleTimeout := options.IdleTimeout
	if idleTimeout == 0 {
		idleTimeout = C.DefaultURLTestIdleTimeout
	}
	if interval > idleTimeout {
		return nil, E.New("interval must be less or equal than idle_timeout")
	}
	if options.MaxDelay < 0 {
		return nil, E.New("max_delay must not be negative")
	}
	history := service.PtrFromContext[urltest.HistoryStorage](ctx)
	if history == nil {
		return nil, E.New("missing URL test history storage")
	}
	group := &URLTestGroup{
		ctx:                          ctx,
		outbound:                     outboundManager,
		logger:                       logger,
		tags:                         tags,
		outbounds:                    outbounds,
		link:                         options.Link,
		interval:                     interval,
		tolerance:                    tolerance,
		idleTimeout:                  idleTimeout,
		history:                      history,
		close:                        make(chan struct{}),
		initialCheckDone:             make(chan struct{}),
		pause:                        service.FromContext[pause.Manager](ctx),
		connectionGroups:             make(map[urlTestConnectionKey]*interrupt.Group),
		interruptExternalConnections: options.InterruptExternalConnections,
	}
	group.initFailover(options.Fallback, options.MaxDelay)
	return group, nil
}

func (g *URLTestGroup) PostStart() {
	g.access.Lock()
	defer g.access.Unlock()
	g.expectInitialCheck.Store(true)
	g.started.Store(true)
	g.lastActive.Store(time.Now())
	go g.CheckOutbounds(g.ctx, false)
}

func (g *URLTestGroup) Touch() {
	if !g.started.Load() {
		return
	}
	g.access.Lock()
	if g.closed.Load() {
		g.access.Unlock()
		return
	}
	if g.ticker != nil {
		g.lastActive.Store(time.Now())
		g.access.Unlock()
		// Selection and history changes re-evaluate the probe loop themselves, so a
		// connection only needs to do it when the loop stopped without such a change.
		if g.fallbackRecheck.Load() {
			g.onTouch()
		}
		return
	}
	needImmediateCheck := time.Since(g.lastActive.Load()) > g.interval
	g.lastActive.Store(time.Now())
	ticker := time.NewTicker(g.interval)
	g.ticker = ticker
	if g.pause != nil {
		g.pauseCallback = pause.RegisterTicker(g.pause, ticker, g.interval, nil)
	}
	go g.loopCheck(ticker, g.close, needImmediateCheck)
	g.access.Unlock()
	g.onTouch()
}

func (g *URLTestGroup) Close() error {
	g.access.Lock()
	defer g.access.Unlock()
	if g.closed.Swap(true) {
		return nil
	}
	g.stopTickerLocked()
	g.stopFallbackProbeLocked()
	close(g.close)
	g.markInitialCheckDone()
	return nil
}

func (g *URLTestGroup) stopTickerLocked() {
	if g.ticker == nil {
		return
	}
	g.ticker.Stop()
	g.ticker = nil
	if g.pause != nil && g.pauseCallback != nil {
		g.pause.UnregisterCallback(g.pauseCallback)
	}
	g.pauseCallback = nil
}

func (g *URLTestGroup) loopCheck(ticker *time.Ticker, closeChan <-chan struct{}, immediate bool) {
	if immediate {
		g.CheckOutbounds(g.ctx, false)
	}
	for {
		select {
		case <-closeChan:
			return
		case <-ticker.C:
		}
		if time.Since(g.lastActive.Load()) > g.idleTimeout {
			g.access.Lock()
			if g.ticker == ticker {
				g.stopTickerLocked()
			}
			g.stopFallbackProbeLocked()
			g.access.Unlock()
			return
		}
		g.CheckOutbounds(g.ctx, false)
	}
}

func (g *URLTestGroup) CheckOutbounds(ctx context.Context, force bool) {
	_, _ = g.urlTest(ctx, force)
}

func (g *URLTestGroup) URLTest(ctx context.Context) (map[string]uint16, error) {
	g.resetFallbackProbeStates()
	return g.urlTest(ctx, true)
}

func (g *URLTestGroup) urlTest(ctx context.Context, force bool) (map[string]uint16, error) {
	return g.runURLTest(ctx, force, false)
}

// runURLTest starts a test run, or waits for the running one. With fresh, it never
// returns the results of a run that was already running, which may have tested
// members that were replaced since.
func (g *URLTestGroup) runURLTest(ctx context.Context, force bool, fresh bool) (map[string]uint16, error) {
	for {
		g.access.Lock()
		running := g.runningTest.Load()
		if running == nil {
			break
		}
		g.access.Unlock()
		select {
		case <-running.done:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if !fresh && (running.force || !force) {
			return maps.Clone(running.result), nil
		}
		// A run that was not forced skipped outbounds tested within the
		// interval, so it cannot answer a forced test: run one after it.
	}
	defer g.markInitialCheckDone()
	b := newURLTestBatch(ctx, g.outbound, g.history, g.logger, g.urlTestFunc)
	b.self = g.self
	b.onLeafResult = g.handleBatchResult
	b.done = make(chan struct{})
	b.force = force
	b.collect(g.loadMembers(), g.link, g.interval, force)
	g.runningTest.Store(b)
	g.access.Unlock()
	result := b.test(g.link, force)
	g.performUpdateCheck()
	g.pruneRemovedOutbounds()
	g.history.NotifyUpdated()
	g.access.Lock()
	g.runningTest.Store(nil)
	close(b.done)
	g.access.Unlock()
	return maps.Clone(result), nil
}

// loadMembers returns the member outbounds. Read them only through it: the
// members may be replaced while the group runs.
func (g *URLTestGroup) loadMembers() []adapter.Outbound {
	g.membersAccess.RLock()
	defer g.membersAccess.RUnlock()
	return g.outbounds
}

func (g *URLTestGroup) isChecking() bool {
	return g.runningTest.Load() != nil
}
