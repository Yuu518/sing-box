package group

import (
	"context"
	"sync"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/interrupt"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing/common"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/observable"
)

type URLTestGroup struct {
	*groupTester
	tolerance                    uint16
	selectedOutboundTCP          common.TypedValue[adapter.Outbound]
	selectedOutboundUDP          common.TypedValue[adapter.Outbound]
	connectionGroups             map[urlTestConnectionKey]*interrupt.Group
	interruptExternalConnections bool
	updateAccess                 sync.RWMutex
	connectionAccess             sync.Mutex
	subscriber                   *observable.Subscriber[struct{}]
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

func NewURLTestGroup(ctx context.Context, outboundManager adapter.OutboundManager, logger log.Logger, outbounds []adapter.Outbound, options URLTestGroupOptions) (*URLTestGroup, error) {
	if options.MaxDelay < 0 {
		return nil, E.New("max_delay must not be negative")
	}
	tester, err := newGroupTester(ctx, outboundManager, logger, outbounds, options.Link, options.Interval, options.IdleTimeout)
	if err != nil {
		return nil, err
	}
	tolerance := options.Tolerance
	if tolerance == 0 {
		tolerance = 50
	}
	group := &URLTestGroup{
		groupTester:                  tester,
		tolerance:                    tolerance,
		connectionGroups:             make(map[urlTestConnectionKey]*interrupt.Group),
		interruptExternalConnections: options.InterruptExternalConnections,
	}
	group.initFailover(options.Fallback, options.MaxDelay)
	tester.onResult = group.refresh
	tester.onTested = group.finishCheck
	tester.onTick = group.probeRecoveryTargets
	tester.onMembersChanged = func() { group.performUpdateCheck() }
	return group, nil
}

func (g *URLTestGroup) PostStart() {
	g.startUpdates()
	g.groupTester.PostStart()
}

func (g *URLTestGroup) startUpdates() {
	g.subscriber = observable.NewSubscriber[struct{}](1)
	g.history.AddUpdateHook(g.subscriber)
	go g.loopUpdate(g.subscriber)
}

func (g *URLTestGroup) Close() error {
	if g.subscriber != nil {
		g.subscriber.Close()
	}
	return g.groupTester.Close()
}

func (g *URLTestGroup) loopUpdate(subscriber *observable.Subscriber[struct{}]) {
	subscription, done := subscriber.Subscription()
	for {
		select {
		case <-subscription:
		case <-done:
			return
		}
		g.refresh(g.runningTest.Load())
	}
}

func (g *URLTestGroup) URLTest(ctx context.Context) (map[string]uint16, error) {
	g.resetFallbackProbeStates()
	return g.groupTester.URLTest(ctx)
}

func (g *URLTestGroup) refresh(batch *urlTestBatch) {
	if g.closed.Load() {
		return
	}
	if batch != nil && !g.midBatchUpdateNeeded(batch) {
		return
	}
	g.update(batch)
}

func (g *URLTestGroup) finishCheck() {
	g.performUpdateCheck()
	g.pruneFailoverStates()
}

func (g *URLTestGroup) performUpdateCheck() bool {
	return g.update(nil)
}

func (g *URLTestGroup) update(batch *urlTestBatch) bool {
	changed, needsCheck := g.updateSelection(batch)
	if changed {
		g.history.NotifyUpdated()
	}
	if needsCheck {
		g.triggerFailureBackgroundCheck()
	}
	if g.fallback {
		g.wakeWithin(g.fallbackProbeInterval)
	}
	return changed
}
