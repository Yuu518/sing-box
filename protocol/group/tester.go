package group

import (
	"context"
	"maps"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/urltest"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing/common"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/x/list"
	"github.com/sagernet/sing/service"
	"github.com/sagernet/sing/service/pause"
)

type groupTester struct {
	ctx                context.Context
	outbound           adapter.OutboundManager
	logger             log.Logger
	history            *urltest.HistoryStorage
	pause              pause.Manager
	self               adapter.Outbound
	link               string
	interval           time.Duration
	idleTimeout        time.Duration
	timeout            time.Duration
	testFunc           urltest.TestFunc
	membersAccess      sync.RWMutex
	outbounds          []adapter.Outbound
	access             sync.Mutex
	timer              *time.Timer
	wakeAt             time.Time
	nextCheck          time.Time
	pauseCallback      *list.Element[pause.Callback]
	resumed            atomic.Bool
	runningTest        atomic.Pointer[urlTestBatch]
	refreshPending     atomic.Bool
	started            atomic.Bool
	closed             atomic.Bool
	close              chan struct{}
	lastActive         common.TypedValue[time.Time]
	expectInitialCheck atomic.Bool
	initialCheckOnce   sync.Once
	initialCheckDone   chan struct{}
	onResult           func(batch *urlTestBatch)
	onTested           func()
	onTick             func() time.Duration
	onMembersChanged   func()
}

func newGroupTester(ctx context.Context, outboundManager adapter.OutboundManager, logger log.Logger, outbounds []adapter.Outbound, link string, interval time.Duration, idleTimeout time.Duration) (*groupTester, error) {
	if interval == 0 {
		interval = C.DefaultURLTestInterval
	}
	if idleTimeout == 0 {
		idleTimeout = C.DefaultURLTestIdleTimeout
	}
	if interval > idleTimeout {
		return nil, E.New("interval must be less or equal than idle_timeout")
	}
	history := service.PtrFromContext[urltest.HistoryStorage](ctx)
	if history == nil {
		return nil, E.New("missing URL test history storage")
	}
	return &groupTester{
		ctx:              ctx,
		outbound:         outboundManager,
		logger:           logger,
		history:          history,
		pause:            service.FromContext[pause.Manager](ctx),
		link:             link,
		interval:         interval,
		idleTimeout:      idleTimeout,
		timeout:          C.TCPTimeout,
		testFunc:         urltest.URLTest,
		outbounds:        outbounds,
		close:            make(chan struct{}),
		initialCheckDone: make(chan struct{}),
	}, nil
}

func (t *groupTester) PostStart() {
	t.access.Lock()
	defer t.access.Unlock()
	t.expectInitialCheck.Store(true)
	t.started.Store(true)
	t.lastActive.Store(time.Now())
	go t.CheckOutbounds(t.ctx, false)
}

func (t *groupTester) prepareInitialCheck() {
	t.expectInitialCheck.Store(true)
}

func (t *groupTester) markInitialCheckDone() {
	t.initialCheckOnce.Do(func() {
		close(t.initialCheckDone)
	})
}

func (t *groupTester) isInitialCheckPending() bool {
	if !t.expectInitialCheck.Load() || t.closed.Load() {
		return false
	}
	select {
	case <-t.initialCheckDone:
		return false
	default:
		return true
	}
}

func (t *groupTester) waitInitialCheck(ctx context.Context) error {
	if !t.expectInitialCheck.Load() || t.closed.Load() {
		return nil
	}
	select {
	case <-t.initialCheckDone:
		return nil
	case <-t.close:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (t *groupTester) ReplaceMembers(outbounds []adapter.Outbound) {
	t.membersAccess.Lock()
	t.outbounds = outbounds
	t.membersAccess.Unlock()
	if t.onMembersChanged != nil {
		t.onMembersChanged()
	}
	if !t.started.Load() || t.closed.Load() || time.Since(t.lastActive.Load()) > t.idleTimeout {
		return
	}
	if t.refreshPending.Swap(true) {
		return
	}
	go func() {
		_, _ = t.runTest(t.ctx, false, true)
	}()
}

func (t *groupTester) Touch() {
	if !t.started.Load() {
		return
	}
	now := time.Now()
	t.access.Lock()
	defer t.access.Unlock()
	if t.closed.Load() {
		return
	}
	lastActive := t.lastActive.Load()
	t.lastActive.Store(now)
	if t.timer != nil {
		return
	}
	t.nextCheck = now.Add(t.interval)
	if now.Sub(lastActive) > t.interval {
		t.nextCheck = now
	}
	timer := time.NewTimer(0)
	t.timer = timer
	t.wakeAt = now
	t.resumed.Store(false)
	if t.pause != nil {
		if t.pause.IsPaused() {
			timer.Stop()
		}
		t.pauseCallback = t.pause.RegisterCallback(func(event int) {
			switch event {
			case pause.EventDevicePaused, pause.EventNetworkPause:
				timer.Stop()
			case pause.EventDeviceWake, pause.EventNetworkWake:
				t.resumed.Store(true)
				timer.Reset(0)
			}
		})
	}
	go t.loop(timer, t.close)
}

func (t *groupTester) wakeWithin(wait time.Duration) {
	t.access.Lock()
	defer t.access.Unlock()
	if t.timer == nil || t.closed.Load() {
		return
	}
	wakeAt := time.Now().Add(wait)
	if !t.wakeAt.After(wakeAt) {
		return
	}
	if t.pause != nil && t.pause.IsPaused() {
		return
	}
	t.timer.Reset(wait)
	t.wakeAt = wakeAt
}

func (t *groupTester) Close() error {
	t.access.Lock()
	defer t.access.Unlock()
	if t.closed.Swap(true) {
		return nil
	}
	t.stopLoopLocked()
	close(t.close)
	t.markInitialCheckDone()
	return nil
}

func (t *groupTester) stopLoopLocked() {
	if t.timer == nil {
		return
	}
	t.timer.Stop()
	t.timer = nil
	if t.pause != nil && t.pauseCallback != nil {
		t.pause.UnregisterCallback(t.pauseCallback)
	}
	t.pauseCallback = nil
}

func (t *groupTester) loop(timer *time.Timer, closeChan <-chan struct{}) {
	for {
		select {
		case <-closeChan:
			return
		case <-timer.C:
		}
		if t.pause != nil && t.pause.IsPaused() {
			continue
		}
		now := time.Now()
		t.access.Lock()
		if t.timer != timer {
			t.access.Unlock()
			return
		}
		if now.Sub(t.lastActive.Load()) > t.idleTimeout {
			t.stopLoopLocked()
			t.access.Unlock()
			return
		}
		if t.resumed.Swap(false) && t.nextCheck.Before(now.Add(t.interval)) {
			t.nextCheck = now.Add(t.interval)
		}
		check := !now.Before(t.nextCheck)
		if check {
			t.nextCheck = now.Add(t.interval)
		}
		wait := t.nextCheck.Sub(now)
		t.access.Unlock()
		if check {
			go t.CheckOutbounds(t.ctx, false)
		}
		if t.onTick != nil {
			if next := t.onTick(); next > 0 && next < wait {
				wait = next
			}
		}
		t.access.Lock()
		if t.timer == timer {
			timer.Reset(wait)
			t.wakeAt = time.Now().Add(wait)
		}
		t.access.Unlock()
	}
}

func (t *groupTester) CheckOutbounds(ctx context.Context, force bool) {
	_, _ = t.urlTest(ctx, force)
}

func (t *groupTester) URLTest(ctx context.Context) (map[string]uint16, error) {
	return t.urlTest(ctx, true)
}

func (t *groupTester) urlTest(ctx context.Context, force bool) (map[string]uint16, error) {
	return t.runTest(ctx, force, false)
}

func (t *groupTester) runTest(ctx context.Context, force bool, fresh bool) (map[string]uint16, error) {
	var previous *urlTestBatch
	for {
		t.access.Lock()
		running := t.runningTest.Load()
		if running == nil {
			break
		}
		t.access.Unlock()
		select {
		case <-running.done:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if !fresh && (running.force || !force) {
			return maps.Clone(running.result), nil
		}
		previous = running
	}
	if fresh {
		t.refreshPending.Store(false)
	}
	defer t.markInitialCheckDone()
	b := newURLTestBatch(ctx, t.outbound, t.history, t.logger, t.testFunc)
	b.self = t.self
	b.timeout = t.timeout
	b.onLeafResult = t.onResult
	b.done = make(chan struct{})
	b.force = force
	if previous != nil {
		b.testedAfter = previous.started
	}
	b.collect(t.loadMembers(), t.link, t.interval, force)
	t.runningTest.Store(b)
	t.access.Unlock()
	result := b.test(t.link, force)
	if t.onTested != nil {
		t.onTested()
	}
	t.access.Lock()
	if t.timer != nil && (t.pause == nil || !t.pause.IsPaused()) {
		t.nextCheck = time.Now().Add(t.interval)
	}
	t.runningTest.Store(nil)
	close(b.done)
	t.access.Unlock()
	if previous != nil {
		merged := maps.Clone(previous.result)
		maps.Copy(merged, result)
		return merged, nil
	}
	return maps.Clone(result), nil
}

func (t *groupTester) loadMembers() []adapter.Outbound {
	t.membersAccess.RLock()
	defer t.membersAccess.RUnlock()
	return t.outbounds
}

func (t *groupTester) isChecking() bool {
	return t.runningTest.Load() != nil
}
