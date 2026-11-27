package urltest

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/interrupt"
	C "github.com/sagernet/sing-box/constant"
	N "github.com/sagernet/sing/common/network"
)

// DefaultMaxConcurrentProbes limits the URL tests that run at the same time
// across all groups and callers sharing a HistoryStorage.
const DefaultMaxConcurrentProbes = 32

const defaultLink = "https://www.gstatic.com/generate_204"

// freshProbeWindow is how long after it started a test can still answer a
// fresh probe.
const freshProbeWindow = time.Second

// TestFunc runs one URL test of link through detour.
type TestFunc func(ctx context.Context, link string, detour N.Dialer) (uint16, error)

// ProbeOptions configures a probe run by HistoryStorage.Probe.
type ProbeOptions struct {
	// Timeout is how long the test may run for this caller, counted from when
	// the test starts, or from when the caller joins a test already running.
	// Time spent waiting for a free test slot does not count.
	Timeout time.Duration
	// Test runs the test; nil selects URLTest.
	Test TestFunc
	// Fresh asks for a test that starts now, as when checking a connection
	// failure that just happened or whether an outbound recovered: a test that
	// is already running may be stuck or predate the event. A fresh probe shares
	// a test that has not started yet, or one started for another fresh probe
	// within freshProbeWindow.
	Fresh bool
}

// ProbeResult is the outcome of a probe run by HistoryStorage.Probe.
type ProbeResult struct {
	// Sequence orders the probe against other results; zero if the test never ran.
	Sequence uint64
	Delay    uint16
	Err      error
	// Applied reports whether the result was stored. It is false if a newer
	// result already existed, the outbound was removed, or the test never ran.
	Applied bool
	// Previous is the history the stored result replaced, nil if the outbound
	// was unavailable or unknown before.
	Previous     *adapter.URLTestHistory
	Inconclusive bool
}

type probeKey struct {
	outbound adapter.Outbound
	link     string
}

type probeWaiter struct {
	timeout     time.Duration
	ctxDeadline time.Time
	deadline    time.Time
}

// resolveDeadline returns the deadline of a waiter whose timeout counts from start.
func (w *probeWaiter) resolveDeadline(start time.Time) time.Time {
	deadline := start.Add(w.timeout)
	if !w.ctxDeadline.IsZero() && w.ctxDeadline.Before(deadline) {
		return w.ctxDeadline
	}
	return deadline
}

type probeCall struct {
	done        chan struct{}
	running     chan struct{}
	cancel      context.CancelCauseFunc
	timer       *time.Timer
	deadline    time.Time
	budget      time.Duration
	waiters     map[*probeWaiter]struct{}
	finished    bool
	result      ProbeResult
	testStarted time.Time
	fresh       bool
	removed     bool
}

type probeScheduler struct {
	probeAccess  sync.Mutex
	probes       map[probeKey]*probeCall
	probeSlots   chan struct{}
	probesClosed bool
}

func normalizeLink(link string) string {
	if link == "" {
		return defaultLink
	}
	return link
}

// Probe tests outbound through the scheduler shared by all groups and stores the
// result.
//
// Overlapping probes of the same outbound instance and link share one test: its
// sequence is taken when the test starts and every caller gets the same result.
// A fresh probe (see ProbeOptions.Fresh) that cannot share the running test
// starts a new one, which later probes then share.
// At most DefaultMaxConcurrentProbes tests run at once. A test waiting for a free
// slot waits as long as one of its callers does: a caller only gives up waiting
// when ctx ends, and a test that never got to run stores nothing; its result has
// a zero Sequence.
// Once the test starts, it may run until the latest deadline of the callers still
// waiting, where each caller's deadline is its timeout counted from the start of
// the test, or the deadline of ctx if earlier. A caller whose deadline passes
// while another caller allows more time gets context.DeadlineExceeded with
// nothing stored, and the test goes on for the others.
//
// The returned error is non-nil only if ctx was canceled before the result was
// known; then nothing is stored for this caller.
func (s *HistoryStorage) Probe(ctx context.Context, outbound adapter.Outbound, link string, options ProbeOptions) (ProbeResult, error) {
	if err := ctx.Err(); err != nil {
		return ProbeResult{}, err
	}
	test := options.Test
	if test == nil {
		test = URLTest
	}
	timeout := options.Timeout
	if s == nil {
		testCtx, cancel := context.WithTimeout(interrupt.ContextWithIsURLTestConnection(ctx), timeout)
		defer cancel()
		delay, err := test(testCtx, link, outbound)
		return ProbeResult{Delay: delay, Err: err}, nil
	}
	now := time.Now()
	waiter := &probeWaiter{timeout: timeout}
	if ctxDeadline, loaded := ctx.Deadline(); loaded {
		waiter.ctxDeadline = ctxDeadline
	}
	key := probeKey{outbound: outbound, link: normalizeLink(link)}
	s.probeAccess.Lock()
	if s.probesClosed {
		s.probeAccess.Unlock()
		return ProbeResult{}, context.Canceled
	}
	if s.probes == nil {
		s.probes = make(map[probeKey]*probeCall)
		s.probeSlots = make(chan struct{}, DefaultMaxConcurrentProbes)
	}
	call := s.probes[key]
	if call != nil && options.Fresh && !call.testStarted.IsZero() && !(call.fresh && now.Sub(call.testStarted) <= freshProbeWindow) {
		// The running test goes on for its callers, but later probes share the new one.
		call = nil
	}
	if call == nil {
		// Groups never interrupt URL test connections when they switch.
		probeCtx, cancel := context.WithCancelCause(interrupt.ContextWithIsURLTestConnection(context.WithoutCancel(ctx)))
		call = &probeCall{
			done:    make(chan struct{}),
			running: make(chan struct{}),
			cancel:  cancel,
			waiters: make(map[*probeWaiter]struct{}),
			fresh:   options.Fresh,
		}
		s.probes[key] = call
		go s.runProbe(probeCtx, key, call, link, test)
	}
	call.waiters[waiter] = struct{}{}
	if !call.testStarted.IsZero() {
		waiter.deadline = waiter.resolveDeadline(now)
		if waiter.deadline.After(call.deadline) {
			call.deadline = waiter.deadline
			call.timer.Reset(time.Until(call.deadline))
		}
	}
	s.probeAccess.Unlock()
	return s.waitProbe(ctx, key, call, waiter)
}

func (s *HistoryStorage) waitProbe(ctx context.Context, key probeKey, call *probeCall, waiter *probeWaiter) (ProbeResult, error) {
	var (
		timer   *time.Timer
		timeout <-chan time.Time
	)
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	setDeadline := func(deadline time.Time) {
		if deadline.IsZero() {
			return
		}
		if timer == nil {
			timer = time.NewTimer(time.Until(deadline))
		} else {
			timer.Reset(time.Until(deadline))
		}
		timeout = timer.C
	}
	running := call.running
	s.probeAccess.Lock()
	if !call.testStarted.IsZero() {
		running = nil
		setDeadline(waiter.deadline)
	} else {
		setDeadline(waiter.ctxDeadline)
	}
	s.probeAccess.Unlock()
	canceled := ctx.Done()
	for {
		select {
		case <-call.done:
			return call.result, nil
		case <-running:
			running = nil
			s.probeAccess.Lock()
			deadline := waiter.deadline
			s.probeAccess.Unlock()
			setDeadline(deadline)
			continue
		case <-canceled:
			if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
				s.leaveProbe(key, call, waiter)
				return ProbeResult{}, ctx.Err()
			}
			// The deadline of ctx is part of this caller's deadline.
			canceled = nil
		case <-timeout:
		}
		timeout = nil
		if s.expireWaiter(key, call, waiter) {
			return ProbeResult{Err: context.DeadlineExceeded}, nil
		}
	}
}

// expireWaiter handles a waiter whose deadline passed. It removes the waiter and
// reports true, unless the test already finished or it allows the waiter the
// most time, so that the test ends with its deadline.
func (s *HistoryStorage) expireWaiter(key probeKey, call *probeCall, waiter *probeWaiter) bool {
	s.probeAccess.Lock()
	if call.finished || !call.testStarted.IsZero() && !call.deadline.After(waiter.deadline) {
		s.probeAccess.Unlock()
		return false
	}
	cancel := s.removeWaiterLocked(key, call, waiter)
	s.probeAccess.Unlock()
	if cancel {
		call.cancel(context.Canceled)
	}
	return true
}

// leaveProbe removes a waiter that stopped waiting.
func (s *HistoryStorage) leaveProbe(key probeKey, call *probeCall, waiter *probeWaiter) {
	s.probeAccess.Lock()
	cancel := s.removeWaiterLocked(key, call, waiter)
	s.probeAccess.Unlock()
	if cancel {
		call.cancel(context.Canceled)
	}
}

// removeWaiterLocked removes a waiter and reports whether the test must be
// canceled because no waiter is left. Else the deadline of a running test
// shrinks to the latest remaining one.
func (s *HistoryStorage) removeWaiterLocked(key probeKey, call *probeCall, waiter *probeWaiter) bool {
	delete(call.waiters, waiter)
	if call.finished {
		return false
	}
	if len(call.waiters) == 0 {
		if s.probes[key] == call {
			delete(s.probes, key)
		}
		return true
	}
	if call.testStarted.IsZero() {
		return false
	}
	var latest time.Time
	for remaining := range call.waiters {
		if remaining.deadline.After(latest) {
			latest = remaining.deadline
		}
	}
	if !latest.Equal(call.deadline) {
		call.deadline = latest
		call.timer.Reset(time.Until(latest))
	}
	return false
}

// startTestLocked starts the deadlines of the waiters and the timer that ends
// the test with the latest of them. It reports false if no waiter has time left.
func (s *HistoryStorage) startTestLocked(call *probeCall) bool {
	now := time.Now()
	call.testStarted = now
	for waiter := range call.waiters {
		waiter.deadline = waiter.resolveDeadline(now)
		if waiter.deadline.After(call.deadline) {
			call.deadline = waiter.deadline
		}
	}
	close(call.running)
	if !call.deadline.After(now) {
		return false
	}
	call.timer = time.AfterFunc(time.Until(call.deadline), func() {
		s.expireProbe(call)
	})
	return true
}

func (s *HistoryStorage) expireProbe(call *probeCall) {
	s.probeAccess.Lock()
	if call.finished || time.Now().Before(call.deadline) {
		// A caller extended the deadline after the timer fired: Reset rescheduled it.
		s.probeAccess.Unlock()
		return
	}
	call.budget = call.deadline.Sub(call.testStarted)
	s.probeAccess.Unlock()
	call.cancel(context.DeadlineExceeded)
}

func (s *HistoryStorage) runProbe(ctx context.Context, key probeKey, call *probeCall, link string, test TestFunc) {
	result := s.testProbe(ctx, key, call, link, test)
	s.probeAccess.Lock()
	if call.timer != nil {
		call.timer.Stop()
	}
	call.finished = true
	call.result = result
	if s.probes[key] == call {
		delete(s.probes, key)
	}
	close(call.done)
	s.probeAccess.Unlock()
	call.cancel(nil)
}

func (s *HistoryStorage) testProbe(ctx context.Context, key probeKey, call *probeCall, link string, test TestFunc) ProbeResult {
	outbound := key.outbound
	select {
	case s.probeSlots <- struct{}{}:
	case <-ctx.Done():
		return ProbeResult{Err: context.Cause(ctx)}
	}
	defer func() {
		<-s.probeSlots
	}()
	s.probeAccess.Lock()
	if ctx.Err() != nil || len(call.waiters) == 0 {
		s.probeAccess.Unlock()
		return ProbeResult{Err: context.Canceled}
	}
	if !s.startTestLocked(call) {
		s.probeAccess.Unlock()
		return ProbeResult{Err: context.DeadlineExceeded}
	}
	s.probeAccess.Unlock()
	sequence := s.BeginProbe()
	type testResult struct {
		delay uint16
		err   error
	}
	resultChan := make(chan testResult, 1)
	go func() {
		delay, err := test(ctx, link, outbound)
		resultChan <- testResult{delay, err}
	}()
	var result testResult
	select {
	case result = <-resultChan:
	case <-ctx.Done():
		result.err = ctx.Err()
	}
	if result.err != nil && ctx.Err() != nil {
		cause := context.Cause(ctx)
		if !errors.Is(cause, context.DeadlineExceeded) {
			// Canceled because no caller is waiting any more, or the storage closed.
			return ProbeResult{Sequence: sequence, Err: cause}
		}
		result.err = context.DeadlineExceeded
	}
	s.probeAccess.Lock()
	budget := call.budget
	if budget == 0 {
		budget = call.deadline.Sub(call.testStarted)
	}
	s.probeAccess.Unlock()
	keepAvailable := errors.Is(result.err, context.DeadlineExceeded) && budget < C.TCPTimeout
	applied, previous, inconclusive := s.finishProbe(call, outbound, key.link, sequence, result.delay, result.err, keepAvailable)
	if applied {
		s.NotifyUpdated()
	}
	return ProbeResult{
		Sequence:     sequence,
		Delay:        result.delay,
		Err:          result.err,
		Applied:      applied,
		Previous:     previous,
		Inconclusive: inconclusive,
	}
}

func (s *HistoryStorage) removeProbes(outbound adapter.Outbound) []*probeCall {
	s.probeAccess.Lock()
	defer s.probeAccess.Unlock()
	var calls []*probeCall
	for key, call := range s.probes {
		if key.outbound != outbound {
			continue
		}
		call.removed = true
		delete(s.probes, key)
		calls = append(calls, call)
	}
	return calls
}

func (s *HistoryStorage) closeProbes() {
	s.probeAccess.Lock()
	s.probesClosed = true
	calls := make([]*probeCall, 0, len(s.probes))
	for key, call := range s.probes {
		calls = append(calls, call)
		delete(s.probes, key)
	}
	s.probeAccess.Unlock()
	for _, call := range calls {
		call.cancel(context.Canceled)
	}
}
