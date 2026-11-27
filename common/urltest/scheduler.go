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
	// Timeout is how long the test may run for this caller.
	Timeout time.Duration
	// Test runs the test; nil selects URLTest.
	Test TestFunc
	// Fresh asks for a test that starts now, as when checking a connection
	// failure that just happened or whether an outbound recovered: a test that
	// is already running may be stuck or predate the event. A fresh probe only
	// shares a test started for another fresh probe within freshProbeWindow.
	Fresh bool
}

// ProbeResult is the outcome of a probe run by HistoryStorage.Probe.
type ProbeResult struct {
	// Sequence orders the probe against other results; zero if the test never ran.
	Sequence uint64
	Delay    uint16
	Err      error
	// Applied reports whether the result was stored. It is false if a newer
	// result already existed, the outbound was retired, or the test never ran.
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

type probeCall struct {
	done       chan struct{}
	cancel     context.CancelCauseFunc
	timer      *time.Timer
	deadline   time.Time
	waiters    map[uint64]time.Time
	finished   bool
	result     ProbeResult
	nextWaiter uint64
	started    time.Time
	fresh      bool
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
// The test may run until the latest deadline of the callers still waiting, where
// each caller's deadline is now+timeout, or the deadline of ctx if earlier. A
// caller whose deadline passes while another caller allows more time gets
// context.DeadlineExceeded with nothing stored, and the test goes on for the
// others. At most DefaultMaxConcurrentProbes tests run at once; a test that
// never got to run stores nothing.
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
	deadline := now.Add(timeout)
	if ctxDeadline, loaded := ctx.Deadline(); loaded && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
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
	if call != nil && options.Fresh && !(call.fresh && now.Sub(call.started) <= freshProbeWindow) {
		// The running test goes on for its callers, but later probes share the new one.
		call = nil
	}
	if call == nil {
		// Groups never interrupt URL test connections when they switch.
		probeCtx, cancel := context.WithCancelCause(interrupt.ContextWithIsURLTestConnection(context.WithoutCancel(ctx)))
		call = &probeCall{
			done:     make(chan struct{}),
			cancel:   cancel,
			deadline: deadline,
			waiters:  make(map[uint64]time.Time),
			started:  now,
			fresh:    options.Fresh,
		}
		call.timer = time.AfterFunc(time.Until(deadline), func() {
			cancel(context.DeadlineExceeded)
		})
		s.probes[key] = call
		go s.runProbe(probeCtx, key, call, link, test)
	} else if deadline.After(call.deadline) {
		call.deadline = deadline
		call.timer.Reset(time.Until(deadline))
	}
	call.nextWaiter++
	waiter := call.nextWaiter
	call.waiters[waiter] = deadline
	s.probeAccess.Unlock()
	return s.waitProbe(ctx, key, call, waiter, deadline)
}

func (s *HistoryStorage) waitProbe(ctx context.Context, key probeKey, call *probeCall, waiter uint64, deadline time.Time) (ProbeResult, error) {
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	timeout := timer.C
	canceled := ctx.Done()
	for {
		select {
		case <-call.done:
			return call.result, nil
		case <-canceled:
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				// The deadline of ctx is part of this caller's deadline.
				canceled = nil
				continue
			}
			s.leaveProbe(key, call, waiter)
			return ProbeResult{}, ctx.Err()
		case <-timeout:
			timeout = nil
			s.probeAccess.Lock()
			if call.finished || !call.deadline.After(deadline) {
				// This caller allows the most time: the test ends with its deadline.
				s.probeAccess.Unlock()
				continue
			}
			s.probeAccess.Unlock()
			s.leaveProbe(key, call, waiter)
			return ProbeResult{Err: context.DeadlineExceeded}, nil
		}
	}
}

// leaveProbe removes a waiter that stopped waiting. The test is canceled when no
// waiter is left, else its deadline shrinks to the latest remaining one.
func (s *HistoryStorage) leaveProbe(key probeKey, call *probeCall, waiter uint64) {
	s.probeAccess.Lock()
	delete(call.waiters, waiter)
	if call.finished {
		s.probeAccess.Unlock()
		return
	}
	if len(call.waiters) == 0 {
		if s.probes[key] == call {
			delete(s.probes, key)
		}
		s.probeAccess.Unlock()
		call.cancel(context.Canceled)
		return
	}
	var latest time.Time
	for _, deadline := range call.waiters {
		if deadline.After(latest) {
			latest = deadline
		}
	}
	if !latest.Equal(call.deadline) {
		call.deadline = latest
		call.timer.Reset(time.Until(latest))
	}
	s.probeAccess.Unlock()
}

func (s *HistoryStorage) runProbe(ctx context.Context, key probeKey, call *probeCall, link string, test TestFunc) {
	result := s.testProbe(ctx, key, call, link, test)
	s.probeAccess.Lock()
	call.timer.Stop()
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
	budget := call.deadline.Sub(call.started)
	s.probeAccess.Unlock()
	keepAvailable := errors.Is(result.err, context.DeadlineExceeded) && budget < C.TCPTimeout
	applied, previous, inconclusive := s.FinishOutboundProbe(outbound, key.link, sequence, result.delay, result.err, keepAvailable)
	return ProbeResult{
		Sequence:     sequence,
		Delay:        result.delay,
		Err:          result.err,
		Applied:      applied,
		Previous:     previous,
		Inconclusive: inconclusive,
	}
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
