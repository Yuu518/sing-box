package route

import (
	"sync"

	"github.com/sagernet/sing-box/common/interrupt"
	"github.com/sagernet/sing-tun"
	N "github.com/sagernet/sing/common/network"
)

var (
	_ tun.FlowTracker = (*flowInterrupter)(nil)
	_ tun.FlowTracker = (*flowCloseCallback)(nil)
	_ tun.FlowTracker = (*multiFlowTracker)(nil)
)

type flowCloseCallback struct {
	onClose N.CloseHandlerFunc
}

func (t *flowCloseCallback) AttachFlow(tun.FlowHandle) {}

func (t *flowCloseCallback) CountForward(int) {}

func (t *flowCloseCallback) CountReverse(int) {}

func (t *flowCloseCallback) FlowEstablished() {}

func (t *flowCloseCallback) CloseFlow(tun.FlowCloseReason) {
	t.onClose(nil)
}

type multiFlowTracker struct {
	access   sync.Mutex
	trackers []tun.FlowTracker
}

func (t *multiFlowTracker) AttachFlow(handle tun.FlowHandle) {
	t.access.Lock()
	defer t.access.Unlock()
	for _, tracker := range t.trackers {
		tracker.AttachFlow(handle)
	}
}

func (t *multiFlowTracker) CountForward(n int) {
	for _, tracker := range t.trackers {
		tracker.CountForward(n)
	}
}

func (t *multiFlowTracker) CountReverse(n int) {
	for _, tracker := range t.trackers {
		tracker.CountReverse(n)
	}
}

func (t *multiFlowTracker) FlowEstablished() {
	for _, tracker := range t.trackers {
		tracker.FlowEstablished()
	}
}

func (t *multiFlowTracker) CloseFlow(reason tun.FlowCloseReason) {
	t.access.Lock()
	defer t.access.Unlock()
	for _, tracker := range t.trackers {
		tracker.CloseFlow(reason)
	}
}

type flowInterrupter struct {
	attachers connectionAttachers
	removers  []func()
	closed    bool
}

type flowCloser struct {
	tun.FlowHandle
}

func (c flowCloser) Close() error {
	c.CloseFlow()
	return nil
}

func (t *flowInterrupter) AttachFlow(handle tun.FlowHandle) {
	if t.closed {
		return
	}
	closer := interrupt.OnceCloser(flowCloser{handle})
	detach, ok := t.attachers.attach(closer)
	if !ok {
		go closer.Close()
		return
	}
	t.removers = append(t.removers, detach)
}

func (t *flowInterrupter) CountForward(n int) {
}

func (t *flowInterrupter) CountReverse(n int) {
}

func (t *flowInterrupter) FlowEstablished() {
}

func (t *flowInterrupter) CloseFlow(reason tun.FlowCloseReason) {
	t.closed = true
	for _, remove := range t.removers {
		remove()
	}
}
