package urltest

import (
	"context"

	"github.com/sagernet/sing-box/adapter"
	C "github.com/sagernet/sing-box/constant"
	N "github.com/sagernet/sing/common/network"
)

// initialCheckWaiter is an outbound group whose first URL test may still be
// running.
type initialCheckWaiter interface {
	IsInitialCheckPending() bool
	WaitInitialCheck(ctx context.Context) error
}

// WaitDetourInitialCheck waits, up to C.TCPTimeout, for the first URL test of the
// groups that outbound dials through, so that a test of outbound does not run
// through a detour group that has not selected yet. Groups that reach outbound or
// one of exclude are skipped: they wait for this test themselves.
func WaitDetourInitialCheck(ctx context.Context, outboundManager adapter.OutboundManager, resolve func(string) (adapter.Outbound, bool), outbound adapter.Outbound, exclude ...adapter.Outbound) {
	if outbound == nil || ctx.Err() != nil {
		return
	}
	resolveDep := func(tag string) (adapter.Outbound, bool) {
		if resolve != nil {
			if dep, loaded := resolve(tag); loaded {
				return dep, true
			}
		}
		if outboundManager != nil {
			if dep, loaded := outboundManager.Outbound(tag); loaded {
				return dep, true
			}
		}
		return adapter.ProviderOutbound(ctx, tag)
	}
	excluded := make(map[adapter.Outbound]bool, len(exclude)+1)
	excluded[outbound] = true
	for _, it := range exclude {
		if it != nil {
			excluded[it] = true
		}
	}
	visited := make(map[adapter.Outbound]bool, len(excluded))
	for it := range excluded {
		visited[it] = true
	}
	var waiters []initialCheckWaiter
	var collect func(current adapter.Outbound)
	collect = func(current adapter.Outbound) {
		for _, depTag := range current.Dependencies() {
			dep, loaded := resolveDep(depTag)
			if !loaded || dep == nil || visited[dep] {
				continue
			}
			visited[dep] = true
			if waiter, ok := dep.(initialCheckWaiter); ok {
				if waiter.IsInitialCheckPending() {
					if group, isGroup := dep.(adapter.OutboundGroup); !isGroup || !groupReachesAny(group, excluded, resolveDep) {
						waiters = append(waiters, waiter)
					}
				}
				continue
			}
			if group, isGroup := dep.(adapter.OutboundGroup); isGroup {
				if selected := group.Selected(N.NetworkTCP); selected != nil && !visited[selected] {
					visited[selected] = true
					if waiter, ok := selected.(initialCheckWaiter); ok {
						if waiter.IsInitialCheckPending() {
							if waiterGroup, isWaiterGroup := selected.(adapter.OutboundGroup); !isWaiterGroup || !groupReachesAny(waiterGroup, excluded, resolveDep) {
								waiters = append(waiters, waiter)
							}
						}
						continue
					}
					collect(selected)
				}
				continue
			}
			collect(dep)
		}
	}
	collect(outbound)
	if len(waiters) == 0 {
		return
	}
	waitCtx, cancel := context.WithTimeout(ctx, C.TCPTimeout)
	defer cancel()
	for _, waiter := range waiters {
		if err := waiter.WaitInitialCheck(waitCtx); err != nil {
			return
		}
	}
}

func groupReachesAny(root adapter.OutboundGroup, targets map[adapter.Outbound]bool, resolve func(string) (adapter.Outbound, bool)) bool {
	visited := map[adapter.Outbound]bool{root: true}
	var walk func(current adapter.Outbound) bool
	walk = func(current adapter.Outbound) bool {
		if _, isURLTest := current.(adapter.URLTestGroup); isURLTest {
			group := current.(adapter.OutboundGroup)
			for _, tag := range group.All() {
				member, loaded := group.Member(tag)
				if !loaded || member == nil {
					continue
				}
				if targets[member] {
					return true
				}
				if visited[member] {
					continue
				}
				visited[member] = true
				if walk(member) {
					return true
				}
			}
			return false
		}
		if group, isGroup := current.(adapter.OutboundGroup); isGroup {
			selected := group.Selected(N.NetworkTCP)
			if selected != nil {
				if targets[selected] {
					return true
				}
				if !visited[selected] {
					visited[selected] = true
					if walk(selected) {
						return true
					}
				}
			}
			return false
		}
		for _, depTag := range current.Dependencies() {
			dep, loaded := resolve(depTag)
			if !loaded || dep == nil {
				continue
			}
			if targets[dep] {
				return true
			}
			if visited[dep] {
				continue
			}
			visited[dep] = true
			if walk(dep) {
				return true
			}
		}
		return false
	}
	return walk(root)
}
