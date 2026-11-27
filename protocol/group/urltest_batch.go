package group

import (
	"context"
	"maps"
	"sync"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/urltest"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/batch"
	N "github.com/sagernet/sing/common/network"
)

type urlTestTask struct {
	tag    string
	nested *URLTest
	detour adapter.Outbound
}

type urlTestBatch struct {
	ctx          context.Context
	done         chan struct{}
	force        bool
	started      uint64
	outbound     adapter.OutboundManager
	history      *urltest.HistoryStorage
	logger       log.Logger
	self         adapter.Outbound
	batch        *batch.Batch[any]
	checked      map[string]bool
	inFlight     map[string]bool
	hadHistory   map[string]bool
	tasks        []urlTestTask
	groups       []adapter.OutboundGroup
	access       sync.Mutex
	result       map[string]uint16
	urlTestFunc  urltest.TestFunc
	onLeafResult func(tag string, link string, batch *urlTestBatch)
}

func URLTestOutbounds(ctx context.Context, outboundManager adapter.OutboundManager, history *urltest.HistoryStorage, logger log.Logger, outbounds []adapter.Outbound, link string, interval time.Duration, force bool) map[string]uint16 {
	b := newURLTestBatch(ctx, outboundManager, history, logger, urltest.URLTest)
	b.collect(outbounds, link, interval, force)
	result := b.test(link, force)
	history.NotifyUpdated()
	return result
}

func newURLTestBatch(ctx context.Context, outboundManager adapter.OutboundManager, history *urltest.HistoryStorage, logger log.Logger, testFunc urltest.TestFunc) *urlTestBatch {
	b, _ := batch.New(ctx, batch.WithConcurrencyNum[any](10))
	if testFunc == nil {
		testFunc = urltest.URLTest
	}
	return &urlTestBatch{
		ctx:         ctx,
		started:     history.BeginProbe(),
		outbound:    outboundManager,
		history:     history,
		logger:      logger,
		batch:       b,
		checked:     make(map[string]bool),
		inFlight:    make(map[string]bool),
		result:      make(map[string]uint16),
		urlTestFunc: testFunc,
	}
}

func (b *urlTestBatch) test(link string, force bool) map[string]uint16 {
	b.run(link, force)
	b.batch.Wait()
	for _, outboundGroup := range b.groups {
		groupHistory := b.history.LoadLinkHistory(resultTag(outboundGroup, N.NetworkTCP, link))
		if groupHistory != nil {
			b.result[outboundGroup.Tag()] = groupHistory.Delay
		}
	}
	if len(b.result) > 0 {
		visitURLTestGroups(b.outbound, func(tag string) bool {
			_, found := b.result[tag]
			return found
		}, func(group adapter.URLTestGroup) {
			if local, ok := group.(*URLTest); ok && local.group != nil && local.group.isChecking() {
				return
			}
			group.PerformUpdateCheck()
		})
	}
	return b.result
}

func (b *urlTestBatch) collect(outbounds []adapter.Outbound, link string, interval time.Duration, force bool) {
	if b.onLeafResult != nil && b.hadHistory == nil {
		b.hadHistory = make(map[string]bool)
		for _, network := range []string{N.NetworkTCP, N.NetworkUDP} {
			b.hadHistory[network] = common.Any(outbounds, func(detour adapter.Outbound) bool {
				return b.history.LoadLinkHistory(resultTag(detour, network, link)) != nil
			})
		}
	}
	for _, detour := range outbounds {
		tag := detour.Tag()
		if b.checked[tag] {
			continue
		}
		switch nested := detour.(type) {
		case *URLTest:
			b.checked[tag] = true
			b.inFlight[tag] = true
			b.groups = append(b.groups, nested)
			b.tasks = append(b.tasks, urlTestTask{
				tag:    tag,
				nested: nested,
			})
		case adapter.OutboundGroup:
			b.checked[tag] = true
			b.groups = append(b.groups, nested)
			_, members := Members(nested)
			b.collect(members, link, interval, force)
		default:
			if b.history.IsStale(detour) {
				// A provider outbound replaced since the member list was loaded.
				continue
			}
			history := b.history.LoadLinkHistory(tag, link)
			if !force && history != nil && time.Since(history.Time) < interval {
				continue
			}
			b.checked[tag] = true
			b.inFlight[tag] = true
			b.tasks = append(b.tasks, urlTestTask{
				tag:    tag,
				detour: detour,
			})
		}
	}
}

func (b *urlTestBatch) run(link string, force bool) {
	for _, task := range b.tasks {
		if task.nested != nil {
			nested := task.nested
			tag := task.tag
			b.batch.Go(tag, func() (any, error) {
				nestedResult, err := nested.group.urlTest(b.ctx, force)
				b.access.Lock()
				maps.Copy(b.result, nestedResult)
				delete(b.inFlight, tag)
				b.access.Unlock()
				if err == nil && b.ctx.Err() == nil && b.onLeafResult != nil {
					tcpTag, tcpLink := resultTag(nested, N.NetworkTCP, link)
					if tcpTag != "" {
						b.onLeafResult(tcpTag, tcpLink, b)
					}
					if udpTag, udpLink := resultTag(nested, N.NetworkUDP, link); udpTag != "" && (udpTag != tcpTag || udpLink != tcpLink) {
						b.onLeafResult(udpTag, udpLink, b)
					}
				}
				return nil, nil
			})
			continue
		}
		detour := task.detour
		tag := task.tag
		b.batch.Go(tag, func() (any, error) {
			urltest.WaitDetourInitialCheck(b.ctx, b.outbound, nil, detour, b.self)
			testResult, err := b.history.Probe(b.ctx, detour, link, urltest.ProbeOptions{Timeout: C.TCPTimeout, Test: b.urlTestFunc})
			if err != nil || b.ctx.Err() != nil && testResult.Err != nil {
				b.access.Lock()
				delete(b.inFlight, tag)
				b.access.Unlock()
				return nil, nil
			}
			b.access.Lock()
			delete(b.inFlight, tag)
			if testResult.Err == nil {
				b.result[tag] = testResult.Delay
			}
			b.access.Unlock()
			if testResult.Err != nil {
				b.logger.Debug("outbound ", tag, " unavailable: ", testResult.Err)
			} else {
				b.logger.Debug("outbound ", tag, " available: ", testResult.Delay, "ms")
			}
			if testResult.Applied && b.onLeafResult != nil {
				b.onLeafResult(tag, link, b)
			}
			return nil, nil
		})
	}
}

func (b *urlTestBatch) pending(detour adapter.Outbound, tag string, link string) bool {
	if b == nil {
		return false
	}
	b.access.Lock()
	inFlight := b.inFlight[detour.Tag()] || b.inFlight[tag]
	b.access.Unlock()
	return inFlight && !b.history.HasResultAfter(tag, link, b.started)
}

func (b *urlTestBatch) markPending(candidates []selectionCandidate) {
	if b == nil {
		return
	}
	b.access.Lock()
	defer b.access.Unlock()
	for i := range candidates {
		candidate := &candidates[i]
		inFlight := b.inFlight[candidate.outbound.Tag()] || b.inFlight[candidate.tag]
		candidate.pending = inFlight && candidate.result.Sequence <= b.started
	}
}
