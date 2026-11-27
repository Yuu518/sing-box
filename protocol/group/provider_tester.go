package group

import (
	"context"
	"math"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing/service"
)

type ProviderTester struct {
	tester *groupTester
}

func NewProviderTester(ctx context.Context, logger log.Logger, link string, interval time.Duration, timeout time.Duration) (*ProviderTester, error) {
	tester, err := newGroupTester(ctx, service.FromContext[adapter.OutboundManager](ctx), logger, nil, link, interval, time.Duration(math.MaxInt64))
	if err != nil {
		return nil, err
	}
	if timeout > 0 {
		tester.timeout = timeout
	}
	return &ProviderTester{tester: tester}, nil
}

func (t *ProviderTester) Start() {
	t.tester.PostStart()
	t.tester.Touch()
}

func (t *ProviderTester) ReplaceMembers(outbounds []adapter.Outbound) {
	t.tester.ReplaceMembers(outbounds)
}

func (t *ProviderTester) URLTest(ctx context.Context, link string, timeout time.Duration) (map[string]uint16, error) {
	if link == "" {
		link = t.tester.link
	}
	if timeout <= 0 {
		timeout = t.tester.timeout
	}
	if link == t.tester.link && timeout == t.tester.timeout {
		return t.tester.URLTest(ctx)
	}
	b := newURLTestBatch(ctx, t.tester.outbound, t.tester.history, t.tester.logger, t.tester.testFunc)
	b.timeout = timeout
	b.collect(t.tester.loadMembers(), link, 0, true)
	return b.test(link, true), nil
}

func (t *ProviderTester) Close() error {
	return t.tester.Close()
}
