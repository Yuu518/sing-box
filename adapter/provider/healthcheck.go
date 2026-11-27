package provider

import (
	"context"
	"time"

	E "github.com/sagernet/sing/common/exceptions"
)

func (a *Adapter) HealthCheck(ctx context.Context) (map[string]uint16, error) {
	return a.HealthCheckWithOptions(ctx, "", 0)
}

func (a *Adapter) HealthCheckWithOptions(ctx context.Context, link string, timeout time.Duration) (map[string]uint16, error) {
	if a.tester == nil {
		return make(map[string]uint16), E.New("missing URL test history storage")
	}
	return a.tester.URLTest(ctx, link, timeout)
}
