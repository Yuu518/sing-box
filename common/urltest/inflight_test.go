package urltest

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/interrupt"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/stretchr/testify/require"
)

type inflightTestOutbound struct {
	tag          string
	deps         []string
	dials        atomic.Int32
	sawURLTest   atomic.Bool
	dialDelay    time.Duration
	dialStarted  chan struct{}
	releaseDial  chan struct{}
	directDialer net.Dialer
}

func (o *inflightTestOutbound) Type() string           { return "test" }
func (o *inflightTestOutbound) Tag() string            { return o.tag }
func (o *inflightTestOutbound) Network() []string      { return []string{N.NetworkTCP} }
func (o *inflightTestOutbound) Dependencies() []string { return o.deps }

func (o *inflightTestOutbound) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	o.dials.Add(1)
	if interrupt.IsURLTestConnectionFromContext(ctx) {
		o.sawURLTest.Store(true)
	}
	if o.dialStarted != nil {
		select {
		case o.dialStarted <- struct{}{}:
		default:
		}
	}
	if o.releaseDial != nil {
		select {
		case <-o.releaseDial:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if o.dialDelay > 0 {
		timer := time.NewTimer(o.dialDelay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return o.directDialer.DialContext(ctx, network, destination.String())
}

func (o *inflightTestOutbound) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return nil, net.ErrClosed
}

func TestHistoryStorageURLTestDeduplicatesInFlight(t *testing.T) {
	serverA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer serverA.Close()
	serverB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer serverB.Close()

	history := NewHistoryStorage()
	defer history.Close()

	dialStarted := make(chan struct{}, 2)
	releaseDial := make(chan struct{})
	ob := &inflightTestOutbound{
		tag:         "node-a",
		dialStarted: dialStarted,
		releaseDial: releaseDial,
	}

	var wg sync.WaitGroup
	errs := make([]error, 2)
	wg.Add(2)
	for i := 0; i < 2; i++ {
		idx := i
		go func() {
			defer wg.Done()
			_, errs[idx] = history.URLTest(context.Background(), serverA.URL, ob)
		}()
	}

	<-dialStarted
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, int32(1), ob.dials.Load())
	close(releaseDial)
	wg.Wait()
	require.NoError(t, errs[0])
	require.NoError(t, errs[1])
	require.True(t, ob.sawURLTest.Load())

	ob2 := &inflightTestOutbound{
		tag:       "node-b",
		dialDelay: 80 * time.Millisecond,
	}
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, err := history.URLTest(context.Background(), serverA.URL, ob2)
		require.NoError(t, err)
	}()
	go func() {
		defer wg.Done()
		_, err := history.URLTest(context.Background(), serverB.URL, ob2)
		require.NoError(t, err)
	}()
	wg.Wait()
	require.Equal(t, int32(2), ob2.dials.Load())
}

func TestHistoryStorageURLTestShortTimeoutDoesNotAbortLongWaiter(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	history := NewHistoryStorage()
	defer history.Close()

	dialStarted := make(chan struct{}, 1)
	ob := &inflightTestOutbound{
		tag:         "slow-node",
		dialDelay:   200 * time.Millisecond,
		dialStarted: dialStarted,
	}

	shortCtx, shortCancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer shortCancel()
	longCtx, longCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer longCancel()

	shortErrCh := make(chan error, 1)
	longErrCh := make(chan error, 1)

	go func() {
		_, err := history.URLTest(shortCtx, server.URL, ob)
		shortErrCh <- err
	}()
	<-dialStarted
	go func() {
		_, err := history.URLTest(longCtx, server.URL, ob)
		longErrCh <- err
	}()

	require.ErrorIs(t, <-shortErrCh, context.DeadlineExceeded)
	require.NoError(t, <-longErrCh)
	require.Equal(t, int32(1), ob.dials.Load())
}

func TestHistoryStorageUpdateWithStartPreservesNewerHistory(t *testing.T) {
	history := NewHistoryStorage()
	defer history.Close()

	ob := &inflightTestOutbound{tag: "provider-node"}
	history.AddProviderOutbound(ob)

	t0 := time.Now()
	t1 := t0.Add(100 * time.Millisecond)
	t2 := t1.Add(100 * time.Millisecond)

	history.StoreURLTestHistoryForOutbound(ob, &adapter.URLTestHistory{Time: t1, Delay: 42})

	history.UpdateURLTestHistoryForOutboundsWithStart(nil, map[adapter.Outbound]time.Time{ob: t0})
	loaded := history.LoadURLTestHistoryForOutbound(ob)
	require.NotNil(t, loaded)
	require.Equal(t, uint16(42), loaded.Delay)

	history.UpdateURLTestHistoryForOutboundsWithStart(nil, map[adapter.Outbound]time.Time{ob: t2})
	require.Nil(t, history.LoadURLTestHistoryForOutbound(ob))
}
