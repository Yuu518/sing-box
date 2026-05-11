package xboard

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/experimental/cachefile"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	singBufio "github.com/sagernet/sing/common/bufio"
	"github.com/sagernet/sing/common/json/badoption"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service/filemanager"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/require"
)

func TestBuildInboundOptionsVLESS(t *testing.T) {
	template := option.Inbound{
		Type: C.TypeVLESS,
		Tag:  "vless-in",
		Options: &option.VLESSInboundOptions{
			ListenOptions: option.ListenOptions{
				ListenPort: 8443,
			},
		},
	}
	result, err := buildInboundOptions(template, "", "", nil, nil, map[string]any{
		"protocol":    "vless",
		"server_port": float64(443),
		"flow":        "xtls-rprx-vision",
	}, []xboardUser{
		{ID: 1001, UUID: "00000000-0000-0000-0000-000000000001"},
	})
	require.NoError(t, err)
	require.Equal(t, C.TypeVLESS, result.Type)
	options := result.Options.(*option.VLESSInboundOptions)
	require.Equal(t, uint16(443), options.ListenPort)
	require.Equal(t, []option.VLESSUser{{
		Name: "1001",
		UUID: "00000000-0000-0000-0000-000000000001",
		Flow: "xtls-rprx-vision",
	}}, options.Users)
}

func TestTrafficTrackerAddTrafficRestoresFailedReport(t *testing.T) {
	tracker := newTrafficTracker()
	tracker.register("in", "panel", 1)
	tracker.addTraffic("in", map[string][2]int64{
		"1001": {123, 456},
	})

	firstRead := tracker.readTraffic("in")
	require.Equal(t, map[string][2]int64{
		"1001": {123, 456},
	}, firstRead)
	require.Empty(t, tracker.readTraffic("in"))

	tracker.addTraffic("in", firstRead)
	secondRead := tracker.readTraffic("in")
	require.Equal(t, map[string][2]int64{
		"1001": {123, 456},
	}, secondRead)
}

func TestTotalOnlineCountsActiveConnections(t *testing.T) {
	require.Equal(t, int64(5), totalOnline(map[int]int{
		1001: 2,
		1002: 3,
		1003: 0,
	}))
}

func TestTrafficTrackerTracksTotalsForRealtimeStatus(t *testing.T) {
	tracker := newTrafficTracker()
	tracker.register("in", "panel", 1)
	client, server := net.Pipe()
	defer client.Close()
	tracked := tracker.RoutedConnection(t.Context(), server, adapter.InboundContext{
		Inbound: "in",
		User:    "1001",
		Source:  M.SocksaddrFrom(netip.MustParseAddr("::ffff:192.0.2.1"), 12345),
	}, nil, nil)
	defer tracked.Close()

	writeErr := make(chan error, 1)
	go func() {
		_, err := client.Write([]byte("hello"))
		writeErr <- err
	}()
	buffer := make([]byte, 5)
	_, err := tracked.Read(buffer)
	require.NoError(t, err)
	require.NoError(t, <-writeErr)

	readErr := make(chan error, 1)
	go func() {
		buffer := make([]byte, 6)
		_, err := client.Read(buffer)
		readErr <- err
	}()
	_, err = tracked.Write([]byte("world!"))
	require.NoError(t, err)
	require.NoError(t, <-readErr)

	uploadTotal, downloadTotal := tracker.totalTraffic("in")
	require.Equal(t, int64(5), uploadTotal)
	require.Equal(t, int64(6), downloadTotal)
	require.Equal(t, int64(1), tracker.totalConnections("in"))
	require.Equal(t, int64(1), totalOnline(tracker.readOnline("in")))
	require.Equal(t, map[int][]string{
		1001: {"192.0.2.1"},
	}, tracker.takeAlive("in"))
	require.Equal(t, map[int][]string{
		1001: {"192.0.2.1"},
	}, tracker.takeAlive("in"))
	require.NoError(t, tracked.Close())
	require.Equal(t, map[int][]string{1001: {}}, tracker.takeAlive("in"))
	require.Empty(t, tracker.takeAlive("in"))
}

func TestTrafficTrackerRateSnapshotIsSharedByReportAndWebSocket(t *testing.T) {
	tracker := newTrafficTracker()
	tracker.register("in", "panel", 1)
	client, server := net.Pipe()
	defer client.Close()
	tracked := tracker.RoutedConnection(t.Context(), server, adapter.InboundContext{
		Inbound: "in",
		User:    "1001",
		Source:  M.SocksaddrFrom(netip.MustParseAddr("192.0.2.1"), 12345),
	}, nil, nil)
	defer tracked.Close()

	writeErr := make(chan error, 1)
	go func() {
		_, err := client.Write([]byte("hello"))
		writeErr <- err
	}()
	buffer := make([]byte, 5)
	_, err := tracked.Read(buffer)
	require.NoError(t, err)
	require.NoError(t, <-writeErr)

	entry := tracker.get("in")
	entry.access.Lock()
	entry.rates["report"] = &trafficRate{lastTime: time.Now().Add(-2 * time.Second)}
	entry.access.Unlock()

	uploadSpeed, downloadSpeed := tracker.readTrafficRate("in", "report")
	require.Positive(t, uploadSpeed)
	require.Zero(t, downloadSpeed)

	uploadSpeedAgain, downloadSpeedAgain := tracker.readTrafficRate("in", "report")
	require.Equal(t, uploadSpeed, uploadSpeedAgain)
	require.Equal(t, downloadSpeed, downloadSpeedAgain)

	wsUpload, wsDownload := tracker.readTrafficRate("in", "ws")
	require.Zero(t, wsUpload)
	require.Zero(t, wsDownload)
}

func TestTrafficTrackerClosesRemovedUserConnections(t *testing.T) {
	tracker := newTrafficTracker()
	tracker.register("in", "panel", 1)
	client, server := net.Pipe()
	defer client.Close()
	tracked := tracker.RoutedConnection(t.Context(), server, adapter.InboundContext{
		Inbound: "in",
		User:    "1001",
		Source:  M.SocksaddrFrom(netip.MustParseAddr("192.0.2.1"), 12345),
	}, nil, nil)

	tracker.closeRemovedUsers("in", []xboardUser{{ID: 1002}})

	buffer := make([]byte, 1)
	_, err := tracked.Read(buffer)
	require.Error(t, err)
	entry := tracker.get("in")
	entry.access.Lock()
	require.Empty(t, entry.active["1001"])
	entry.access.Unlock()
	require.Equal(t, int64(0), totalOnline(tracker.readOnline("in")))
}

func TestTrafficTrackerDeviceLimitCountsUniqueSourceIPs(t *testing.T) {
	tracker := newTrafficTracker()
	tracker.register("in", "panel", 1)
	tracker.updateUserLimits("in", []xboardUser{{ID: 1001, DeviceLimit: 1}})

	client1, server1 := net.Pipe()
	defer client1.Close()
	tracked1 := tracker.RoutedConnection(t.Context(), server1, adapter.InboundContext{
		Inbound: "in",
		User:    "1001",
		Source:  M.SocksaddrFrom(netip.MustParseAddr("192.0.2.1"), 12345),
	}, nil, nil)
	defer tracked1.Close()

	client2, server2 := net.Pipe()
	defer client2.Close()
	tracked2 := tracker.RoutedConnection(t.Context(), server2, adapter.InboundContext{
		Inbound: "in",
		User:    "1001",
		Source:  M.SocksaddrFrom(netip.MustParseAddr("192.0.2.1"), 23456),
	}, nil, nil)
	defer tracked2.Close()

	require.Equal(t, 1, activeDeviceCount(tracker, "in", "1001"))
	require.Equal(t, int64(2), totalOnline(tracker.readOnline("in")))

	client3, server3 := net.Pipe()
	defer client3.Close()
	denied := tracker.RoutedConnection(t.Context(), server3, adapter.InboundContext{
		Inbound: "in",
		User:    "1001",
		Source:  M.SocksaddrFrom(netip.MustParseAddr("198.51.100.1"), 34567),
	}, nil, nil)
	buffer := make([]byte, 1)
	_, err := denied.Read(buffer)
	require.Error(t, err)
	require.Equal(t, 1, activeDeviceCount(tracker, "in", "1001"))
	require.Equal(t, int64(2), totalOnline(tracker.readOnline("in")))

	require.NoError(t, tracked1.Close())
	require.Equal(t, 1, activeDeviceCount(tracker, "in", "1001"))
	require.NoError(t, tracked2.Close())
	require.Equal(t, 0, activeDeviceCount(tracker, "in", "1001"))

	client4, server4 := net.Pipe()
	defer client4.Close()
	tracked4 := tracker.RoutedConnection(t.Context(), server4, adapter.InboundContext{
		Inbound: "in",
		User:    "1001",
		Source:  M.SocksaddrFrom(netip.MustParseAddr("198.51.100.1"), 45678),
	}, nil, nil)
	defer tracked4.Close()
	require.Equal(t, 1, activeDeviceCount(tracker, "in", "1001"))
}

func TestTrafficTrackerDeviceLimitZeroAllowsMultipleSourceIPs(t *testing.T) {
	tracker := newTrafficTracker()
	tracker.register("in", "panel", 1)
	tracker.updateUserLimits("in", []xboardUser{{ID: 1001}})

	client1, server1 := net.Pipe()
	defer client1.Close()
	tracked1 := tracker.RoutedConnection(t.Context(), server1, adapter.InboundContext{
		Inbound: "in",
		User:    "1001",
		Source:  M.SocksaddrFrom(netip.MustParseAddr("192.0.2.1"), 12345),
	}, nil, nil)
	defer tracked1.Close()

	client2, server2 := net.Pipe()
	defer client2.Close()
	tracked2 := tracker.RoutedConnection(t.Context(), server2, adapter.InboundContext{
		Inbound: "in",
		User:    "1001",
		Source:  M.SocksaddrFrom(netip.MustParseAddr("198.51.100.1"), 23456),
	}, nil, nil)
	defer tracked2.Close()

	require.Equal(t, 2, activeDeviceCount(tracker, "in", "1001"))
}

func TestTrafficTrackerDeviceLimitReloadAppliesToNewConnections(t *testing.T) {
	tracker := newTrafficTracker()
	tracker.register("in", "panel", 1)
	tracker.updateUserLimits("in", []xboardUser{{ID: 1001, DeviceLimit: 2}})

	client1, server1 := net.Pipe()
	defer client1.Close()
	tracked1 := tracker.RoutedConnection(t.Context(), server1, adapter.InboundContext{
		Inbound: "in",
		User:    "1001",
		Source:  M.SocksaddrFrom(netip.MustParseAddr("192.0.2.1"), 12345),
	}, nil, nil)
	defer tracked1.Close()

	client2, server2 := net.Pipe()
	defer client2.Close()
	tracked2 := tracker.RoutedConnection(t.Context(), server2, adapter.InboundContext{
		Inbound: "in",
		User:    "1001",
		Source:  M.SocksaddrFrom(netip.MustParseAddr("198.51.100.1"), 23456),
	}, nil, nil)
	defer tracked2.Close()

	tracker.updateUserLimits("in", []xboardUser{{ID: 1001, DeviceLimit: 1}})

	client3, server3 := net.Pipe()
	defer client3.Close()
	denied := tracker.RoutedConnection(t.Context(), server3, adapter.InboundContext{
		Inbound: "in",
		User:    "1001",
		Source:  M.SocksaddrFrom(netip.MustParseAddr("203.0.113.1"), 34567),
	}, nil, nil)
	buffer := make([]byte, 1)
	_, err := denied.Read(buffer)
	require.Error(t, err)
	require.Equal(t, 2, activeDeviceCount(tracker, "in", "1001"))
}

func TestTrafficTrackerSpeedLimitStateUpdates(t *testing.T) {
	tracker := newTrafficTracker()
	tracker.register("in", "panel", 1)
	tracker.updateUserLimits("in", []xboardUser{{ID: 1001, SpeedLimit: 1}})

	limit := trackerUserLimit(tracker, "in", "1001")
	require.NotNil(t, limit)
	require.Equal(t, int64(125000), limit.speedBytes.Load())
	require.NotNil(t, limit.uploadLimiter.Load())
	require.NotNil(t, limit.downloadLimiter.Load())
	firstUploadLimiter := limit.uploadLimiter.Load()

	tracker.updateUserLimits("in", []xboardUser{{ID: 1001, SpeedLimit: 2}})
	require.Equal(t, int64(250000), limit.speedBytes.Load())
	require.NotSame(t, firstUploadLimiter, limit.uploadLimiter.Load())

	tracker.updateUserLimits("in", []xboardUser{{ID: 1001}})
	require.Zero(t, limit.speedBytes.Load())
	require.Nil(t, limit.uploadLimiter.Load())
	require.Nil(t, limit.downloadLimiter.Load())
}

func TestTrafficTrackerPacketConnectionUsesSharedSpeedLimit(t *testing.T) {
	tracker := newTrafficTracker()
	tracker.register("in", "panel", 1)
	tracker.updateUserLimits("in", []xboardUser{{ID: 1001, SpeedLimit: 1}})

	packetConn, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	tracked := tracker.RoutedPacketConnection(t.Context(), singBufio.NewPacketConn(packetConn), adapter.InboundContext{
		Inbound: "in",
		User:    "1001",
		Source:  M.SocksaddrFrom(netip.MustParseAddr("192.0.2.1"), 12345),
	}, nil, nil)
	defer tracked.Close()

	require.IsType(t, &trackedUserPacketConn{}, tracked)
	require.Same(t, trackerUserLimit(tracker, "in", "1001"), tracked.(*trackedUserPacketConn).PacketConn.(*limitedUserPacketConn).limit)
}

type headroomConn struct {
	net.Conn
}

func (c *headroomConn) FrontHeadroom() int { return 4 }

type headroomPacketConn struct {
	N.PacketConn
}

func (c *headroomPacketConn) FrontHeadroom() int { return 42 }

func TestTrafficTrackerSpeedLimitKeepsHeadroomChain(t *testing.T) {
	tracker := newTrafficTracker()
	tracker.register("in", "panel", 1)
	tracker.updateUserLimits("in", []xboardUser{{ID: 1001, SpeedLimit: 1}})
	metadata := adapter.InboundContext{
		Inbound: "in",
		User:    "1001",
		Source:  M.SocksaddrFrom(netip.MustParseAddr("192.0.2.1"), 12345),
	}

	client, server := net.Pipe()
	defer client.Close()
	tracked := tracker.RoutedConnection(t.Context(), &headroomConn{Conn: server}, metadata, nil, nil)
	defer tracked.Close()
	require.Equal(t, 4, N.CalculateFrontHeadroom(tracked))

	packetConn, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	defer packetConn.Close()
	trackedPacket := tracker.RoutedPacketConnection(t.Context(), &headroomPacketConn{PacketConn: singBufio.NewPacketConn(packetConn)}, metadata, nil, nil)
	defer trackedPacket.Close()
	require.Equal(t, 42, N.CalculateFrontHeadroom(trackedPacket))
}

func TestTrafficTrackerSpeedLimitSurvivesCopyUnwrap(t *testing.T) {
	tracker := newTrafficTracker()
	tracker.register("in", "panel", 1)
	tracker.updateUserLimits("in", []xboardUser{{ID: 1001, SpeedLimit: 1}})

	client, server := net.Pipe()
	defer client.Close()
	tracked := tracker.RoutedConnection(t.Context(), server, adapter.InboundContext{
		Inbound: "in",
		User:    "1001",
		Source:  M.SocksaddrFrom(netip.MustParseAddr("192.0.2.1"), 12345),
	}, nil, nil)
	defer tracked.Close()

	reader, _ := N.UnwrapCountReader(tracked, nil)
	limitedReader, isLimited := reader.(*limitedUserConn)
	require.True(t, isLimited)
	require.Same(t, trackerUserLimit(tracker, "in", "1001"), limitedReader.limit)

	writer, _ := N.UnwrapCountWriter(tracked, nil)
	limitedWriter, isLimited := writer.(*limitedUserConn)
	require.True(t, isLimited)
	require.Same(t, trackerUserLimit(tracker, "in", "1001"), limitedWriter.limit)
}

func activeDeviceCount(tracker *trafficTracker, inbound string, user string) int {
	entry := tracker.get(inbound)
	if entry == nil {
		return 0
	}
	entry.access.Lock()
	defer entry.access.Unlock()
	return len(entry.devices[user])
}

func trackerUserLimit(tracker *trafficTracker, inbound string, user string) *userLimit {
	entry := tracker.get(inbound)
	if entry == nil {
		return nil
	}
	entry.access.Lock()
	defer entry.access.Unlock()
	return entry.limits[user]
}

func TestBuildNodeReportUsesXboardNodeStatusAndMetricsShape(t *testing.T) {
	service := &Service{
		ctx:       context.Background(),
		tracker:   newTrafficTracker(),
		startTime: time.Now().Add(-time.Minute),
	}
	service.apiSuccess.Store(3)
	service.apiFailure.Store(1)
	managedNode := &node{
		options: option.XboardNodeOptions{
			Inbound: "in",
			Panel:   "panel",
			NodeID:  1,
		},
		panel: &panel{websocket: true},
		users: []xboardUser{
			{ID: 1001},
			{ID: 1002},
		},
	}
	managedNode.wsConnected.Store(true)
	service.tracker.register("in", "panel", 1)
	report := service.buildNodeReport(managedNode, nil, nil)

	status := report["status"].(nodeStatus)
	require.NotNil(t, status.Mem)
	metrics := report["metrics"].(map[string]any)
	require.Contains(t, metrics, "uptime")
	require.Contains(t, metrics, "goroutines")
	require.Contains(t, metrics, "active_connections")
	require.Contains(t, metrics, "total_connections")
	require.Equal(t, 0, metrics["active_users"])
	require.Equal(t, 2, metrics["total_users"])
	require.Contains(t, metrics, "inbound_speed")
	require.Contains(t, metrics, "outbound_speed")
	require.Equal(t, false, metrics["kernel_status"])
	require.Equal(t, map[string]any{"success": uint64(3), "failure": uint64(1)}, metrics["api"])
	require.Equal(t, map[string]any{"enabled": true, "connected": true}, metrics["ws"])

	wsStatus := service.buildWebSocketStatus(managedNode)
	require.NotContains(t, wsStatus, "status")
	require.NotContains(t, wsStatus, "traffic")
	require.Contains(t, wsStatus, "uptime")
	require.Contains(t, wsStatus, "inbound_speed")
	require.Contains(t, wsStatus, "outbound_speed")
}

func TestHandshakeUsesPost(t *testing.T) {
	var method string
	var authHeader string
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		method = request.Method
		authHeader = request.Header.Get("Authorization")
		_, _ = writer.Write([]byte(`{"websocket":{"enabled":true,"ws_url":"ws://127.0.0.1/ws"}}`))
	}))
	defer server.Close()

	service := &Service{}
	managedNode := &node{
		options: option.XboardNodeOptions{NodeID: 1},
		panel: &panel{
			options: option.XboardPanelOptions{
				URL:   server.URL,
				Token: "token",
			},
			client: server.Client(),
		},
	}
	result, err := service.handshake(t.Context(), managedNode)
	require.NoError(t, err)
	require.Equal(t, http.MethodPost, method)
	require.Equal(t, "Bearer token", authHeader)
	require.True(t, result.enabled)
	require.Equal(t, "ws://127.0.0.1/ws", result.url)
}

// The node_type enum published in the JSON schema must match what the service
// can actually build an inbound for.
func TestNodeTypeEnumMatchesSupportedInbounds(t *testing.T) {
	field, found := reflect.TypeFor[option.XboardNodeOptions]().FieldByName("NodeType")
	require.True(t, found)
	enumTag := field.Tag.Get("enum")
	require.NotEmpty(t, enumTag)
	for enumValue := range strings.SplitSeq(enumTag, ",") {
		t.Run(enumValue, func(t *testing.T) {
			_, err := defaultInboundOptions(nodeType(enumValue), "", "")
			require.NoError(t, err)
		})
	}
}

type countingRoundTripper struct {
	transport http.RoundTripper
	requests  atomic.Int64
}

func (t *countingRoundTripper) RoundTrip(request *http.Request) (*http.Response, error) {
	t.requests.Add(1)
	return t.transport.RoundTrip(request)
}

// The WebSocket handshake must go through the panel client, so it shares its
// resolver, detour and TLS settings instead of using http.DefaultClient.
func TestRunWebSocketDialsWithPanelClient(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/api/v2/server/handshake":
			_, _ = writer.Write([]byte(`{"websocket":{"enabled":true,"ws_url":"ws://` + request.Host + `/ws"}}`))
		case "/ws":
			if request.URL.Query().Get("sync_mode") != "notify" {
				writer.WriteHeader(http.StatusBadRequest)
				return
			}
			conn, err := websocket.Accept(writer, request, nil)
			if err != nil {
				return
			}
			defer conn.Close(websocket.StatusNormalClosure, "")
			if err = conn.Write(request.Context(), websocket.MessageText, []byte(`{"event":"auth.success","data":{"padding":"`+strings.Repeat("a", 64<<10)+`"}}`)); err != nil {
				return
			}
			<-request.Context().Done()
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	transport := &countingRoundTripper{transport: server.Client().Transport}
	service := newTestService(&stubInboundManager{})
	managedNode := &node{
		options: option.XboardNodeOptions{Inbound: "in", Panel: "panel", NodeID: 1},
		panel: &panel{
			options: option.XboardPanelOptions{
				URL:   server.URL,
				Token: "token",
			},
			client: &http.Client{Transport: transport},
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		errCh <- service.runWebSocket(ctx, managedNode)
	}()

	require.Eventually(t, managedNode.wsConnected.Load, 5*time.Second, 10*time.Millisecond)
	require.EqualValues(t, 2, transport.requests.Load(), "handshake and websocket dial must both use the panel client")
	cancel()
	select {
	case err := <-errCh:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("runWebSocket did not return after cancel")
	}
}

func TestBuildInboundOptionsRejectsUnsupported(t *testing.T) {
	template := option.Inbound{
		Type:    C.TypeTun,
		Tag:     "tun-in",
		Options: &option.TunInboundOptions{},
	}
	_, err := buildInboundOptions(template, "", "", nil, nil, map[string]any{}, nil)
	require.Error(t, err)
}

func TestBuildInboundOptionsRejectsMissingType(t *testing.T) {
	template := option.Inbound{
		Tag: "xboard/main/1",
	}
	_, err := buildInboundOptions(template, "", "", nil, nil, map[string]any{}, nil)
	require.ErrorContains(t, err, "missing xboard inbound type")
}

func TestBuildInboundOptionsListenUnix(t *testing.T) {
	template := option.Inbound{
		Type: C.TypeTrojan,
		Tag:  "trojan-in",
	}
	result, err := buildInboundOptions(template, "", "/run/sing-box/trojan.sock", nil, nil, map[string]any{
		"protocol":    "trojan",
		"server_port": float64(443),
	}, []xboardUser{
		{ID: 1001, UUID: "00000000-0000-0000-0000-000000000001"},
	})
	require.NoError(t, err)
	options := result.Options.(*option.TrojanInboundOptions)
	require.Equal(t, "/run/sing-box/trojan.sock", options.ListenUnix)
	// server_port is advertised to clients only, it must not reach the listener.
	require.Zero(t, options.ListenPort)
	require.Nil(t, options.Listen)
	require.NoError(t, options.CheckListenUnix())
}

func TestBuildInboundOptionsListenUnixVMess(t *testing.T) {
	template := option.Inbound{
		Type: C.TypeVMess,
		Tag:  "vmess-in",
	}
	result, err := buildInboundOptions(template, "", "/run/sing-box/vmess.sock", nil, nil, map[string]any{
		"protocol":    "vmess",
		"server_port": float64(443),
	}, []xboardUser{
		{ID: 1001, UUID: "00000000-0000-0000-0000-000000000001"},
	})
	require.NoError(t, err)
	options := result.Options.(*option.VMessInboundOptions)
	require.Equal(t, "/run/sing-box/vmess.sock", options.ListenUnix)
	require.Zero(t, options.ListenPort)
	require.NoError(t, options.CheckListenUnix())
}

func TestBuildInboundOptionsPanelListen(t *testing.T) {
	template := option.Inbound{Type: C.TypeTrojan, Tag: "trojan-in"}
	users := []xboardUser{{ID: 1001, UUID: "00000000-0000-0000-0000-000000000001"}}

	result, err := buildInboundOptions(template, "", "", nil, nil, map[string]any{
		"protocol":    "trojan",
		"listen_ip":   "127.0.0.1",
		"server_port": float64(443),
	}, users)
	require.NoError(t, err)
	options := result.Options.(*option.TrojanInboundOptions)
	require.Equal(t, netip.MustParseAddr("127.0.0.1"), netip.Addr(*options.Listen))
	require.Equal(t, uint16(443), options.ListenPort)
	require.Empty(t, options.ListenUnix)

	result, err = buildInboundOptions(template, "", "", nil, nil, map[string]any{
		"protocol":    "trojan",
		"listen_unix": nil,
		"server_port": float64(443),
	}, users)
	require.NoError(t, err)
	options = result.Options.(*option.TrojanInboundOptions)
	require.Equal(t, netip.IPv6Unspecified(), netip.Addr(*options.Listen))
	require.Empty(t, options.ListenUnix)

	result, err = buildInboundOptions(template, "", "", nil, nil, map[string]any{
		"protocol":    "trojan",
		"listen_ip":   "::",
		"listen_unix": "/run/sing-box/panel.sock",
		"server_port": float64(443),
	}, users)
	require.NoError(t, err)
	options = result.Options.(*option.TrojanInboundOptions)
	require.Equal(t, "/run/sing-box/panel.sock", options.ListenUnix)
	require.Zero(t, options.ListenPort)
	require.Nil(t, options.Listen)

	_, err = buildInboundOptions(template, "", "", nil, nil, map[string]any{
		"protocol":  "trojan",
		"listen_ip": "not-an-address",
	}, users)
	require.ErrorContains(t, err, "parse xboard listen")
}

func TestBuildInboundOptionsLocalListenOverridesPanel(t *testing.T) {
	template := option.Inbound{Type: C.TypeTrojan, Tag: "trojan-in"}
	users := []xboardUser{{ID: 1001, UUID: "00000000-0000-0000-0000-000000000001"}}
	config := map[string]any{
		"protocol":    "trojan",
		"listen_ip":   "::",
		"listen_unix": "/run/sing-box/panel.sock",
		"server_port": float64(443),
	}

	result, err := buildInboundOptions(template, "127.0.0.1", "", nil, nil, config, users)
	require.NoError(t, err)
	options := result.Options.(*option.TrojanInboundOptions)
	require.Equal(t, netip.MustParseAddr("127.0.0.1"), netip.Addr(*options.Listen))
	require.Equal(t, uint16(443), options.ListenPort)
	require.Empty(t, options.ListenUnix)

	result, err = buildInboundOptions(template, "", "/run/sing-box/local.sock", nil, nil, config, users)
	require.NoError(t, err)
	options = result.Options.(*option.TrojanInboundOptions)
	require.Equal(t, "/run/sing-box/local.sock", options.ListenUnix)
	require.Nil(t, options.Listen)
}

func TestReloadNodeRejectsDuplicatePanelListenUnix(t *testing.T) {
	manager := &stubInboundManager{}
	service := newTestService(manager)
	newNode := func(tag string, nodeID int) *node {
		return &node{
			options:  option.XboardNodeOptions{Inbound: tag, Panel: "panel", NodeID: nodeID},
			template: option.Inbound{Type: C.TypeTrojan, Tag: tag},
			config: map[string]any{
				"protocol":    "trojan",
				"listen_unix": "/run/sing-box/shared.sock",
				"server_port": float64(443),
			},
			users: []xboardUser{{ID: 1001, UUID: "trojan-password"}},
		}
	}
	first := newNode("first", 1)
	second := newNode("second", 2)
	service.nodes = []*node{first, second}

	require.NoError(t, service.reloadNode(context.Background(), first))
	require.ErrorContains(t, service.reloadNode(context.Background(), second), "duplicate xboard listen_unix")
	require.Equal(t, 1, manager.creates)
	require.False(t, manager.exists["second"])

	first.users = nil
	require.NoError(t, service.reloadNode(context.Background(), first))
	require.NoError(t, service.reloadNode(context.Background(), second))
	require.True(t, manager.exists["second"])
}

func TestDefaultInboundOptionsRejectsListenUnixForUnsupportedType(t *testing.T) {
	for _, inboundType := range []string{C.TypeShadowsocks, C.TypeVLESS, C.TypeHysteria2, C.TypeTUIC, C.TypeNaive} {
		_, err := defaultInboundOptions(inboundType, "", "/run/sing-box/node.sock")
		require.ErrorContains(t, err, "listen_unix is not supported by xboard inbound type", inboundType)
	}
}

func TestBuildInboundOptionsServiceManagedShadowsocks(t *testing.T) {
	template := option.Inbound{
		Type: C.TypeShadowsocks,
		Tag:  "ss-in",
	}
	result, err := buildInboundOptions(template, "127.0.0.1", "", nil, nil, map[string]any{
		"protocol":    "shadowsocks",
		"server_port": float64(10001),
		"cipher":      "2022-blake3-aes-128-gcm",
		"server_key":  "1234567890abcdef",
	}, []xboardUser{
		{ID: 1001, UUID: "00000000-0000-0000-0000-000000000001"},
	})
	require.NoError(t, err)
	options := result.Options.(*option.ShadowsocksInboundOptions)
	require.Equal(t, "2022-blake3-aes-128-gcm", options.Method)
	require.Equal(t, "MTIzNDU2Nzg5MGFiY2RlZg==", options.Password)
	require.Equal(t, uint16(10001), options.ListenPort)
	require.Equal(t, []option.ShadowsocksUser{{
		Name:     "1001",
		Password: "MDAwMDAwMDAtMDAwMC0wMA==",
	}}, options.Users)
}

func TestBuildInboundOptionsServiceManagedTrojanTLS(t *testing.T) {
	template := option.Inbound{
		Tag: "trojan-in",
	}
	result, err := buildInboundOptions(template, "", "", nil, nil, map[string]any{
		"protocol":    "trojan",
		"server_port": float64(443),
		"tls":         float64(1),
		"tls_settings": map[string]any{
			"server_name":    "example.com",
			"allow_insecure": true,
		},
		"cert_config": map[string]any{
			"cert_path": "/etc/ssl/fullchain.pem",
			"key_path":  "/etc/ssl/private.key",
		},
	}, []xboardUser{
		{ID: 1002, UUID: "trojan-password"},
	})
	require.NoError(t, err)
	options := result.Options.(*option.TrojanInboundOptions)
	require.Equal(t, uint16(443), options.ListenPort)
	require.NotNil(t, options.TLS)
	require.True(t, options.TLS.Enabled)
	require.Equal(t, "example.com", options.TLS.ServerName)
	require.True(t, options.TLS.Insecure)
	require.Equal(t, "/etc/ssl/fullchain.pem", options.TLS.CertificatePath)
	require.Equal(t, "/etc/ssl/private.key", options.TLS.KeyPath)
	require.Equal(t, []option.TrojanUser{{
		Name:     "1002",
		Password: "trojan-password",
	}}, options.Users)
}

func TestBuildInboundOptionsServiceManagedTrojanManualTLS(t *testing.T) {
	template := option.Inbound{
		Type: C.TypeTrojan,
		Tag:  "trojan-in",
	}
	result, err := buildInboundOptions(template, "", "", &option.InboundTLSOptions{
		Enabled:         true,
		ServerName:      "manual.example.com",
		CertificatePath: "/manual/fullchain.pem",
		KeyPath:         "/manual/private.key",
	}, nil, map[string]any{
		"protocol":    "trojan",
		"server_port": float64(443),
	}, []xboardUser{
		{ID: 1002, UUID: "trojan-password"},
	})
	require.NoError(t, err)
	options := result.Options.(*option.TrojanInboundOptions)
	require.NotNil(t, options.TLS)
	require.True(t, options.TLS.Enabled)
	require.Equal(t, "manual.example.com", options.TLS.ServerName)
	require.Equal(t, "/manual/fullchain.pem", options.TLS.CertificatePath)
	require.Equal(t, "/manual/private.key", options.TLS.KeyPath)
	require.Equal(t, []option.TrojanUser{{
		Name:     "1002",
		Password: "trojan-password",
	}}, options.Users)
}

func TestBuildInboundOptionsServiceManagedTrojanManualTLSKeepsCertificateProvider(t *testing.T) {
	template := option.Inbound{
		Type: C.TypeTrojan,
		Tag:  "trojan-in",
	}
	result, err := buildInboundOptions(template, "", "", &option.InboundTLSOptions{
		Enabled:    true,
		ServerName: "manual.example.com",
		ALPN:       []string{"h2", "http/1.1"},
		MinVersion: "1.2",
		CertificateProvider: &option.CertificateProviderOptions{
			Tag: "my-cert",
		},
	}, nil, map[string]any{
		"protocol":    "trojan",
		"server_port": float64(443),
		"tls":         float64(1),
		"tls_settings": map[string]any{
			"server_name":    "panel.example.com",
			"allow_insecure": true,
		},
		"cert_config": map[string]any{
			"cert_path": "/etc/ssl/fullchain.pem",
			"key_path":  "/etc/ssl/private.key",
		},
	}, []xboardUser{
		{ID: 1002, UUID: "trojan-password"},
	})
	require.NoError(t, err)
	options := result.Options.(*option.TrojanInboundOptions)
	require.NotNil(t, options.TLS)
	require.True(t, options.TLS.Enabled)
	require.Equal(t, "manual.example.com", options.TLS.ServerName)
	require.Equal(t, []string{"h2", "http/1.1"}, []string(options.TLS.ALPN))
	require.Equal(t, "1.2", options.TLS.MinVersion)
	require.NotNil(t, options.TLS.CertificateProvider)
	require.Equal(t, "my-cert", options.TLS.CertificateProvider.Tag)
	require.Empty(t, options.TLS.CertificatePath)
	require.Empty(t, options.TLS.KeyPath)
	require.False(t, options.TLS.Insecure)
}

func TestBuildInboundOptionsServiceManagedTrojanManualTransport(t *testing.T) {
	template := option.Inbound{
		Type: C.TypeTrojan,
		Tag:  "trojan-in",
	}
	result, err := buildInboundOptions(template, "", "", nil, &option.V2RayTransportOptions{
		Type: C.V2RayTransportTypeWebsocket,
		WebsocketOptions: option.V2RayWebsocketOptions{
			Path: "/flare/mqtt",
		},
	}, map[string]any{
		"protocol":    "trojan",
		"server_port": float64(443),
	}, []xboardUser{
		{ID: 1002, UUID: "trojan-password"},
	})
	require.NoError(t, err)
	options := result.Options.(*option.TrojanInboundOptions)
	require.NotNil(t, options.Transport)
	require.Equal(t, C.V2RayTransportTypeWebsocket, options.Transport.Type)
	require.Equal(t, "/flare/mqtt", options.Transport.WebsocketOptions.Path)
}

func TestBuildInboundOptionsServiceManagedTrojanXboardTransport(t *testing.T) {
	template := option.Inbound{
		Type: C.TypeTrojan,
		Tag:  "trojan-in",
	}
	result, err := buildInboundOptions(template, "", "", nil, nil, map[string]any{
		"protocol":    "trojan",
		"server_port": float64(443),
		"network":     "ws",
		"networkSettings": map[string]any{
			"path": "/flare/mqtt",
		},
	}, []xboardUser{
		{ID: 1002, UUID: "trojan-password"},
	})
	require.NoError(t, err)
	options := result.Options.(*option.TrojanInboundOptions)
	require.NotNil(t, options.Transport)
	require.Equal(t, C.V2RayTransportTypeWebsocket, options.Transport.Type)
	require.Equal(t, "/flare/mqtt", options.Transport.WebsocketOptions.Path)
}

func TestBuildInboundOptionsServiceManagedTrojanXboardHTTPTransport(t *testing.T) {
	template := option.Inbound{
		Type: C.TypeTrojan,
		Tag:  "trojan-in",
	}
	result, err := buildInboundOptions(template, "", "", nil, nil, map[string]any{
		"protocol":    "trojan",
		"server_port": float64(443),
		"network":     "h2",
		"networkSettings": map[string]any{
			"path": "/h2",
			"host": []any{"example.com"},
		},
	}, []xboardUser{
		{ID: 1002, UUID: "trojan-password"},
	})
	require.NoError(t, err)
	options := result.Options.(*option.TrojanInboundOptions)
	require.NotNil(t, options.Transport)
	require.Equal(t, C.V2RayTransportTypeHTTP, options.Transport.Type)
	require.Equal(t, "/h2", options.Transport.HTTPOptions.Path)
	require.Equal(t, []string{"example.com"}, []string(options.Transport.HTTPOptions.Host))
}

func TestBuildInboundOptionsServiceManagedTrojanXboardQUICTransport(t *testing.T) {
	template := option.Inbound{
		Type: C.TypeTrojan,
		Tag:  "trojan-in",
	}
	result, err := buildInboundOptions(template, "", "", nil, nil, map[string]any{
		"protocol":    "trojan",
		"server_port": float64(443),
		"network":     "quic",
	}, []xboardUser{
		{ID: 1002, UUID: "trojan-password"},
	})
	require.NoError(t, err)
	options := result.Options.(*option.TrojanInboundOptions)
	require.NotNil(t, options.Transport)
	require.Equal(t, C.V2RayTransportTypeQUIC, options.Transport.Type)
}

type stubInboundManager struct {
	exists    map[string]bool
	removed   []string
	creates   int
	createErr error
}

func (m *stubInboundManager) Get(tag string) (adapter.Inbound, bool) {
	return nil, m.exists[tag]
}

func (m *stubInboundManager) Remove(tag string) error {
	if !m.exists[tag] {
		return os.ErrInvalid
	}
	delete(m.exists, tag)
	m.removed = append(m.removed, tag)
	return nil
}

func (m *stubInboundManager) Create(_ context.Context, _ adapter.Router, _ log.ContextLogger, tag string, _ string, _ any) error {
	m.creates++
	if m.createErr != nil {
		return m.createErr
	}
	if m.exists == nil {
		m.exists = make(map[string]bool)
	}
	m.exists[tag] = true
	return nil
}

func newTestService(manager inboundController) *Service {
	return &Service{
		ctx:            context.Background(),
		logger:         log.NewNOPFactory().Logger(),
		inboundManager: manager,
		tracker:        newTrafficTracker(),
	}
}

func newTestCacheFile(t *testing.T) adapter.CacheFile {
	t.Helper()
	cacheFile := cachefile.New(context.Background(), log.NewNOPFactory().Logger(), option.CacheFileOptions{
		Enabled: true,
		Path:    filepath.Join(t.TempDir(), "cache.db"),
	})
	scope := adapter.NewScope(context.Background(), log.NewNOPFactory().Logger())
	require.NoError(t, cacheFile.Start(adapter.StartStateInitialize, scope))
	t.Cleanup(func() {
		require.NoError(t, scope.Close())
	})
	return cacheFile
}

func newCachingTestService(t *testing.T, manager inboundController, cacheFile adapter.CacheFile) *Service {
	t.Helper()
	service := newTestService(manager)
	service.cacheFile = cacheFile
	service.cacheMaxAge = defaultCacheMaxAge
	return service
}

func testCachedNodeOptions() option.XboardNodeOptions {
	return option.XboardNodeOptions{Inbound: "in", Panel: "panel", NodeID: 1}
}

func testCachedNode() *node {
	return &node{
		options:    testCachedNodeOptions(),
		template:   option.Inbound{Type: C.TypeTrojan, Tag: "in"},
		config:     map[string]any{"protocol": "trojan", "server_port": float64(443)},
		users:      []xboardUser{{ID: 1001, UUID: "trojan-password"}},
		configETag: `"config-v1"`,
		usersETag:  `"users-v1"`,
	}
}

func TestRestoreNodeFromCache(t *testing.T) {
	cacheFile := newTestCacheFile(t)
	source := testCachedNode()
	newCachingTestService(t, &stubInboundManager{}, cacheFile).saveNodeCache(source, true)

	manager := &stubInboundManager{}
	service := newCachingTestService(t, manager, cacheFile)
	restored := &node{options: testCachedNodeOptions(), template: option.Inbound{Type: C.TypeTrojan, Tag: "in"}}
	require.True(t, service.restoreNode(restored))

	// the inbound must be listening without any panel round trip
	require.Equal(t, 1, manager.creates)
	require.True(t, manager.exists["in"])
	require.Equal(t, source.config, restored.config)
	require.Equal(t, source.users, restored.users)
	// ETags come back too, so the background sync can be answered with 304
	require.Equal(t, source.configETag, restored.configETag)
	require.Equal(t, source.usersETag, restored.usersETag)
}

func TestRestoreNodeWithoutCacheFile(t *testing.T) {
	manager := &stubInboundManager{}
	service := newTestService(manager)
	require.False(t, service.restoreNode(testCachedNode()))
	require.Zero(t, manager.creates)
}

func TestRestoreNodeIgnoresExpiredCache(t *testing.T) {
	cacheFile := newTestCacheFile(t)
	content, err := json.Marshal(cachedNode{
		Panel:  "panel",
		NodeID: 1,
		Users:  []xboardUser{{ID: 1001, UUID: "trojan-password"}},
	})
	require.NoError(t, err)
	require.NoError(t, cacheFile.SaveXboardNode("in", &adapter.SavedBinary{
		Content:     content,
		LastUpdated: time.Now().Add(-defaultCacheMaxAge - time.Hour),
	}))

	manager := &stubInboundManager{}
	service := newCachingTestService(t, manager, cacheFile)
	managedNode := &node{options: testCachedNodeOptions(), template: option.Inbound{Type: C.TypeTrojan, Tag: "in"}}
	require.False(t, service.restoreNode(managedNode))
	require.Zero(t, manager.creates)
	require.Empty(t, managedNode.configETag)
}

func TestRestoreNodeRollsBackWhenInboundFails(t *testing.T) {
	cacheFile := newTestCacheFile(t)
	newCachingTestService(t, &stubInboundManager{}, cacheFile).saveNodeCache(testCachedNode(), true)

	manager := &stubInboundManager{createErr: os.ErrPermission}
	service := newCachingTestService(t, manager, cacheFile)
	managedNode := &node{options: testCachedNodeOptions(), template: option.Inbound{Type: C.TypeTrojan, Tag: "in"}}
	require.False(t, service.restoreNode(managedNode))

	// leftover ETags would make the fallback fetch take the 304 branch and skip
	// a node that never came up
	require.Empty(t, managedNode.configETag)
	require.Empty(t, managedNode.usersETag)
	require.Nil(t, managedNode.config)
	require.Nil(t, managedNode.users)
	require.True(t, managedNode.cacheSavedAt.IsZero())
}

func TestDecodeCachedNode(t *testing.T) {
	valid := cachedNode{
		Panel:      "panel",
		NodeID:     1,
		ConfigETag: `"config-v1"`,
		UsersETag:  `"users-v1"`,
		Config:     map[string]any{"protocol": "trojan", "pull_interval": 9, "report_ack": true},
		Users:      []xboardUser{{ID: 1001, UUID: "trojan-password"}},
	}
	content, err := json.Marshal(valid)
	require.NoError(t, err)
	emptyUsers, err := json.Marshal(cachedNode{Panel: "panel", NodeID: 1})
	require.NoError(t, err)
	saved := func(content []byte, age time.Duration) *adapter.SavedBinary {
		return &adapter.SavedBinary{Content: content, LastUpdated: time.Now().Add(-age)}
	}

	cached, loaded := decodeCachedNode(saved(content, time.Minute), defaultCacheMaxAge, "panel", 1)
	require.True(t, loaded)
	require.Equal(t, valid.Users, cached.Users)
	require.Equal(t, map[string]any{"protocol": "trojan"}, cached.Config)
	require.Equal(t, int64(9), cached.Control.Policy.Pull)
	require.True(t, cached.Control.Capabilities.Ack)
	require.Equal(t, valid.ConfigETag, cached.ConfigETag)
	require.Equal(t, valid.UsersETag, cached.UsersETag)

	for _, testCase := range []struct {
		name   string
		saved  *adapter.SavedBinary
		maxAge time.Duration
		panel  string
		nodeID int
	}{
		{"missing", nil, defaultCacheMaxAge, "panel", 1},
		{"expired", saved(content, defaultCacheMaxAge+time.Hour), defaultCacheMaxAge, "panel", 1},
		{"other panel", saved(content, time.Minute), defaultCacheMaxAge, "other", 1},
		{"other node", saved(content, time.Minute), defaultCacheMaxAge, "panel", 2},
		{"no users", saved(emptyUsers, time.Minute), defaultCacheMaxAge, "panel", 1},
		{"corrupted", saved([]byte("{invalid"), time.Minute), defaultCacheMaxAge, "panel", 1},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			_, loaded := decodeCachedNode(testCase.saved, testCase.maxAge, testCase.panel, testCase.nodeID)
			require.False(t, loaded)
		})
	}

	// a non-positive max age disables expiry entirely
	_, loaded = decodeCachedNode(saved(content, 10*365*24*time.Hour), 0, "panel", 1)
	require.True(t, loaded)
}

func TestSaveNodeCacheThrottlesUnchangedSnapshots(t *testing.T) {
	cacheFile := newTestCacheFile(t)
	service := newCachingTestService(t, &stubInboundManager{}, cacheFile)
	managedNode := testCachedNode()

	service.saveNodeCache(managedNode, true)
	firstSaved := managedNode.cacheSavedAt
	require.False(t, firstSaved.IsZero())
	require.NotNil(t, cacheFile.LoadXboardNode("in"))

	service.saveNodeCache(managedNode, false)
	require.Equal(t, firstSaved, managedNode.cacheSavedAt)

	// an unchanged snapshot still refreshes its timestamp once it gets old, so a
	// panel answering 304 for hours does not let the cache age out
	stale := time.Now().Add(-cacheTouchInterval - time.Minute)
	managedNode.cacheSavedAt = stale
	service.saveNodeCache(managedNode, false)
	require.True(t, managedNode.cacheSavedAt.After(stale))
}

func TestSaveNodeCacheInvalidatesWhenPanelDropsAllUsers(t *testing.T) {
	cacheFile := newTestCacheFile(t)
	service := newCachingTestService(t, &stubInboundManager{}, cacheFile)
	managedNode := testCachedNode()
	service.saveNodeCache(managedNode, true)
	require.NotNil(t, cacheFile.LoadXboardNode("in"))

	// the panel dropped every user, which removes the inbound: the stale snapshot
	// must be overwritten, or the node would come back to life on the next restart
	managedNode.users = nil
	service.saveNodeCache(managedNode, true)
	_, loaded := decodeCachedNode(cacheFile.LoadXboardNode("in"), defaultCacheMaxAge, "panel", 1)
	require.False(t, loaded)

	manager := &stubInboundManager{}
	restored := &node{options: testCachedNodeOptions(), template: option.Inbound{Type: C.TypeTrojan, Tag: "in"}}
	require.False(t, newCachingTestService(t, manager, cacheFile).restoreNode(restored))
	require.Zero(t, manager.creates)
}

func TestTrafficTrackerRestoreAliveAfterFailedReport(t *testing.T) {
	tracker := newTrafficTracker()
	tracker.register("in", "panel", 1)
	_, _, _, lease, allowed := tracker.prepareUser("in", "1001", "192.0.2.1")
	require.True(t, allowed)
	lease.release()
	snapshot := tracker.takeAlive("in")
	require.Equal(t, map[int][]string{1001: {}}, snapshot)
	tracker.restoreAlive("in", snapshot)
	require.Equal(t, snapshot, tracker.takeAlive("in"))
	tracker.restoreAlive("in", snapshot)
	tracker.prepareUser("in", "1001", "192.0.2.2")
	require.Equal(t, map[int][]string{1001: {"192.0.2.2"}}, tracker.takeAlive("in"))
}

func TestReloadNodeWithoutUsersRemovesInbound(t *testing.T) {
	manager := &stubInboundManager{exists: map[string]bool{"in": true}}
	service := newTestService(manager)
	managedNode := &node{
		options:  option.XboardNodeOptions{Inbound: "in", Panel: "panel", NodeID: 1},
		template: option.Inbound{Type: C.TypeNaive, Tag: "in"},
		config:   map[string]any{"server_port": float64(443)},
	}
	require.NoError(t, service.reloadNode(context.Background(), managedNode))
	require.Equal(t, []string{"in"}, manager.removed)
	require.Zero(t, manager.creates)
	require.False(t, manager.exists["in"])

	require.NoError(t, service.reloadNodeUsers(context.Background(), managedNode))
	require.Zero(t, manager.creates)

	managedNode.users = []xboardUser{{ID: 1001, UUID: "uuid"}}
	require.NoError(t, service.reloadNodeUsers(context.Background(), managedNode))
	require.Equal(t, 1, manager.creates)
	require.True(t, manager.exists["in"])
}

func TestReloadNodeRemovesExistingInboundBeforeCreate(t *testing.T) {
	manager := &stubInboundManager{exists: map[string]bool{"in": true}}
	service := newTestService(manager)
	managedNode := &node{
		options:  option.XboardNodeOptions{Inbound: "in", Panel: "panel", NodeID: 1},
		template: option.Inbound{Type: C.TypeTrojan, Tag: "in"},
		config:   map[string]any{"server_port": float64(443)},
		users:    []xboardUser{{ID: 1001, UUID: "trojan-password"}},
	}
	require.NoError(t, service.reloadNode(context.Background(), managedNode))
	require.Equal(t, []string{"in"}, manager.removed)
	require.Equal(t, 1, manager.creates)
	require.True(t, manager.exists["in"])
}

func TestSyncNodeRetriesReloadAfterFailure(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		var etag, body string
		switch request.URL.Path {
		case "/api/v2/server/config":
			etag = `"config-v1"`
			body = `{"protocol":"trojan","server_port":443}`
		case "/api/v2/server/user":
			etag = `"users-v1"`
			body = `{"users":[{"id":1001,"uuid":"trojan-password"}]}`
		default:
			writer.WriteHeader(http.StatusNotFound)
			return
		}
		if request.Header.Get("If-None-Match") == etag {
			writer.WriteHeader(http.StatusNotModified)
			return
		}
		writer.Header().Set("ETag", etag)
		_, _ = writer.Write([]byte(body))
	}))
	defer server.Close()

	manager := &stubInboundManager{createErr: errors.New("address already in use")}
	service := newTestService(manager)
	managedNode := &node{
		options:  option.XboardNodeOptions{Inbound: "in", Panel: "panel", NodeID: 1},
		template: option.Inbound{Type: C.TypeTrojan, Tag: "in"},
		panel: &panel{
			options: option.XboardPanelOptions{
				URL:   server.URL,
				Token: "token",
			},
			client: server.Client(),
		},
	}

	require.Error(t, service.syncNode(context.Background(), managedNode, true))
	require.Equal(t, 1, manager.creates)
	require.True(t, managedNode.pendingReload)
	require.Equal(t, `"config-v1"`, managedNode.configETag)
	require.Equal(t, `"users-v1"`, managedNode.usersETag)

	// both endpoints answer 304 now, but the failed reload must be retried
	manager.createErr = nil
	require.NoError(t, service.syncNode(context.Background(), managedNode, false))
	require.Equal(t, 2, manager.creates)
	require.False(t, managedNode.pendingReload)

	require.NoError(t, service.syncNode(context.Background(), managedNode, false))
	require.Equal(t, 2, manager.creates)
}

func TestSyncNodeSkipsReloadWhenContentUnchangedWithoutETag(t *testing.T) {
	configBody := `{"protocol":"trojan","server_port":443}`
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/api/v2/server/config":
			_, _ = writer.Write([]byte(configBody))
		case "/api/v2/server/user":
			_, _ = writer.Write([]byte(`{"users":[{"id":1001,"uuid":"trojan-password"}]}`))
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	manager := &stubInboundManager{}
	service := newTestService(manager)
	managedNode := &node{
		options:  option.XboardNodeOptions{Inbound: "in", Panel: "panel", NodeID: 1},
		template: option.Inbound{Type: C.TypeTrojan, Tag: "in"},
		panel: &panel{
			options: option.XboardPanelOptions{
				URL:   server.URL,
				Token: "token",
			},
			client: server.Client(),
		},
	}

	require.NoError(t, service.syncNode(context.Background(), managedNode, true))
	require.Equal(t, 1, manager.creates)

	require.NoError(t, service.syncNode(context.Background(), managedNode, false))
	require.NoError(t, service.syncNode(context.Background(), managedNode, false))
	require.Equal(t, 1, manager.creates)

	configBody = `{"protocol":"trojan","server_port":8443}`
	require.NoError(t, service.syncNode(context.Background(), managedNode, false))
	require.Equal(t, 2, manager.creates)
}

func TestSyncRejectsMissingLists(t *testing.T) {
	var body atomic.Value
	body.Store("{}")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v2/server/config" {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		_, _ = w.Write([]byte(body.Load().(string)))
	}))
	defer server.Close()
	manager := &stubInboundManager{}
	s := newTestService(manager)
	n := testCachedNode()
	n.panel = &panel{options: option.XboardPanelOptions{URL: server.URL}, client: server.Client()}
	require.NoError(t, s.reloadNode(t.Context(), n))
	for _, response := range []string{"{}", "null", `{"nodes":null,"users":null}`} {
		body.Store(response)
		require.Error(t, s.syncNode(t.Context(), n, false))
		require.True(t, manager.exists["in"])
		_, _, err := s.fetchMachineNodes(t.Context(), n.panel)
		require.Error(t, err)
	}
	body.Store(`{"nodes":[],"users":[]}`)
	require.NoError(t, s.syncNode(t.Context(), n, false))
	require.False(t, manager.exists["in"])
	nodes, changed, err := s.fetchMachineNodes(t.Context(), n.panel)
	require.NoError(t, err)
	require.True(t, changed)
	require.Empty(t, nodes)
}

type portCheckingManager struct {
	stubInboundManager
	last *option.TrojanInboundOptions
}

func (m *portCheckingManager) Create(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, protocol string, options any) error {
	inbound := options.(*option.TrojanInboundOptions)
	if inbound.ListenPort == 8443 {
		return errors.New("address already in use")
	}
	m.last = inbound
	return m.stubInboundManager.Create(ctx, router, logger, tag, protocol, options)
}

func TestReloadRestoresListenerWithCurrentUsers(t *testing.T) {
	manager := &portCheckingManager{}
	s := newTestService(manager)
	n := testCachedNode()
	require.NoError(t, s.reloadNode(t.Context(), n))
	n.config = map[string]any{"protocol": "trojan", "server_port": 8443}
	n.users = []xboardUser{{ID: 2, UUID: "new-password"}}
	require.ErrorContains(t, s.reloadNode(t.Context(), n), "address already in use")
	require.True(t, manager.exists["in"])
	require.EqualValues(t, 443, manager.last.ListenPort)
	require.Equal(t, "new-password", manager.last.Users[0].Password)
}

func TestWebSocketCoalescesUserNotifications(t *testing.T) {
	var configs, users atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/server/config":
			configs.Add(1)
		case "/api/v2/server/user":
			users.Add(1)
		}
		w.WriteHeader(http.StatusNotModified)
	}))
	defer server.Close()
	s := newTestService(&stubInboundManager{})
	n := testCachedNode()
	n.panel = &panel{options: option.XboardPanelOptions{URL: server.URL}, client: server.Client()}
	for range 20 {
		s.scheduleNodeSync(t.Context(), n, "sync.user.delta")
	}
	require.Eventually(t, func() bool {
		n.eventAccess.Lock()
		defer n.eventAccess.Unlock()
		return !n.syncScheduled
	}, time.Second, time.Millisecond)
	require.EqualValues(t, 0, configs.Load())
	require.EqualValues(t, 1, users.Load())
}

func TestReportRetriesPersistedBatchAfterRestart(t *testing.T) {
	type request struct {
		Stream   string              `json:"report_stream"`
		Sequence int64               `json:"report_seq"`
		Traffic  map[string][2]int64 `json:"traffic"`
	}
	requests := make(chan request, 8)
	var attempt atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body request
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		requests <- body
		switch attempt.Add(1) {
		case 1:
			w.WriteHeader(http.StatusBadGateway)
		case 2:
			_, _ = w.Write([]byte(`{"data":true}`))
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"data": true, "report_stream": body.Stream, "report_seq": body.Sequence})
		}
	}))
	defer server.Close()
	ctx := filemanager.WithDefault(t.Context(), t.TempDir(), "", os.Getuid(), os.Getgid())
	open := func() *Service {
		s := newTestService(&stubInboundManager{})
		var err error
		s.journal, err = openTrafficJournal(ctx, "test")
		require.NoError(t, err)
		s.tracker.register("in", "panel", 1)
		return s
	}
	n := testCachedNode()
	n.panel = &panel{options: option.XboardPanelOptions{URL: server.URL}, client: server.Client()}
	n.control.Capabilities.Ack = true
	s := open()
	s.tracker.addTraffic("in", map[string][2]int64{"1001": {12, 34}})
	require.Error(t, s.reportNode(ctx, n))
	first := <-requests
	require.NotEmpty(t, first.Stream)
	require.EqualValues(t, 1, first.Sequence)
	s.tracker.addTraffic("in", map[string][2]int64{"1001": {5, 7}})
	require.ErrorContains(t, s.reportNode(ctx, n), "acknowledgement")
	require.Equal(t, first, <-requests)
	require.NoError(t, s.journal.db.Close())
	s = open()
	defer s.journal.db.Close()
	require.NoError(t, s.reportNode(ctx, n))
	require.Equal(t, first, <-requests)
	require.NoError(t, s.reportNode(ctx, n))
	second := <-requests
	require.Equal(t, first.Stream, second.Stream)
	require.Equal(t, first.Sequence+1, second.Sequence)
	require.Equal(t, map[string][2]int64{"1001": {5, 7}}, second.Traffic)
}

func TestSyncControlChangesWithoutReplacingInbound(t *testing.T) {
	configs := []string{
		`{"protocol":"trojan","server_port":443,"base_config":{"report_ack":true,"pull_interval":5,"push_interval":6}}`,
		`{"node_config":{"protocol":"trojan","server_port":443},"sync":{"pull_interval":11,"push_interval":12},"capabilities":{"report_ack":true,"report_parts":true}}`,
		`{"node_config":{"protocol":"trojan","server_port":8443},"sync":{},"capabilities":{}}`,
	}
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("config_format") != "2" || r.URL.Path != "/api/v2/server/config" {
			http.Error(w, "unexpected request", http.StatusBadRequest)
			return
		}
		_, _ = w.Write([]byte(configs[calls.Add(1)-1]))
	}))
	defer server.Close()
	manager := &stubInboundManager{}
	cache := newTestCacheFile(t)
	s := newCachingTestService(t, manager, cache)
	n := testCachedNode()
	n.panel = &panel{options: option.XboardPanelOptions{URL: server.URL, PushInterval: badoption.Duration(90 * time.Second)}, client: server.Client()}
	for index, pull := range []time.Duration{5 * time.Second, 11 * time.Second} {
		require.NoError(t, s.syncResources(t.Context(), n, syncConfig, index == 0))
		require.Equal(t, 1, manager.creates)
		duration, _ := n.schedule.poll.current()
		require.Equal(t, pull, duration)
		duration, _ = n.schedule.push.current()
		require.Equal(t, 90*time.Second, duration)
		require.True(t, n.control.Capabilities.Ack)
		require.Equal(t, index == 1, n.control.Capabilities.Parts)
		cached, ok := decodeCachedNode(cache.LoadXboardNode("in"), defaultCacheMaxAge, "panel", 1)
		require.True(t, ok)
		require.Equal(t, n.control, *cached.Control)
		require.Equal(t, testCachedNode().config, cached.Config)
	}
	require.NoError(t, s.syncResources(t.Context(), n, syncConfig, false))
	require.Equal(t, 2, manager.creates)
	duration, _ := n.schedule.poll.current()
	require.Equal(t, defaultInterval, duration)
}

func TestSplitReportRetriesOnlyUnacknowledgedParts(t *testing.T) {
	type request struct {
		reportReceipt
		Traffic map[string][2]int64 `json:"traffic"`
		Alive   map[int][]string    `json:"alive"`
		Parts   bool                `json:"report_parts"`
	}
	requests := make(chan request, 4)
	var attempt atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body request
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		requests <- body
		status := map[string]any{"ok": true}
		results := map[string]any{"status": status}
		switch attempt.Add(1) {
		case 1:
			results["traffic"] = map[string]any{"ok": false, "code": 409}
		case 2:
			results["traffic"] = map[string]any{"ok": true, "report_stream": body.Stream, "report_seq": body.Sequence + 1}
		case 3:
			results["traffic"] = map[string]any{"ok": true, "report_stream": body.Stream, "report_seq": body.Sequence}
			delete(results, "status")
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"results": results})
	}))
	defer server.Close()
	ctx := filemanager.WithDefault(t.Context(), t.TempDir(), "", os.Getuid(), os.Getgid())
	s := newTestService(&stubInboundManager{})
	var err error
	s.journal, err = openTrafficJournal(ctx, "test")
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.journal.db.Close() })
	s.tracker.register("in", "panel", 1)
	n := testCachedNode()
	n.panel = &panel{options: option.XboardPanelOptions{URL: server.URL}, client: server.Client()}
	n.control.Capabilities.Parts = true
	s.tracker.addTraffic("in", map[string][2]int64{"1001": {12, 34}})
	depart := func(user string) {
		_, _, _, lease, ok := s.tracker.prepareUser("in", user, "192.0.2.1")
		require.True(t, ok)
		lease.release()
	}
	depart("1001")
	require.ErrorContains(t, s.reportNode(ctx, n), "409")
	first := <-requests
	require.True(t, first.Parts)
	require.NotEmpty(t, first.Stream)
	require.Equal(t, map[int][]string{1001: {}}, first.Alive)
	require.ErrorContains(t, s.reportNode(ctx, n), "acknowledgement")
	second := <-requests
	require.Equal(t, first.reportReceipt, second.reportReceipt)
	require.Empty(t, second.Alive)
	depart("1002")
	require.ErrorContains(t, s.reportNode(ctx, n), "missing xboard status")
	third := <-requests
	require.Equal(t, first.reportReceipt, third.reportReceipt)
	require.Equal(t, first.Traffic, third.Traffic)
	require.Equal(t, map[int][]string{1002: {}}, third.Alive)
	s.tracker.prepareUser("in", "1003", "192.0.2.3")
	require.NoError(t, s.reportNode(ctx, n))
	fourth := <-requests
	require.Nil(t, fourth.Traffic)
	require.Empty(t, fourth.Stream)
	require.Equal(t, map[int][]string{1002: {}, 1003: {"192.0.2.3"}}, fourth.Alive)
	require.NoError(t, s.journal.db.Close())
	depart("1004")
	require.Error(t, s.reportNode(ctx, n))
	fifth := <-requests
	require.Nil(t, fifth.Traffic)
	require.Equal(t, map[int][]string{1003: {"192.0.2.3"}, 1004: {}}, fifth.Alive)
	require.NotContains(t, s.tracker.takeAlive("in"), 1004)
}

func TestBuildInboundOptionsDoesNotEnableTLSWhenZeroAndMapsProtocols(t *testing.T) {
	vmessResult, err := buildInboundOptions(option.Inbound{Tag: "vmess-in"}, "", "", nil, nil, map[string]any{
		"protocol":    "vmess",
		"server_port": float64(10086),
		"tls":         float64(0),
		"tls_settings": map[string]any{
			"server_name":    nil,
			"allow_insecure": false,
		},
		"multiplex": map[string]any{
			"enabled": true,
			"padding": true,
			"brutal": map[string]any{
				"enabled":   true,
				"up_mbps":   float64(100),
				"down_mbps": float64(200),
			},
		},
	}, []xboardUser{{ID: 1, UUID: "00000000-0000-0000-0000-000000000001"}})
	require.NoError(t, err)
	vmessOpts := vmessResult.Options.(*option.VMessInboundOptions)
	require.Nil(t, vmessOpts.TLS)
	require.NotNil(t, vmessOpts.Multiplex)
	require.True(t, vmessOpts.Multiplex.Enabled)
	require.True(t, vmessOpts.Multiplex.Padding)
	require.NotNil(t, vmessOpts.Multiplex.Brutal)
	require.Equal(t, 100, vmessOpts.Multiplex.Brutal.UpMbps)
	require.Equal(t, 200, vmessOpts.Multiplex.Brutal.DownMbps)

	hy2Result, err := buildInboundOptions(option.Inbound{Tag: "hy2-in"}, "", "", nil, nil, map[string]any{
		"protocol":      "hysteria",
		"version":       float64(2),
		"server_port":   float64(443),
		"up_mbps":       float64(50),
		"down_mbps":     float64(100),
		"obfs":          "salamander",
		"obfs-password": "secret",
		"tls_settings": map[string]any{
			"server_name": "hy2.example.com",
		},
	}, []xboardUser{{ID: 2, UUID: "hy2-pass"}})
	require.NoError(t, err)
	hy2Opts := hy2Result.Options.(*option.Hysteria2InboundOptions)
	require.Equal(t, 50, hy2Opts.UpMbps)
	require.Equal(t, 100, hy2Opts.DownMbps)
	require.NotNil(t, hy2Opts.Obfs)
	require.Equal(t, "salamander", hy2Opts.Obfs.Type)
	require.Equal(t, "secret", hy2Opts.Obfs.Password)

	tuicResult, err := buildInboundOptions(option.Inbound{Tag: "tuic-in"}, "", "", nil, nil, map[string]any{
		"protocol":           "tuic",
		"server_port":        float64(8443),
		"congestion_control": "bbr",
		"auth_timeout":       "3s",
		"heartbeat":          "5s",
		"zero_rtt_handshake": true,
		"alpn":               []any{"h3"},
		"tls_settings": map[string]any{
			"server_name": "tuic.example.com",
		},
	}, []xboardUser{{ID: 3, UUID: "00000000-0000-0000-0000-000000000003"}})
	require.NoError(t, err)
	tuicOpts := tuicResult.Options.(*option.TUICInboundOptions)
	require.Equal(t, "bbr", tuicOpts.CongestionControl)
	require.True(t, tuicOpts.ZeroRTTHandshake)
	require.Equal(t, badoption.Duration(3*time.Second), tuicOpts.AuthTimeout)
	require.Equal(t, badoption.Duration(5*time.Second), tuicOpts.Heartbeat)
	require.Equal(t, badoption.Listable[string]{"h3"}, tuicOpts.TLS.ALPN)

	anytlsResult, err := buildInboundOptions(option.Inbound{Tag: "anytls-in"}, "", "", nil, nil, map[string]any{
		"protocol":       "anytls",
		"server_port":    float64(9443),
		"padding_scheme": []any{"stop=8", "0=30-30"},
		"tls_settings": map[string]any{
			"server_name": "anytls.example.com",
			"ech": map[string]any{
				"enabled": true,
				"key":     "-----BEGIN ECH KEYS-----\nabc\n-----END ECH KEYS-----",
			},
		},
	}, []xboardUser{{ID: 4, UUID: "anytls-pass"}})
	require.NoError(t, err)
	anytlsOpts := anytlsResult.Options.(*option.AnyTLSInboundOptions)
	require.Equal(t, badoption.Listable[string]{"stop=8", "0=30-30"}, anytlsOpts.PaddingScheme)
	require.NotNil(t, anytlsOpts.TLS.ECH)
	require.True(t, anytlsOpts.TLS.ECH.Enabled)
	require.Len(t, anytlsOpts.TLS.ECH.Key, 3)

	vlessRealityResult, err := buildInboundOptions(option.Inbound{Tag: "vless-in"}, "", "", nil, nil, map[string]any{
		"protocol":    "vless",
		"server_port": float64(443),
		"tls":         float64(2),
		"tls_settings": map[string]any{
			"dest":        "www.example.com:8443",
			"private_key": "priv-key",
			"short_id":    []any{"aa", "bb"},
		},
	}, []xboardUser{{ID: 5, UUID: "00000000-0000-0000-0000-000000000005"}})
	require.NoError(t, err)
	vlessOpts := vlessRealityResult.Options.(*option.VLESSInboundOptions)
	require.NotNil(t, vlessOpts.TLS)
	require.NotNil(t, vlessOpts.TLS.Reality)
	require.Equal(t, "www.example.com", vlessOpts.TLS.Reality.Handshake.Server)
	require.Equal(t, uint16(8443), vlessOpts.TLS.Reality.Handshake.ServerPort)
	require.Equal(t, badoption.Listable[string]{"aa", "bb"}, vlessOpts.TLS.Reality.ShortID)
}

func TestPanelSubpathURLAndTokenRedaction(t *testing.T) {
	resolved, err := resolvePanelURL("https://panel.example.com/xboard/", "/api/v2/server/config?config_format=2")
	require.NoError(t, err)
	require.Equal(t, "https://panel.example.com/xboard/api/v2/server/config?config_format=2", resolved.String())

	redacted := sanitizeURLError(&url.Error{
		Op:  "Get",
		URL: "https://panel.example.com/api/v2/server/user?node_id=1&token=super-secret",
		Err: errors.New("dial timeout"),
	})
	require.NotContains(t, redacted.Error(), "super-secret")
	require.Contains(t, redacted.Error(), "REDACTED")
}

func TestTrafficTrackerPrunesRemovedUsersAndPreservesLimiter(t *testing.T) {
	tracker := newTrafficTracker()
	tracker.register("in", "panel", 1)
	tracker.updateUserLimits("in", []xboardUser{{ID: 1001, SpeedLimit: 10}, {ID: 1002}})

	firstLimiter := trackerUserLimit(tracker, "in", "1001").uploadLimiter.Load()
	tracker.updateUserLimits("in", []xboardUser{{ID: 1001, SpeedLimit: 10}})
	require.Same(t, firstLimiter, trackerUserLimit(tracker, "in", "1001").uploadLimiter.Load())

	client, server := net.Pipe()
	defer client.Close()
	unlimited := tracker.RoutedConnection(t.Context(), server, adapter.InboundContext{Inbound: "in", User: "1002"}, nil, nil)
	_, wrappedUnlimited := unlimited.(*trackedUserConn).Conn.(*limitedUserConn)
	require.False(t, wrappedUnlimited)
	_ = unlimited.Close()

	tracker.addTraffic("in", map[string][2]int64{"1002": {10, 20}})
	firstRead := tracker.readTraffic("in")
	require.Equal(t, map[string][2]int64{"1002": {10, 20}}, firstRead)
	_ = tracker.readTraffic("in")
	entry := tracker.get("in")
	entry.access.Lock()
	_, stillTracked := entry.traffic["1002"]
	entry.access.Unlock()
	require.False(t, stillTracked)
}

func TestWebSocketDeltaUserUpdate(t *testing.T) {
	manager := &stubInboundManager{}
	s := newTestService(manager)
	n := testCachedNode()
	n.users = []xboardUser{{ID: 1, UUID: "uuid-1"}}
	require.NoError(t, s.reloadNode(t.Context(), n))

	handled := s.tryApplyUserDelta(t.Context(), n, map[string]any{
		"action": "add",
		"users":  []any{map[string]any{"id": float64(2), "uuid": "uuid-2", "speed_limit": float64(5)}},
	})
	require.True(t, handled)
	require.Len(t, n.users, 2)
	require.Equal(t, 2, n.users[1].ID)

	handled = s.tryApplyUserDelta(t.Context(), n, map[string]any{
		"action": "remove",
		"users":  []any{map[string]any{"id": float64(1)}},
	})
	require.True(t, handled)
	require.Len(t, n.users, 1)
	require.Equal(t, 2, n.users[0].ID)
}

func TestReportRotatesStreamAfterRepeatedConflicts(t *testing.T) {
	var streams []string
	var attempt atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			reportReceipt
			Traffic map[string][2]int64 `json:"traffic"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		streams = append(streams, body.Stream)
		if attempt.Add(1) <= maxConflictRetries {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"results": map[string]any{
					"traffic": map[string]any{"ok": false, "code": 409},
					"status":  map[string]any{"ok": true},
				},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"results": map[string]any{
				"traffic": map[string]any{"ok": true, "report_stream": body.Stream, "report_seq": body.Sequence},
				"status":  map[string]any{"ok": true},
			},
		})
	}))
	defer server.Close()

	ctx := filemanager.WithDefault(t.Context(), t.TempDir(), "", os.Getuid(), os.Getgid())
	s := newTestService(&stubInboundManager{})
	var err error
	s.journal, err = openTrafficJournal(ctx, "conflict-test")
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.journal.db.Close() })
	s.tracker.register("in", "panel", 1)
	n := testCachedNode()
	n.panel = &panel{options: option.XboardPanelOptions{URL: server.URL}, client: server.Client()}
	n.control.Capabilities.Parts = true
	s.tracker.addTraffic("in", map[string][2]int64{"1001": {10, 20}})

	for i := 0; i < maxConflictRetries; i++ {
		require.ErrorContains(t, s.reportNode(ctx, n), "409")
	}
	require.NoError(t, s.reportNode(ctx, n))
	require.Len(t, streams, maxConflictRetries+1)
	require.Equal(t, streams[0], streams[1])
	require.Equal(t, streams[0], streams[2])
	require.NotEqual(t, streams[0], streams[3])
}

func TestWebSocketNegotiatesDeltaModeWhenAdvertised(t *testing.T) {
	var syncMode atomic.Value
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case handshakePath:
			_, _ = writer.Write([]byte(`{"websocket":{"enabled":true,"ws_url":"ws://` + request.Host + `/ws","sync_modes":["notify","delta"]}}`))
		case "/ws":
			syncMode.Store(request.URL.Query().Get("sync_mode"))
			conn, err := websocket.Accept(writer, request, nil)
			if err != nil {
				return
			}
			defer conn.Close(websocket.StatusNormalClosure, "")
			_ = conn.Write(request.Context(), websocket.MessageText, []byte(`{"event":"auth.success","data":{"node_id":1}}`))
			<-request.Context().Done()
		default:
			http.NotFound(writer, request)
		}
	}))
	defer server.Close()

	s := newTestService(&stubInboundManager{})
	managedNode := &node{
		options: option.XboardNodeOptions{Inbound: "in", Panel: "panel", NodeID: 1},
		panel: &panel{
			options: option.XboardPanelOptions{URL: server.URL, Token: "token"},
			client:  server.Client(),
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.runWebSocket(ctx, managedNode) }()

	require.Eventually(t, managedNode.wsConnected.Load, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, "delta", syncMode.Load())
	cancel()
	require.NoError(t, <-done)
}

func TestTrafficTrackerCrossNodeDeviceLimit(t *testing.T) {
	tracker := newTrafficTracker()
	tracker.register("in", "panel", 1)
	tracker.updateUserLimits("in", []xboardUser{{ID: 1001, DeviceLimit: 2}})

	tracker.updateRemoteDevices("in", map[string][]string{
		"1001": {"203.0.113.10", "203.0.113.11"},
	})
	_, _, _, leaseSameIP, allowed := tracker.prepareUser("in", "1001", "203.0.113.10")
	require.True(t, allowed)
	require.NotNil(t, leaseSameIP)

	_, _, _, _, allowed = tracker.prepareUser("in", "1001", "203.0.113.12")
	require.False(t, allowed)
	leaseSameIP.release()

	tracker.updateRemoteDeviceCounts("in", map[string]int{"1001": 2})
	entry := tracker.get("in")
	entry.access.Lock()
	entry.remoteDevices = nil
	entry.remoteDevicesUpdated = time.Time{}
	entry.access.Unlock()
	_, _, _, _, allowed = tracker.prepareUser("in", "1001", "203.0.113.20")
	require.False(t, allowed)

	entry.access.Lock()
	entry.remoteCountsUpdated = time.Now().Add(-remoteDeviceTTL - time.Second)
	entry.access.Unlock()
	_, _, _, leaseAfterExpiry, allowed := tracker.prepareUser("in", "1001", "203.0.113.20")
	require.True(t, allowed)
	leaseAfterExpiry.release()
}

func TestTrafficTrackerIsolatesInboundLocks(t *testing.T) {
	tracker := newTrafficTracker()
	tracker.register("in-a", "panel", 1)
	tracker.register("in-b", "panel", 2)

	entryA := tracker.get("in-a")
	entryA.access.Lock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		tracker.addTraffic("in-b", map[string][2]int64{"1001": {10, 20}})
		traffic, _, _, lease, allowed := tracker.prepareUser("in-b", "1001", "198.51.100.1")
		require.True(t, allowed)
		require.NotNil(t, traffic)
		lease.release()
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		entryA.access.Unlock()
		t.Fatal("inbound B blocked while inbound A lock was held")
	}
	entryA.access.Unlock()
}
