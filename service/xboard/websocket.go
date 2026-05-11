package xboard

import (
	"context"
	"errors"
	"math/rand/v2"
	"net/http"
	"net/url"
	"sync/atomic"
	"time"

	E "github.com/sagernet/sing/common/exceptions"
	F "github.com/sagernet/sing/common/format"

	"github.com/coder/websocket"
)

const (
	webSocketRetryInterval       = 5 * time.Second
	webSocketMaxRetryInterval    = 2 * time.Minute
	webSocketDisabledProbeDelay  = 30 * time.Minute
	webSocketStatusInterval      = 10 * time.Second
	webSocketDialTimeout         = 15 * time.Second
	webSocketAuthReadTimeout     = 15 * time.Second
	webSocketIdleReadTimeout     = 120 * time.Second
	webSocketWriteTimeout        = 10 * time.Second
)

type webSocketSession struct {
	client    *http.Client
	url       string
	token     string
	syncMode  string
	query     url.Values
	connected *atomic.Bool
	name      string
	handle    func(payload []byte, pong func() error) error
	onConnect func(send func(any) error) error
	status    func() []map[string]any
	devices   func() []map[string]any
}

func (s *Service) loopWebSocket(managedNode *node) {
	ctx := s.nodeContext(managedNode)
	s.loopWebSocketSession(ctx, managedNode.logFields(), func() error {
		return s.runWebSocket(ctx, managedNode)
	})
}

func (s *Service) loopWebSocketSession(ctx context.Context, name string, run func() error) {
	backoff := webSocketRetryInterval
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		start := time.Now()
		err := run()
		if errors.Is(err, websocket.ErrMessageTooBig) || websocket.CloseStatus(err) == websocket.StatusMessageTooBig {
			s.logger.Warn("websocket message exceeds read limit, using polling: ", name)
			return
		}
		if errors.Is(err, errWebSocketDisabled) {
			s.logger.Info("websocket disabled, using polling: ", name)
			select {
			case <-ctx.Done():
				return
			case <-time.After(webSocketDisabledProbeDelay):
				backoff = webSocketRetryInterval
				continue
			}
		}
		if time.Since(start) >= 30*time.Second {
			backoff = webSocketRetryInterval
		}
		if err != nil && !E.IsClosedOrCanceled(err) {
			s.logger.Warn("websocket disconnected: ", name, ": ", sanitizeURLError(err))
		}
		delay := backoff + time.Duration(rand.Int64N(int64(backoff/4+1)))
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		backoff = min(backoff*2, webSocketMaxRetryInterval)
	}
}

func (s *Service) runWebSocket(ctx context.Context, managedNode *node) error {
	result, err := s.handshake(ctx, managedNode)
	if err != nil {
		return err
	}
	if !result.enabled {
		if result.reason == "unavailable" {
			return E.New("websocket temporarily unavailable")
		}
		return errWebSocketDisabled
	}
	if result.url == "" {
		return errWebSocketDisabled
	}
	query := make(url.Values)
	query.Set("token", managedNode.panel.options.Token)
	query.Set("node_id", F.ToString(managedNode.options.NodeID))
	return s.serveWebSocket(ctx, webSocketSession{
		client:    managedNode.panel.client,
		url:       result.url,
		token:     managedNode.panel.options.Token,
		syncMode:  result.preferredSyncMode(),
		query:     query,
		connected: &managedNode.wsConnected,
		name:      managedNode.logFields(),
		handle: func(payload []byte, pong func() error) error {
			return s.handleWebSocketMessage(ctx, managedNode, payload, pong)
		},
		onConnect: func(send func(any) error) error {
			if !s.tracker.hasDeviceLimit(managedNode.options.Inbound) {
				return nil
			}
			return send(map[string]any{
				"event": "request.devices",
				"data":  map[string]any{"node_id": managedNode.options.NodeID},
			})
		},
		status: func() []map[string]any {
			return []map[string]any{s.buildWebSocketStatus(managedNode)}
		},
		devices: func() []map[string]any {
			if payload := s.buildWebSocketDeviceReport(managedNode); payload != nil {
				return []map[string]any{payload}
			}
			return nil
		},
	})
}

func (s *Service) serveWebSocket(ctx context.Context, session webSocketSession) error {
	parsedURL, err := url.Parse(session.url)
	if err != nil {
		return err
	}
	query := parsedURL.Query()
	syncMode := session.syncMode
	if syncMode == "" {
		syncMode = "notify"
	}
	query.Set("sync_mode", syncMode)
	for key, values := range session.query {
		query[key] = values
	}
	parsedURL.RawQuery = query.Encode()
	dialOptions := &websocket.DialOptions{
		HTTPClient: session.client,
	}
	if session.token != "" {
		dialOptions.HTTPHeader = http.Header{
			"Authorization": []string{"Bearer " + session.token},
		}
	}
	dialCtx, dialCancel := context.WithTimeout(ctx, webSocketDialTimeout)
	conn, _, err := websocket.Dial(dialCtx, parsedURL.String(), dialOptions)
	dialCancel()
	if err != nil {
		return sanitizeURLError(err)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer conn.Close(websocket.StatusNormalClosure, "")
	defer cancel()
	conn.SetReadLimit(8 << 20)
	sendJSON := func(value any) error {
		return wsWriteJSON(ctx, conn, value)
	}
	pong := func() error {
		return sendJSON(map[string]any{"event": "pong"})
	}
	authCtx, authCancel := context.WithTimeout(ctx, webSocketAuthReadTimeout)
	_, firstPayload, err := conn.Read(authCtx)
	authCancel()
	if err != nil {
		return err
	}
	err = session.handle(firstPayload, pong)
	if err != nil {
		return err
	}
	session.connected.Store(true)
	defer session.connected.Store(false)
	s.logger.Info("websocket connected: ", session.name)
	if session.onConnect != nil {
		if err = session.onConnect(sendJSON); err != nil {
			return err
		}
	}
	messageCh := make(chan []byte)
	errCh := make(chan error, 1)
	go func() {
		for {
			readCtx, readCancel := context.WithTimeout(ctx, webSocketIdleReadTimeout)
			_, payload, err := conn.Read(readCtx)
			readCancel()
			if err != nil {
				select {
				case errCh <- err:
				default:
				}
				return
			}
			select {
			case messageCh <- payload:
			case <-ctx.Done():
				return
			}
		}
	}()
	statusTicker := time.NewTicker(webSocketStatusInterval)
	defer statusTicker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-errCh:
			return err
		case payload := <-messageCh:
			err = session.handle(payload, pong)
			if err != nil {
				return err
			}
		case <-statusTicker.C:
			for _, status := range session.status() {
				err = sendJSON(map[string]any{
					"event":     "node.status",
					"data":      status,
					"timestamp": time.Now().Unix(),
				})
				if err != nil {
					return err
				}
			}
			if session.devices != nil {
				for _, devices := range session.devices() {
					err = sendJSON(map[string]any{
						"event":     "report.devices",
						"data":      devices,
						"timestamp": time.Now().Unix(),
					})
					if err != nil {
						return err
					}
				}
			}
		}
	}
}
