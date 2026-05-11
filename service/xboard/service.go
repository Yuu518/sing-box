package xboard

import (
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sagernet/sing-box/adapter"
	boxService "github.com/sagernet/sing-box/adapter/service"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing-tun"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/auth"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
	E "github.com/sagernet/sing/common/exceptions"
	F "github.com/sagernet/sing/common/format"
	"github.com/sagernet/sing/common/json/badoption"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service"

	"github.com/coder/websocket"
	"github.com/shirou/gopsutil/v4/cpu"
	"github.com/shirou/gopsutil/v4/disk"
	"github.com/shirou/gopsutil/v4/mem"
	"golang.org/x/time/rate"
)

const (
	defaultInterval = time.Minute
	// Cached nodes older than this are ignored on startup, so a box that has been
	// down for a long time does not serve a stale user list.
	defaultCacheMaxAge = 24 * time.Hour
	// Unchanged snapshots only refresh their timestamp this often, to avoid
	// rewriting the whole snapshot on every poll tick.
	cacheTouchInterval    = 10 * time.Minute
	maxStartupSyncWorkers = 8
	maxResponseBodyBytes  = 32 << 20
	maxConflictRetries    = 3
	remoteDeviceTTL       = 5 * time.Minute
)

const handshakePath = "/api/v2/server/handshake"

var errWebSocketDisabled = E.New("websocket disabled")

func RegisterService(registry *boxService.Registry) {
	boxService.Register[option.XboardServiceOptions](registry, C.TypeXboard, NewService)
}

type Service struct {
	boxService.Adapter
	ctx            context.Context
	cancel         context.CancelFunc
	logger         log.ContextLogger
	logFactory     log.Factory
	router         adapter.Router
	inboundManager inboundController
	inbounds       *managedInbounds
	cacheFile      adapter.CacheFile
	cacheMaxAge    time.Duration
	journal        *trafficJournal
	panels         map[string]*panel
	nodes          []*node
	tracker        *trafficTracker
	startTime      time.Time
	status         statusSampler
	access         sync.Mutex
	wg             sync.WaitGroup
	apiSuccess     atomic.Uint64
	apiFailure     atomic.Uint64
}

type panel struct {
	options        option.XboardPanelOptions
	client         *http.Client
	schedule       syncSchedule
	nodesWake      chan struct{}
	websocket      bool
	machineID      int
	tls            *option.InboundTLSOptions
	overrides      map[int]option.XboardNodeOptions
	nodesAccess    sync.Mutex
	nodesLoaded    bool
	nodesETag      string
	cacheDigest    [32]byte
	cacheHasDigest bool
	cacheSavedAt   time.Time
	skipped             map[int]string
	network             networkSampler
	wsConnected         atomic.Bool
	batchReportDisabled atomic.Bool
}

type node struct {
	options              option.XboardNodeOptions
	panel                *panel
	template             option.Inbound
	configETag           string
	usersETag            string
	config               map[string]any
	control              nodeControl
	schedule             syncSchedule
	users                []xboardUser
	pendingReload        bool
	appliedConfig        map[string]any
	eventAccess          sync.Mutex
	pendingEvents        syncResources
	syncScheduled        bool
	reportAccess         sync.Mutex
	consecutiveConflicts int
	listenUnix           string
	tlsWarning           string
	cacheSavedAt         time.Time
	syncAccess           sync.Mutex
	ctx                  context.Context
	cancel               context.CancelFunc
	closed               atomic.Bool
	apiSuccess           atomic.Uint64
	apiFailure           atomic.Uint64

	wsConnected atomic.Bool
}

type xboardUser struct {
	ID          int    `json:"id"`
	UUID        string `json:"uuid"`
	SpeedLimit  int    `json:"speed_limit"`
	DeviceLimit int    `json:"device_limit"`
}

type userResponse struct {
	Users []xboardUser `json:"users"`
}

// cachedNode is the snapshot persisted per node, so the inbound can be rebuilt
// locally on startup instead of waiting for the panel.
type cachedNode struct {
	Control    *nodeControl   `json:"control,omitempty"`
	Panel      string         `json:"panel"`
	NodeID     int            `json:"node_id"`
	ConfigETag string         `json:"config_etag,omitempty"`
	UsersETag  string         `json:"users_etag,omitempty"`
	Config     map[string]any `json:"config"`
	Users      []xboardUser   `json:"users"`
}

func NewService(ctx context.Context, logger log.ContextLogger, tag string, options option.XboardServiceOptions) (adapter.Service, error) {
	ctx, cancel := context.WithCancel(ctx)
	inboundManager := service.FromContext[adapter.InboundManager](ctx)
	inboundRegistry := service.FromContext[adapter.InboundRegistry](ctx)
	router := service.FromContext[adapter.Router](ctx)
	logFactory := service.FromContext[log.Factory](ctx)
	if inboundManager == nil || inboundRegistry == nil || router == nil {
		cancel()
		return nil, E.New("missing xboard dependencies")
	}
	if len(options.Panels) == 0 {
		cancel()
		return nil, E.New("missing xboard panels")
	}
	if len(options.Nodes) == 0 && !common.Any(options.Panels, func(panelOptions option.XboardPanelOptions) bool {
		return panelOptions.MachineID > 0
	}) {
		cancel()
		return nil, E.New("missing xboard nodes")
	}
	cacheMaxAge := time.Duration(options.CacheMaxAge)
	if cacheMaxAge == 0 {
		cacheMaxAge = defaultCacheMaxAge
	}
	inbounds := newManagedInbounds(inboundRegistry)
	s := &Service{
		Adapter:        boxService.NewAdapter(C.TypeXboard, tag),
		ctx:            ctx,
		cancel:         cancel,
		logger:         logger,
		logFactory:     logFactory,
		router:         router,
		inboundManager: inbounds,
		inbounds:       inbounds,
		cacheMaxAge:    cacheMaxAge,
		panels:         make(map[string]*panel),
		tracker:        newTrafficTracker(),
		startTime:      time.Now(),
	}
	httpClientManager := service.FromContext[adapter.HTTPClientManager](ctx)
	for _, panelOptions := range options.Panels {
		if _, exists := s.panels[panelOptions.Tag]; exists {
			cancel()
			return nil, E.New("duplicate xboard panel tag: ", panelOptions.Tag)
		}
		if err := validatePanelOptions(panelOptions); err != nil {
			cancel()
			return nil, err
		}
		transport := http.DefaultTransport
		if panelOptions.HTTPClient != nil {
			if httpClientManager == nil {
				cancel()
				return nil, E.New("missing http client manager")
			}
			resolvedTransport, err := httpClientManager.ResolveTransport(ctx, logger, *panelOptions.HTTPClient)
			if err != nil {
				cancel()
				return nil, E.Cause(err, "create xboard http client[", panelOptions.Tag, "]")
			}
			transport = resolvedTransport
		} else if httpClientManager != nil {
			if defaultTransport := httpClientManager.DefaultTransport(); defaultTransport != nil {
				transport = defaultTransport
			}
		}
		websocketEnabled := true
		if panelOptions.WebSocket != nil {
			websocketEnabled = *panelOptions.WebSocket
		}
		s.panels[panelOptions.Tag] = &panel{
			options:   panelOptions,
			client:    &http.Client{Transport: transport},
			nodesWake: make(chan struct{}, 1),
			websocket: websocketEnabled,
			machineID: panelOptions.MachineID,
			tls:       panelOptions.TLS,
			overrides: make(map[int]option.XboardNodeOptions),
			skipped:   make(map[int]string),
		}
	}
	seenInbound := make(map[string]bool)
	seenListenUnix := make(map[string]bool)
	for _, nodeOptions := range options.Nodes {
		if nodeOptions.Inbound == "" {
			nodeOptions.Inbound = defaultInboundTag(nodeOptions.Panel, nodeOptions.NodeID)
		}
		nodePanel, loaded := s.panels[nodeOptions.Panel]
		if !loaded {
			cancel()
			return nil, E.New("xboard panel not found: ", nodeOptions.Panel)
		}
		if seenInbound[nodeOptions.Inbound] {
			cancel()
			return nil, E.New("duplicate xboard inbound mapping: ", nodeOptions.Inbound)
		}
		seenInbound[nodeOptions.Inbound] = true
		_, loaded = inboundManager.Get(nodeOptions.Inbound)
		if loaded {
			cancel()
			return nil, E.New("xboard inbound tag conflicts with existing inbound: ", nodeOptions.Inbound)
		}
		if nodeOptions.ListenUnix != "" {
			if nodeOptions.Listen != "" {
				cancel()
				return nil, E.New("xboard node listen conflicts with listen_unix: ", nodeOptions.Inbound)
			}
			if seenListenUnix[nodeOptions.ListenUnix] {
				cancel()
				return nil, E.New("duplicate xboard listen_unix: ", nodeOptions.ListenUnix)
			}
			seenListenUnix[nodeOptions.ListenUnix] = true
		}
		if nodePanel.machineID > 0 {
			if _, exists := nodePanel.overrides[nodeOptions.NodeID]; exists {
				cancel()
				return nil, E.New("duplicate xboard node override: panel=", nodeOptions.Panel, " node_id=", nodeOptions.NodeID)
			}
			nodePanel.overrides[nodeOptions.NodeID] = nodeOptions
			continue
		}
		s.nodes = append(s.nodes, s.newNode(nodePanel, nodeOptions))
	}
	router.AppendTracker(s.tracker)
	return s, nil
}

func (s *Service) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	err := s.inbounds.Start(stage, scope)
	if err != nil {
		return err
	}
	if stage != adapter.StartStateStart {
		return nil
	}
	s.journal, err = openTrafficJournal(s.ctx, s.Tag())
	if err != nil {
		return E.Cause(err, "open xboard traffic journal")
	}
	scope.Add(func() error {
		s.cancel()
		err := s.inbounds.close()
		s.wg.Wait()
		for _, n := range s.listNodes(nil) {
			s.tracker.closeRemovedUsers(n.options.Inbound, nil)
			n.reportAccess.Lock()
			_, stageErr := s.stageTraffic(n)
			n.reportAccess.Unlock()
			err = E.Errors(err, stageErr)
		}
		return E.Errors(err, s.journal.db.Close())
	})
	// The cache file is registered after services are created, so it can only be
	// resolved from here, not from NewService.
	s.cacheFile = service.FromContext[adapter.CacheFile](s.ctx)
	s.logger.Info("starting xboard service: nodes=", len(s.nodes))
	s.startNodes(s.listNodes(nil))
	for _, managedPanel := range s.panels {
		if managedPanel.machineID > 0 {
			s.startMachine(managedPanel)
		}
	}
	return nil
}

func validatePanelOptions(panelOptions option.XboardPanelOptions) error {
	if panelOptions.URL != "" {
		parsed, err := url.Parse(panelOptions.URL)
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
			return E.New("invalid xboard panel url: ", panelOptions.Tag)
		}
	}
	if time.Duration(panelOptions.PollInterval) < 0 {
		return E.New("invalid xboard poll_interval: ", panelOptions.Tag)
	}
	if time.Duration(panelOptions.PushInterval) < 0 {
		return E.New("invalid xboard push_interval: ", panelOptions.Tag)
	}
	return nil
}

func (s *Service) goWorker(fn func()) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		fn()
	}()
}

func (s *Service) startNodes(nodes []*node) {
	if len(nodes) <= 1 {
		for _, managedNode := range nodes {
			s.startNode(managedNode)
		}
		return
	}
	sem := make(chan struct{}, min(len(nodes), maxStartupSyncWorkers))
	var startWG sync.WaitGroup
	for _, managedNode := range nodes {
		managedNode := managedNode
		startWG.Add(1)
		sem <- struct{}{}
		go func() {
			defer func() {
				<-sem
				startWG.Done()
			}()
			s.startNode(managedNode)
		}()
	}
	startWG.Wait()
}

func (s *Service) newNode(nodePanel *panel, nodeOptions option.XboardNodeOptions) *node {
	ctx, cancel := context.WithCancel(s.ctx)
	n := &node{
		options: nodeOptions,
		panel:   nodePanel,
		template: option.Inbound{
			Type: nodeType(nodeOptions.NodeType),
			Tag:  nodeOptions.Inbound,
		},
		ctx:    ctx,
		cancel: cancel,
	}
	n.schedule.configure(nodePanel.options, syncPolicy{})
	return n
}

func (s *Service) startNode(managedNode *node) {
	if s.restoreNode(managedNode) {
		s.logger.Info("restored node from cache: ", managedNode.logFields())
		s.goWorker(func() { s.syncNodeBackground(managedNode) })
	} else {
		s.logger.Info("sync node: ", managedNode.logFields())
		err := s.syncNode(s.nodeContext(managedNode), managedNode, true)
		if err != nil {
			err = E.Cause(err, "sync node ", managedNode.logFields())
			s.recordAPIFailure(managedNode)
			s.logger.Error(err)
		} else {
			s.recordAPISuccess(managedNode)
		}
	}
	s.goWorker(func() { s.loopNode(managedNode) })
	if managedNode.panel.machineID == 0 {
		s.goWorker(func() { s.loopReport(managedNode) })
	}
	if managedNode.panel.websocket && managedNode.panel.machineID == 0 {
		s.goWorker(func() { s.loopWebSocket(managedNode) })
	}
}

func (s *Service) nodeContext(managedNode *node) context.Context {
	if managedNode.ctx != nil {
		return managedNode.ctx
	}
	return s.ctx
}

func (s *Service) listNodes(nodePanel *panel) []*node {
	s.access.Lock()
	defer s.access.Unlock()
	if nodePanel == nil {
		return slices.Clone(s.nodes)
	}
	return common.Filter(s.nodes, func(managedNode *node) bool {
		return managedNode.panel == nodePanel
	})
}

func defaultInboundTag(panel string, nodeID int) string {
	return F.ToString(C.TypeXboard, "/", panel, "/", nodeID)
}

func (n *node) logFields() string {
	return F.ToString("panel=", n.options.Panel, " node_id=", n.options.NodeID, " inbound=", n.options.Inbound)
}

func (s *Service) inboundLogger(inboundType string, tag string) log.ContextLogger {
	if s.logFactory == nil {
		return s.logger
	}
	return s.logFactory.NewLogger(F.ToString("inbound/", inboundType, "[", tag, "]"))
}

func (s *Service) loopNode(managedNode *node) {
	ctx := s.nodeContext(managedNode)
	managedNode.schedule.poll.run(ctx, nil, func() {
		if err := s.syncNode(ctx, managedNode, false); err != nil {
			if ctx.Err() == nil {
				s.recordAPIFailure(managedNode)
				s.logger.Error(E.Cause(err, "poll node ", managedNode.logFields()))
			}
		} else {
			s.recordAPISuccess(managedNode)
		}
		if ctx.Err() == nil && !managedNode.wsConnected.Load() && !managedNode.panel.wsConnected.Load() && s.tracker.hasDeviceLimit(managedNode.options.Inbound) {
			if err := s.syncAliveList(ctx, managedNode); err != nil && ctx.Err() == nil {
				s.logger.Warn("sync alive list failed: ", managedNode.logFields(), ": ", err)
			}
		}
	})
}

func (s *Service) loopReport(managedNode *node) {
	ctx := s.nodeContext(managedNode)
	managedNode.schedule.push.run(ctx, nil, func() {
		if err := s.reportNode(ctx, managedNode); err != nil {
			if ctx.Err() == nil {
				s.recordAPIFailure(managedNode)
				s.logger.Error(E.Cause(err, "report node ", managedNode.logFields()))
			}
		} else {
			s.recordAPISuccess(managedNode)
		}
	})
}

// syncNodeBackground refreshes a node restored from cache. It is not forced, so
// an unchanged panel answers 304 and the cached inbound is left untouched.
func (s *Service) syncNodeBackground(managedNode *node) {
	err := s.syncNode(s.nodeContext(managedNode), managedNode, false)
	if err != nil {
		s.recordAPIFailure(managedNode)
		s.logger.Error(E.Cause(err, "sync node ", managedNode.logFields()))
	} else {
		s.recordAPISuccess(managedNode)
	}
}

// restoreNode brings a node up from the local cache without touching the
// network. It reports whether the inbound is now running.
func (s *Service) restoreNode(managedNode *node) bool {
	if s.cacheFile == nil {
		return false
	}
	saved := s.cacheFile.LoadXboardNode(managedNode.options.Inbound)
	cached, loaded := decodeCachedNode(saved, s.cacheMaxAge, managedNode.options.Panel, managedNode.options.NodeID)
	if !loaded {
		return false
	}
	managedNode.syncAccess.Lock()
	defer managedNode.syncAccess.Unlock()
	s.access.Lock()
	managedNode.control = *cached.Control
	managedNode.config = cached.Config
	managedNode.users = cached.Users
	managedNode.configETag = cached.ConfigETag
	managedNode.usersETag = cached.UsersETag
	managedNode.cacheSavedAt = saved.LastUpdated
	s.access.Unlock()
	if managedNode.panel != nil {
		managedNode.schedule.configure(managedNode.panel.options, cached.Control.Policy)
	}
	err := s.reloadNode(s.nodeContext(managedNode), managedNode)
	if err == nil {
		return true
	}
	// Roll back, otherwise the leftover ETags would make the blocking fetch that
	// follows take the 304 branch and skip a node that never came up.
	s.access.Lock()
	managedNode.config = nil
	managedNode.control = nodeControl{}
	if managedNode.panel != nil {
		managedNode.schedule.configure(managedNode.panel.options, syncPolicy{})
	}
	managedNode.users = nil
	managedNode.configETag = ""
	managedNode.usersETag = ""
	managedNode.cacheSavedAt = time.Time{}
	s.access.Unlock()
	s.logger.Warn(E.Cause(err, "restore node from cache ", managedNode.logFields()))
	return false
}

func decodeCachedNode(saved *adapter.SavedBinary, maxAge time.Duration, panel string, nodeID int) (*cachedNode, bool) {
	if saved == nil {
		return nil, false
	}
	if maxAge > 0 && time.Since(saved.LastUpdated) > maxAge {
		return nil, false
	}
	var cached cachedNode
	err := json.Unmarshal(saved.Content, &cached)
	if err != nil {
		return nil, false
	}
	// The cache is keyed by inbound tag, which may have been pointed at a
	// different panel node since it was written.
	if cached.Panel != panel || cached.NodeID != nodeID {
		return nil, false
	}
	// An empty user list means "remove the inbound" in reloadNode, so there is
	// nothing to restore.
	if len(cached.Users) == 0 {
		return nil, false
	}
	if cached.Control == nil {
		config, control, err := splitNodeConfig(cached.Config)
		if err != nil {
			return nil, false
		}
		cached.Config, cached.Control = config, &control
	}
	return &cached, true
}

// saveNodeCache persists the current snapshot. When nothing changed it only
// refreshes the timestamp, so a panel answering 304 for hours does not let the
// snapshot age out of cacheMaxAge.
func (s *Service) saveNodeCache(managedNode *node, changed bool) {
	if s.cacheFile == nil {
		return
	}
	now := time.Now()
	s.access.Lock()
	if !changed && now.Sub(managedNode.cacheSavedAt) < cacheTouchInterval {
		s.access.Unlock()
		return
	}
	control := managedNode.control
	cached := cachedNode{
		Control:    &control,
		Panel:      managedNode.options.Panel,
		NodeID:     managedNode.options.NodeID,
		ConfigETag: managedNode.configETag,
		UsersETag:  managedNode.usersETag,
		Config:     cloneMap(managedNode.config),
		Users:      slices.Clone(managedNode.users),
	}
	s.access.Unlock()
	content, err := json.Marshal(cached)
	if err != nil {
		s.logger.Error(E.Cause(err, "encode node cache ", managedNode.logFields()))
		return
	}
	err = s.cacheFile.SaveXboardNode(managedNode.options.Inbound, &adapter.SavedBinary{
		Content:     content,
		LastUpdated: now,
	})
	if err != nil {
		s.logger.Error(E.Cause(err, "save node cache ", managedNode.logFields()))
		return
	}
	s.access.Lock()
	managedNode.cacheSavedAt = now
	s.access.Unlock()
}

func (s *Service) recordAPISuccess(managedNode *node) {
	s.apiSuccess.Add(1)
	if managedNode != nil {
		managedNode.apiSuccess.Add(1)
	}
}

func (s *Service) recordAPIFailure(managedNode *node) {
	s.apiFailure.Add(1)
	if managedNode != nil {
		managedNode.apiFailure.Add(1)
	}
}

func (s *Service) syncNode(ctx context.Context, managedNode *node, force bool) error {
	return s.syncResources(ctx, managedNode, syncAll, force)
}

type syncResources uint8

const (
	syncConfig syncResources = 1 << iota
	syncUsers
	syncAll = syncConfig | syncUsers
)

func (s *Service) syncResources(ctx context.Context, managedNode *node, resources syncResources, force bool) error {
	managedNode.syncAccess.Lock()
	defer managedNode.syncAccess.Unlock()
	if managedNode.closed.Load() {
		return nil
	}
	if managedNode.config == nil || managedNode.users == nil {
		resources = syncAll
	}
	var config map[string]any
	var users []xboardUser
	var control nodeControl
	var configETag, usersETag string
	var configChanged, usersChanged bool
	var err error
	if resources&syncConfig != 0 {
		config, control, configETag, configChanged, err = s.fetchConfig(ctx, managedNode)
		if err != nil {
			return err
		}
	}
	if resources&syncUsers != 0 {
		users, usersETag, usersChanged, err = s.fetchUsers(ctx, managedNode)
		if err != nil {
			return err
		}
	}
	s.access.Lock()
	metadataChanged := configChanged && (managedNode.control != control || managedNode.configETag != configETag)
	if configChanged {
		managedNode.control = control
		managedNode.schedule.configure(managedNode.panel.options, control.Policy)
		if reflect.DeepEqual(managedNode.config, config) {
			configChanged = false
		} else {
			managedNode.config = config
		}
		managedNode.configETag = configETag
	}
	if usersChanged {
		if reflect.DeepEqual(managedNode.users, users) {
			usersChanged = false
		} else {
			managedNode.users = users
		}
		managedNode.usersETag = usersETag
	}
	pendingReload := managedNode.pendingReload
	s.access.Unlock()
	switch {
	case force || configChanged || pendingReload:
		err = s.reloadNode(ctx, managedNode)
	case usersChanged:
		err = s.reloadNodeUsers(ctx, managedNode)
	default:
		s.saveNodeCache(managedNode, metadataChanged)
		return nil
	}
	s.setPendingReload(managedNode, err != nil)
	if err != nil {
		return err
	}
	s.saveNodeCache(managedNode, configChanged || usersChanged || pendingReload || metadataChanged)
	return nil
}

func (s *Service) setPendingReload(managedNode *node, pending bool) {
	s.access.Lock()
	managedNode.pendingReload = pending
	s.access.Unlock()
}

func (s *Service) reloadNode(ctx context.Context, managedNode *node) error {
	s.access.Lock()
	config := cloneMap(managedNode.config)
	users := slices.Clone(managedNode.users)
	s.access.Unlock()
	if len(users) == 0 {
		managedNode.appliedConfig = nil
		err := s.inboundManager.Remove(managedNode.options.Inbound)
		if err != nil && !errors.Is(err, os.ErrInvalid) {
			return E.Cause(err, "remove inbound without users")
		}
		_ = s.claimListenUnix(managedNode, "")
		s.tracker.closeRemovedUsers(managedNode.options.Inbound, nil)
		s.logger.Info("removed inbound without users: ", managedNode.logFields())
		return nil
	}
	inboundOptions, err := s.buildNodeInbound(managedNode, config, users)
	if err != nil {
		return err
	}
	_, listenUnix := resolveListen(managedNode.options.Listen, managedNode.options.ListenUnix, config)
	err = s.claimListenUnix(managedNode, listenUnix)
	if err != nil {
		return err
	}
	err = s.inboundManager.Remove(managedNode.options.Inbound)
	if err != nil && !errors.Is(err, os.ErrInvalid) {
		return E.Cause(err, "remove existing inbound")
	}
	s.tracker.register(managedNode.options.Inbound, managedNode.options.Panel, managedNode.options.NodeID)
	s.tracker.updateUserLimits(managedNode.options.Inbound, users)
	err = s.createNodeInbound(ctx, managedNode, inboundOptions)
	if err != nil {
		_ = s.claimListenUnix(managedNode, "")
		if managedNode.appliedConfig == nil {
			s.tracker.unregister(managedNode.options.Inbound)
			return err
		}
		if restoreErr := s.restoreNodeListener(ctx, managedNode, users); restoreErr != nil {
			return E.Errors(err, E.Cause(restoreErr, "restore previous inbound"))
		}
		s.tracker.updateUserLimits(managedNode.options.Inbound, users)
		s.tracker.closeRemovedUsers(managedNode.options.Inbound, users)
		return E.Cause(err, "reload inbound, restored previous listener")
	}
	managedNode.appliedConfig = config
	s.tracker.closeRemovedUsers(managedNode.options.Inbound, users)
	s.logger.Info("reloaded inbound: ", managedNode.logFields(), " type=", inboundOptions.Type, " users=", len(users))
	return nil
}

func (s *Service) restoreNodeListener(ctx context.Context, n *node, users []xboardUser) error {
	inbound, err := s.buildNodeInbound(n, n.appliedConfig, users)
	if err != nil {
		return err
	}
	_, listenUnix := resolveListen(n.options.Listen, n.options.ListenUnix, n.appliedConfig)
	if err = s.claimListenUnix(n, listenUnix); err != nil {
		return err
	}
	if err = s.createNodeInbound(ctx, n, inbound); err != nil {
		_ = s.claimListenUnix(n, "")
	}
	return err
}

func (s *Service) createNodeInbound(ctx context.Context, managedNode *node, inbound option.Inbound) error {
	return s.inboundManager.Create(ctx, s.router, s.inboundLogger(inbound.Type, inbound.Tag), inbound.Tag, inbound.Type, inbound.Options)
}

func (s *Service) claimListenUnix(managedNode *node, listenUnix string) error {
	s.access.Lock()
	defer s.access.Unlock()
	if listenUnix != "" {
		for _, otherNode := range s.nodes {
			if otherNode == managedNode {
				continue
			}
			if otherNode.listenUnix == listenUnix || otherNode.options.ListenUnix == listenUnix {
				return E.New("duplicate xboard listen_unix: ", listenUnix, " used by ", otherNode.options.Inbound)
			}
		}
	}
	managedNode.listenUnix = listenUnix
	return nil
}

func (s *Service) reloadNodeUsers(ctx context.Context, managedNode *node) error {
	s.access.Lock()
	config := cloneMap(managedNode.config)
	users := slices.Clone(managedNode.users)
	s.access.Unlock()
	if len(users) == 0 {
		return s.reloadNode(ctx, managedNode)
	}
	inboundOptions, err := s.buildNodeInbound(managedNode, config, users)
	if err != nil {
		return err
	}
	inbound, loaded := s.inboundManager.Get(managedNode.options.Inbound)
	if loaded {
		if userUpdater, isUserUpdater := inbound.(interface {
			UpdateUsers(options any) error
		}); isUserUpdater {
			err = userUpdater.UpdateUsers(inboundOptions.Options)
			if err != nil {
				return err
			}
			s.tracker.register(managedNode.options.Inbound, managedNode.options.Panel, managedNode.options.NodeID)
			s.tracker.updateUserLimits(managedNode.options.Inbound, users)
			s.tracker.closeRemovedUsers(managedNode.options.Inbound, users)
			s.logger.Info("reloaded users: ", managedNode.logFields(), " type=", inbound.Type(), " users=", len(users))
			return nil
		}
		if managedSSMServer, isManagedSSMServer := inbound.(adapter.ManagedSSMServer); isManagedSSMServer {
			if shadowsocksOptions, isShadowsocksOptions := inboundOptions.Options.(*option.ShadowsocksInboundOptions); isShadowsocksOptions {
				err = managedSSMServer.UpdateUsers(common.Map(shadowsocksOptions.Users, func(user option.ShadowsocksUser) string {
					return user.Name
				}), common.Map(shadowsocksOptions.Users, func(user option.ShadowsocksUser) string {
					return user.Password
				}))
				if err != nil {
					return err
				}
				s.tracker.register(managedNode.options.Inbound, managedNode.options.Panel, managedNode.options.NodeID)
				s.tracker.updateUserLimits(managedNode.options.Inbound, users)
				s.tracker.closeRemovedUsers(managedNode.options.Inbound, users)
				s.logger.Info("reloaded users: ", managedNode.logFields(), " type=", inbound.Type(), " users=", len(users))
				return nil
			}
		}
	}
	return s.reloadNode(ctx, managedNode)
}

func (s *Service) fetchConfig(ctx context.Context, managedNode *node) (map[string]any, nodeControl, string, bool, error) {
	var response map[string]any
	etag, changed, err := s.doJSON(ctx, managedNode, http.MethodGet, "/api/v2/server/config?config_format=2", managedNode.configETag, nil, &response)
	if err != nil || !changed {
		return nil, nodeControl{}, etag, changed, err
	}
	config, control, err := splitNodeConfig(response)
	return config, control, etag, true, err
}

func (s *Service) fetchUsers(ctx context.Context, managedNode *node) ([]xboardUser, string, bool, error) {
	var response userResponse
	etag, changed, err := s.doJSON(ctx, managedNode, http.MethodGet, "/api/v2/server/user", managedNode.usersETag, nil, &response)
	if err != nil || !changed {
		return nil, etag, changed, err
	}
	if response.Users == nil {
		return nil, "", false, E.New("missing xboard users array")
	}
	for _, user := range response.Users {
		if user.ID <= 0 || user.UUID == "" {
			return nil, "", false, E.New("invalid xboard user: ", user.ID)
		}
	}
	slices.SortFunc(response.Users, func(a, b xboardUser) int {
		return cmp.Compare(a.ID, b.ID)
	})
	return response.Users, etag, true, nil
}

func (s *Service) doJSON(ctx context.Context, managedNode *node, method string, path string, etag string, body any, destination any) (string, bool, error) {
	requestURL, err := xboardURL(managedNode, path)
	if err != nil {
		return "", false, err
	}
	return doRequest(ctx, managedNode.panel.client, method, requestURL, path, managedNode.panel.options.Token, etag, body, destination)
}

func doRequest(ctx context.Context, client *http.Client, method string, requestURL string, path string, token string, etag string, body any, destination any) (string, bool, error) {
	var bodyReader *bytes.Reader
	if body != nil {
		bodyBytes, err := json.Marshal(body)
		if err != nil {
			return "", false, err
		}
		bodyReader = bytes.NewReader(bodyBytes)
	} else {
		bodyReader = bytes.NewReader(nil)
	}
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, method, requestURL, bodyReader)
	if err != nil {
		return "", false, sanitizeURLError(err)
	}
	request.Header.Set("Accept", "application/json")
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if etag != "" {
		request.Header.Set("If-None-Match", etag)
	}
	response, err := client.Do(request)
	if err != nil {
		return "", false, sanitizeURLError(err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 64<<10))
		_ = response.Body.Close()
	}()
	if response.StatusCode == http.StatusNotModified {
		return etag, false, nil
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		responseBody, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
		if path == machineReportPath && (response.StatusCode == http.StatusNotFound || response.StatusCode == http.StatusMethodNotAllowed) {
			return "", false, errBatchReportUnsupported
		}
		if path == machineNodesPath && response.StatusCode == http.StatusForbidden {
			var denial struct{ Message string }
			if response.Header.Get("X-Xboard-Machine-State") == "unavailable" ||
				(json.Unmarshal(responseBody, &denial) == nil && denial.Message == "Machine not found or disabled") {
				return "", false, errMachineUnavailable
			}
		}
		return "", false, E.New(method, " ", path, " unexpected status: ", response.Status, ": ", string(responseBody))
	}
	if destination != nil {
		err = json.NewDecoder(io.LimitReader(response.Body, maxResponseBodyBytes)).Decode(destination)
		if err != nil {
			return "", false, E.Cause(err, method, " ", path, " decode response")
		}
	}
	return response.Header.Get("ETag"), true, nil
}

func sanitizeURLError(err error) error {
	if err == nil {
		return nil
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) && urlErr.URL != "" {
		cloned := *urlErr
		cloned.URL = redactURLToken(urlErr.URL)
		return &cloned
	}
	return err
}

func redactURLToken(raw string) string {
	parsed, err := url.Parse(raw)
	if err != nil {
		return raw
	}
	query := parsed.Query()
	if query.Has("token") {
		query.Set("token", "REDACTED")
		parsed.RawQuery = query.Encode()
		return parsed.String()
	}
	return raw
}

func (s *Service) reportNode(ctx context.Context, managedNode *node) error {
	managedNode.reportAccess.Lock()
	defer managedNode.reportAccess.Unlock()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	hasQueued, err := s.reportNodeLocked(ctx, managedNode)
	if err == nil && hasQueued && ctx.Err() == nil {
		_, err = s.reportNodeLocked(ctx, managedNode)
	}
	return err
}

func (s *Service) reportNodeLocked(ctx context.Context, managedNode *node) (bool, error) {
	s.access.Lock()
	capabilities := managedNode.control.Capabilities
	s.access.Unlock()
	batch, stageErr := s.stageTraffic(managedNode)
	if stageErr != nil {
		if !capabilities.Parts {
			return false, stageErr
		}
		batch = &trafficBatch{}
	}
	traffic := batch.Traffic
	alive := s.tracker.takeAlive(managedNode.options.Inbound)
	reportTraffic := traffic
	if reportTraffic == nil && !capabilities.Parts {
		reportTraffic = make(map[string][2]int64)
	}
	body := s.buildNodeReport(managedNode, reportTraffic, alive)
	if len(traffic) > 0 {
		body["report_stream"] = batch.Stream
		body["report_seq"] = batch.Sequence
	}
	if capabilities.Parts {
		body["report_parts"] = true
		if len(traffic) == 0 {
			delete(body, "traffic")
		}
	}
	var ack reportResponse
	_, _, err := s.doJSON(ctx, managedNode, http.MethodPost, "/api/v2/server/report", "", body, &ack)
	if err == nil && !capabilities.Parts && !ack.Data {
		err = E.New("xboard report was not acknowledged")
	}
	if err != nil {
		s.tracker.restoreAlive(managedNode.options.Inbound, alive)
		return false, E.Errors(stageErr, err)
	}
	trafficErr, statusErr := ack.check(capabilities, batch)
	if statusErr != nil {
		s.tracker.restoreAlive(managedNode.options.Inbound, alive)
	}
	if trafficErr != nil {
		var rejectErr *reportRejectError
		if errors.As(trafficErr, &rejectErr) && rejectErr.code == http.StatusConflict && len(traffic) > 0 {
			managedNode.consecutiveConflicts++
			if managedNode.consecutiveConflicts >= maxConflictRetries {
				if rotateErr := s.journal.rotateStream(managedNode, batch.Stream, batch.Sequence); rotateErr == nil {
					managedNode.consecutiveConflicts = 0
					s.logger.Warn("rotated xboard traffic stream after repeated 409 conflicts: ", managedNode.logFields())
				}
			}
		} else {
			managedNode.consecutiveConflicts = 0
		}
	}
	if stageErr != nil || trafficErr != nil {
		return false, E.Errors(stageErr, trafficErr, statusErr)
	}
	managedNode.consecutiveConflicts = 0
	var hasQueued bool
	if len(traffic) > 0 {
		updated, err := s.journal.update(managedNode, func(current *trafficBatch) error {
			if current.Stream != batch.Stream || current.Sequence != batch.Sequence {
				return E.New("xboard traffic batch changed before acknowledgement")
			}
			current.Traffic = nil
			return nil
		})
		if err != nil {
			return false, E.Errors(err, statusErr)
		}
		hasQueued = len(updated.Queued) > 0
	}
	var upload, download int64
	for _, value := range traffic {
		if len(value) == 2 {
			upload += value[0]
			download += value[1]
		}
	}
	s.logger.Info("reported traffic: ", managedNode.logFields(), " users=", len(traffic), " upload=", upload, " download=", download)
	return hasQueued, statusErr
}

func (s *Service) buildNodeReport(managedNode *node, traffic map[string][2]int64, alive map[int][]string) map[string]any {
	online := s.tracker.readOnline(managedNode.options.Inbound)
	status := s.status.sample()
	status.KernelStatus = s.kernelStatus(managedNode)
	return map[string]any{
		"traffic": traffic,
		"online":  online,
		"alive":   alive,
		"status":  status,
		"metrics": s.buildNodeMetrics(managedNode, online, "report"),
	}
}

func (s *Service) buildNodeMetrics(managedNode *node, online map[int]int, consumer string) map[string]any {
	uploadSpeed, downloadSpeed := s.tracker.readTrafficRate(managedNode.options.Inbound, consumer)
	s.access.Lock()
	totalUsers := len(managedNode.users)
	s.access.Unlock()
	apiSuccess := managedNode.apiSuccess.Load()
	apiFailure := managedNode.apiFailure.Load()
	if apiSuccess == 0 && apiFailure == 0 {
		apiSuccess = s.apiSuccess.Load()
		apiFailure = s.apiFailure.Load()
	}
	return map[string]any{
		"uptime":             int64(time.Since(s.startTime).Seconds()),
		"goroutines":         runtime.NumGoroutine(),
		"active_connections": totalOnline(online),
		"total_connections":  s.tracker.totalConnections(managedNode.options.Inbound),
		"active_users":       len(online),
		"total_users":        totalUsers,
		"inbound_speed":      downloadSpeed,
		"outbound_speed":     uploadSpeed,
		"api": map[string]any{
			"success": apiSuccess,
			"failure": apiFailure,
		},
		"ws": map[string]any{
			"enabled":   managedNode.panel.websocket,
			"connected": managedNode.wsConnected.Load() || managedNode.panel.wsConnected.Load(),
		},
		"kernel_status": s.kernelStatus(managedNode),
	}
}

func (s *Service) buildWebSocketStatus(managedNode *node) map[string]any {
	return s.buildNodeMetrics(managedNode, s.tracker.readOnline(managedNode.options.Inbound), "ws")
}

func (s *Service) kernelStatus(managedNode *node) bool {
	if s.ctx.Err() != nil {
		return false
	}
	if s.inboundManager == nil {
		return false
	}
	_, loaded := s.inboundManager.Get(managedNode.options.Inbound)
	return loaded
}

type statusUsage struct {
	Total uint64 `json:"total"`
	Used  uint64 `json:"used"`
}

type nodeStatus struct {
	CPU          float64     `json:"cpu"`
	Mem          statusUsage `json:"mem"`
	Swap         statusUsage `json:"swap"`
	Disk         statusUsage `json:"disk"`
	KernelStatus bool        `json:"kernel_status"`
}

const statusSampleInterval = 10 * time.Second

type statusSampler struct {
	access sync.Mutex
	last   time.Time
	status nodeStatus
}

func (s *statusSampler) sample() nodeStatus {
	s.access.Lock()
	defer s.access.Unlock()
	now := time.Now()
	if !s.last.IsZero() && now.Sub(s.last) < statusSampleInterval {
		return s.status
	}
	s.status = runtimeStatus()
	s.last = now
	return s.status
}

func runtimeStatus() nodeStatus {
	var status nodeStatus
	if cpuPercent, err := cpu.Percent(0, false); err == nil && len(cpuPercent) > 0 {
		status.CPU = cpuPercent[0]
	}
	if memoryStat, err := mem.VirtualMemory(); err == nil {
		status.Mem = statusUsage{
			Total: memoryStat.Total,
			Used:  memoryStat.Used,
		}
	}
	if swapStat, err := mem.SwapMemory(); err == nil {
		status.Swap = statusUsage{
			Total: swapStat.Total,
			Used:  swapStat.Used,
		}
	}
	if diskStat, err := disk.Usage(diskStatusPath()); err == nil {
		status.Disk = statusUsage{
			Total: diskStat.Total,
			Used:  diskStat.Used,
		}
	}
	return status
}

func diskStatusPath() string {
	workingDir, err := os.Getwd()
	if err != nil {
		return string(filepath.Separator)
	}
	volume := filepath.VolumeName(workingDir)
	if volume == "" {
		return string(filepath.Separator)
	}
	return volume + string(filepath.Separator)
}

func totalOnline(online map[int]int) int64 {
	var total int64
	for _, value := range online {
		if value > 0 {
			total += int64(value)
		}
	}
	return total
}

func resolvePanelURL(rawBaseURL string, requestPath string) (*url.URL, error) {
	baseURL, err := url.Parse(rawBaseURL)
	if err != nil {
		return nil, err
	}
	relative, err := url.Parse(requestPath)
	if err != nil {
		return nil, err
	}
	resolved := *baseURL
	basePath := strings.TrimRight(baseURL.Path, "/")
	if basePath != "" && strings.HasPrefix(relative.Path, "/") {
		resolved.Path = path.Clean(basePath + relative.Path)
		resolved.RawPath = ""
		resolved.RawQuery = relative.RawQuery
		resolved.Fragment = relative.Fragment
		return &resolved, nil
	}
	return baseURL.ResolveReference(relative), nil
}

func xboardURL(managedNode *node, path string) (string, error) {
	requestURL, err := resolvePanelURL(managedNode.panel.options.URL, path)
	if err != nil {
		return "", err
	}
	query := requestURL.Query()
	query.Set("token", managedNode.panel.options.Token)
	query.Set("node_id", F.ToString(managedNode.options.NodeID))
	if managedNode.panel.machineID > 0 {
		query.Set("machine_id", F.ToString(managedNode.panel.machineID))
	} else if managedNode.options.NodeType != "" {
		query.Set("node_type", managedNode.options.NodeType)
	}
	requestURL.RawQuery = query.Encode()
	return requestURL.String(), nil
}

func cloneMap(input map[string]any) map[string]any {
	output := make(map[string]any, len(input))
	maps.Copy(output, input)
	return output
}

func resolveListen(listen string, listenUnix string, config map[string]any) (string, string) {
	if listen != "" || listenUnix != "" {
		return listen, listenUnix
	}
	if panelListenUnix, loaded := stringValue(config, "listen_unix"); loaded && panelListenUnix != "" {
		return "", panelListenUnix
	}
	panelListen, _ := stringValue(config, "listen_ip")
	return panelListen, ""
}

func nodeType(protocol string) string {
	if protocol == "hysteria" {
		return C.TypeHysteria
	}
	return protocol
}

func defaultInboundOptions(inboundType string, listenString string, listenUnix string) (any, error) {
	var listenOptions option.ListenOptions
	if listenUnix != "" {
		switch inboundType {
		case C.TypeTrojan, C.TypeVMess:
		default:
			return nil, E.New("listen_unix is not supported by xboard inbound type: ", inboundType)
		}
		listenOptions.ListenUnix = listenUnix
	} else {
		listen := netip.IPv6Unspecified()
		if listenString != "" {
			listenAddr, err := netip.ParseAddr(listenString)
			if err != nil {
				return nil, E.Cause(err, "parse xboard listen")
			}
			listen = listenAddr
		}
		listenOptions.Listen = (*badoption.Addr)(&listen)
	}
	switch inboundType {
	case C.TypeShadowsocks:
		return &option.ShadowsocksInboundOptions{ListenOptions: listenOptions}, nil
	case C.TypeVMess:
		return &option.VMessInboundOptions{ListenOptions: listenOptions}, nil
	case C.TypeVLESS:
		return &option.VLESSInboundOptions{ListenOptions: listenOptions}, nil
	case C.TypeTrojan:
		return &option.TrojanInboundOptions{ListenOptions: listenOptions}, nil
	case C.TypeHysteria:
		return &option.HysteriaInboundOptions{ListenOptions: listenOptions}, nil
	case C.TypeHysteria2:
		return &option.Hysteria2InboundOptions{ListenOptions: listenOptions}, nil
	case C.TypeTUIC:
		return &option.TUICInboundOptions{ListenOptions: listenOptions}, nil
	case C.TypeAnyTLS:
		return &option.AnyTLSInboundOptions{ListenOptions: listenOptions}, nil
	case C.TypeSOCKS:
		return &option.SocksInboundOptions{ListenOptions: listenOptions}, nil
	case C.TypeHTTP:
		return &option.HTTPMixedInboundOptions{ListenOptions: listenOptions}, nil
	case C.TypeNaive:
		return &option.NaiveInboundOptions{ListenOptions: listenOptions}, nil
	default:
		return nil, E.New("unsupported xboard inbound type: ", inboundType)
	}
}

func cloneOptions(options any) any {
	value := reflect.ValueOf(options)
	if !value.IsValid() {
		return nil
	}
	if value.Kind() == reflect.Ptr {
		cloned := reflect.New(value.Elem().Type())
		cloned.Elem().Set(value.Elem())
		return cloned.Interface()
	}
	cloned := reflect.New(value.Type())
	cloned.Elem().Set(value)
	return cloned.Interface()
}

func applyUsersAndConfig(inboundType string, options any, config map[string]any, users []xboardUser) error {
	switch inboundType {
	case C.TypeShadowsocks:
		typedOptions := options.(*option.ShadowsocksInboundOptions)
		if method, loaded := stringValue(config, "cipher"); loaded && method != "" {
			typedOptions.Method = method
		}
		if serverKey, loaded := stringValue(config, "server_key"); loaded && serverKey != "" {
			typedOptions.Password = serverKey
		}
		serverKeySize, userKeySize, is2022 := shadowsocks2022KeySize(typedOptions.Method)
		if is2022 {
			typedOptions.Password = base64Key(typedOptions.Password, serverKeySize)
		}
		typedOptions.Users = common.Map(users, func(user xboardUser) option.ShadowsocksUser {
			password := user.UUID
			if is2022 {
				password = base64Key(password, userKeySize)
			}
			return option.ShadowsocksUser{Name: F.ToString(user.ID), Password: password}
		})
	case C.TypeVMess:
		typedOptions := options.(*option.VMessInboundOptions)
		typedOptions.Users = common.Map(users, func(user xboardUser) option.VMessUser {
			return option.VMessUser{Name: F.ToString(user.ID), UUID: user.UUID}
		})
	case C.TypeVLESS:
		typedOptions := options.(*option.VLESSInboundOptions)
		flow, _ := stringValue(config, "flow")
		typedOptions.Users = common.Map(users, func(user xboardUser) option.VLESSUser {
			return option.VLESSUser{Name: F.ToString(user.ID), UUID: user.UUID, Flow: flow}
		})
	case C.TypeTrojan:
		typedOptions := options.(*option.TrojanInboundOptions)
		typedOptions.Users = common.Map(users, func(user xboardUser) option.TrojanUser {
			return option.TrojanUser{Name: F.ToString(user.ID), Password: user.UUID}
		})
	case C.TypeHysteria:
		typedOptions := options.(*option.HysteriaInboundOptions)
		if up, loaded := intValue(config, "up_mbps"); loaded && up > 0 {
			typedOptions.UpMbps = up
		}
		if down, loaded := intValue(config, "down_mbps"); loaded && down > 0 {
			typedOptions.DownMbps = down
		}
		if obfs, loaded := stringValue(config, "obfs"); loaded && obfs != "" {
			typedOptions.Obfs = obfs
		}
		typedOptions.Users = common.Map(users, func(user xboardUser) option.HysteriaUser {
			return option.HysteriaUser{Name: F.ToString(user.ID), AuthString: user.UUID}
		})
	case C.TypeHysteria2:
		typedOptions := options.(*option.Hysteria2InboundOptions)
		if up, loaded := intValue(config, "up_mbps"); loaded && up > 0 {
			typedOptions.UpMbps = up
		}
		if down, loaded := intValue(config, "down_mbps"); loaded && down > 0 {
			typedOptions.DownMbps = down
		}
		if ignore, loaded := boolValue(config, "ignore_client_bandwidth"); loaded {
			typedOptions.IgnoreClientBandwidth = ignore
		}
		if obfsType, loaded := stringValue(config, "obfs"); loaded && obfsType != "" {
			obfsPassword, _ := firstStringValue(config, "obfs-password", "obfs_password")
			typedOptions.Obfs = &option.Hysteria2Obfs{
				Type:     obfsType,
				Password: obfsPassword,
			}
		}
		typedOptions.Users = common.Map(users, func(user xboardUser) option.Hysteria2User {
			return option.Hysteria2User{Name: F.ToString(user.ID), Password: user.UUID}
		})
	case C.TypeTUIC:
		typedOptions := options.(*option.TUICInboundOptions)
		if cc, loaded := stringValue(config, "congestion_control"); loaded && cc != "" {
			typedOptions.CongestionControl = cc
		}
		if zeroRTT, loaded := boolValue(config, "zero_rtt_handshake"); loaded {
			typedOptions.ZeroRTTHandshake = zeroRTT
		}
		if authTimeout, loaded := stringValue(config, "auth_timeout"); loaded && authTimeout != "" {
			if duration, err := time.ParseDuration(authTimeout); err == nil && duration > 0 {
				typedOptions.AuthTimeout = badoption.Duration(duration)
			}
		}
		if heartbeat, loaded := stringValue(config, "heartbeat"); loaded && heartbeat != "" {
			if duration, err := time.ParseDuration(heartbeat); err == nil && duration > 0 {
				typedOptions.Heartbeat = badoption.Duration(duration)
			}
		}
		typedOptions.Users = common.Map(users, func(user xboardUser) option.TUICUser {
			return option.TUICUser{Name: F.ToString(user.ID), UUID: user.UUID, Password: user.UUID}
		})
	case C.TypeAnyTLS:
		typedOptions := options.(*option.AnyTLSInboundOptions)
		if paddingScheme, loaded := stringListValue(config, "padding_scheme"); loaded && len(paddingScheme) > 0 {
			typedOptions.PaddingScheme = paddingScheme
		}
		typedOptions.Users = common.Map(users, func(user xboardUser) option.AnyTLSUser {
			return option.AnyTLSUser{Name: F.ToString(user.ID), Password: user.UUID}
		})
	case C.TypeSOCKS:
		typedOptions := options.(*option.SocksInboundOptions)
		typedOptions.Users = common.Map(users, func(user xboardUser) auth.User {
			return auth.User{Username: F.ToString(user.ID), Password: user.UUID}
		})
	case C.TypeHTTP:
		typedOptions := options.(*option.HTTPMixedInboundOptions)
		typedOptions.Users = common.Map(users, func(user xboardUser) auth.User {
			return auth.User{Username: F.ToString(user.ID), Password: user.UUID}
		})
	case C.TypeNaive:
		typedOptions := options.(*option.NaiveInboundOptions)
		typedOptions.Users = common.Map(users, func(user xboardUser) auth.User {
			return auth.User{Username: F.ToString(user.ID), Password: user.UUID}
		})
	default:
		return E.New("unsupported xboard inbound type: ", inboundType)
	}
	return nil
}

func shadowsocks2022KeySize(method string) (int, int, bool) {
	switch method {
	case "2022-blake3-aes-128-gcm":
		return 16, 16, true
	case "2022-blake3-aes-256-gcm", "2022-blake3-chacha20-poly1305":
		return 32, 32, true
	default:
		return 0, 0, false
	}
}

func base64Key(value string, size int) string {
	if size <= 0 || value == "" {
		return value
	}
	if decoded, err := base64.StdEncoding.DecodeString(value); err == nil && len(decoded) == size {
		return value
	}
	if len(value) > size {
		value = value[:size]
	}
	return base64.StdEncoding.EncodeToString([]byte(value))
}

func applyManualTLSConfig(options any, manualTLS *option.InboundTLSOptions) {
	if manualTLS == nil {
		return
	}
	tlsOptions, loaded := options.(option.InboundTLSOptionsWrapper)
	if !loaded {
		return
	}
	tlsValue := *manualTLS
	tlsOptions.ReplaceInboundTLSOptions(&tlsValue)
}

func applyTransportConfig(options any, manualTransport *option.V2RayTransportOptions, config map[string]any) {
	if manualTransport != nil {
		setTransport(options, manualTransport)
		return
	}
	transport := transportFromConfig(config)
	if transport != nil {
		setTransport(options, transport)
	}
}

func setTransport(options any, transport *option.V2RayTransportOptions) {
	value := reflect.Indirect(reflect.ValueOf(options))
	if !value.IsValid() || value.Kind() != reflect.Struct {
		return
	}
	field := value.FieldByName("Transport")
	if field.IsValid() && field.CanSet() && field.Kind() == reflect.Ptr && field.Type() == reflect.TypeFor[*option.V2RayTransportOptions]() {
		transportValue := *transport
		field.Set(reflect.ValueOf(&transportValue))
	}
}

func transportFromConfig(config map[string]any) *option.V2RayTransportOptions {
	network, loaded := stringValue(config, "network")
	if !loaded || network == "" {
		return nil
	}
	networkSettings, _ := mapValue(config, "networkSettings")
	if networkSettings == nil {
		networkSettings, _ = mapValue(config, "network_settings")
	}
	switch network {
	case "tcp":
		header, _ := mapValue(networkSettings, "header")
		if headerType, _ := stringValue(header, "type"); headerType != "http" {
			return nil
		}
		transport := &option.V2RayTransportOptions{Type: C.V2RayTransportTypeHTTP}
		request, _ := mapValue(header, "request")
		if paths, loaded := stringListValue(request, "path"); loaded && len(paths) > 0 {
			transport.HTTPOptions.Path = paths[0]
		}
		if headers, loaded := mapValue(request, "headers"); loaded {
			if hosts, loaded := stringListValue(headers, "Host"); loaded {
				transport.HTTPOptions.Host = hosts
			}
		}
		return transport
	case "ws", "websocket":
		transport := &option.V2RayTransportOptions{Type: C.V2RayTransportTypeWebsocket}
		if path, loaded := stringValue(networkSettings, "path"); loaded {
			transport.WebsocketOptions.Path = path
		}
		if headers, loaded := mapValue(networkSettings, "headers"); loaded {
			if host, loaded := firstStringValue(headers, "Host", "host"); loaded {
				transport.WebsocketOptions.Headers = badoption.HTTPHeader{"Host": badoption.Listable[string]{host}}
			}
		}
		if maxEarlyData, loaded := intValue(networkSettings, "max_early_data"); loaded && maxEarlyData > 0 {
			transport.WebsocketOptions.MaxEarlyData = uint32(maxEarlyData)
		}
		if headerName, loaded := stringValue(networkSettings, "early_data_header_name"); loaded && headerName != "" {
			transport.WebsocketOptions.EarlyDataHeaderName = headerName
		}
		return transport
	case "h2", "http":
		transport := &option.V2RayTransportOptions{Type: C.V2RayTransportTypeHTTP}
		if path, loaded := stringValue(networkSettings, "path"); loaded {
			transport.HTTPOptions.Path = path
		}
		if hosts, loaded := stringListValue(networkSettings, "host"); loaded {
			transport.HTTPOptions.Host = hosts
		}
		return transport
	case "quic":
		return &option.V2RayTransportOptions{Type: C.V2RayTransportTypeQUIC}
	case "grpc":
		transport := &option.V2RayTransportOptions{Type: C.V2RayTransportTypeGRPC}
		if serviceName, loaded := firstStringValue(networkSettings, "serviceName", "service_name"); loaded {
			transport.GRPCOptions.ServiceName = serviceName
		}
		return transport
	case "httpupgrade":
		transport := &option.V2RayTransportOptions{Type: C.V2RayTransportTypeHTTPUpgrade}
		if path, loaded := stringValue(networkSettings, "path"); loaded {
			transport.HTTPUpgradeOptions.Path = path
		}
		if host, loaded := stringValue(networkSettings, "host"); loaded {
			transport.HTTPUpgradeOptions.Host = host
		}
		return transport
	default:
		return nil
	}
}

func setUint16Field(options any, name string, value uint16) {
	field := reflect.Indirect(reflect.ValueOf(options)).FieldByName(name)
	if field.IsValid() && field.CanSet() && field.Kind() == reflect.Uint16 {
		field.SetUint(uint64(value))
	}
}

func stringValue(config map[string]any, key string) (string, bool) {
	value, loaded := config[key]
	if !loaded || value == nil {
		return "", false
	}
	switch typedValue := value.(type) {
	case string:
		return typedValue, true
	default:
		return F.ToString(typedValue), true
	}
}

func firstStringValue(config map[string]any, keys ...string) (string, bool) {
	for _, key := range keys {
		if value, loaded := stringValue(config, key); loaded && value != "" {
			return value, true
		}
	}
	return "", false
}

func stringListValue(config map[string]any, key string) ([]string, bool) {
	value, loaded := config[key]
	if !loaded || value == nil {
		return nil, false
	}
	switch typedValue := value.(type) {
	case []string:
		return typedValue, true
	case []any:
		values := make([]string, 0, len(typedValue))
		for _, value := range typedValue {
			if value != nil {
				values = append(values, F.ToString(value))
			}
		}
		return values, true
	case string:
		return []string{typedValue}, true
	default:
		return []string{F.ToString(typedValue)}, true
	}
}

func mapValue(config map[string]any, key string) (map[string]any, bool) {
	value, loaded := config[key]
	if !loaded || value == nil {
		return nil, false
	}
	switch typedValue := value.(type) {
	case map[string]any:
		return typedValue, true
	case map[string]string:
		output := make(map[string]any, len(typedValue))
		for key, value := range typedValue {
			output[key] = value
		}
		return output, true
	default:
		return nil, false
	}
}

func boolValue(config map[string]any, key string) (bool, bool) {
	value, loaded := config[key]
	if !loaded || value == nil {
		return false, false
	}
	switch typedValue := value.(type) {
	case bool:
		return typedValue, true
	case string:
		boolValue, err := strconv.ParseBool(typedValue)
		return boolValue, err == nil
	default:
		intValue, loaded := intValue(config, key)
		return intValue != 0, loaded
	}
}

func intValue(config map[string]any, key string) (int, bool) {
	value, loaded := config[key]
	if !loaded || value == nil {
		return 0, false
	}
	switch typedValue := value.(type) {
	case int:
		return typedValue, true
	case float64:
		return int(typedValue), true
	case json.Number:
		intValue, err := typedValue.Int64()
		return int(intValue), err == nil
	case string:
		intValue, err := strconv.Atoi(typedValue)
		return intValue, err == nil
	default:
		return 0, false
	}
}

func (s *Service) handleWebSocketMessage(ctx context.Context, managedNode *node, payload []byte, pong func() error) error {
	var message struct {
		Event string         `json:"event"`
		Data  map[string]any `json:"data"`
	}
	err := json.Unmarshal(payload, &message)
	if err != nil {
		return nil
	}
	switch message.Event {
	case "auth.success":
		return nil
	case "error":
		if messageText, loaded := stringValue(message.Data, "message"); loaded && messageText != "" {
			return E.New("websocket auth failed: ", messageText)
		}
		return E.New("websocket auth failed")
	case "ping":
		if pong != nil {
			return pong()
		}
	case "sync.config", "sync.users", "sync.user.delta":
		if message.Event == "sync.user.delta" && s.tryApplyUserDelta(ctx, managedNode, message.Data) {
			return nil
		}
		s.scheduleNodeSync(ctx, managedNode, message.Event)
	case "sync.devices":
		s.applySyncDevices(managedNode, message.Data)
	}
	return nil
}

func (s *Service) buildWebSocketDeviceReport(managedNode *node) map[string]any {
	if !s.tracker.hasDeviceLimit(managedNode.options.Inbound) {
		return nil
	}
	devices := s.tracker.snapshotDevices(managedNode.options.Inbound)
	if len(devices) == 0 {
		return nil
	}
	return map[string]any{
		"node_id": managedNode.options.NodeID,
		"devices": devices,
	}
}

func (s *Service) applySyncDevices(managedNode *node, data map[string]any) {
	rawUsers, exists := data["users"]
	if !exists || rawUsers == nil {
		return
	}
	usersMap, ok := rawUsers.(map[string]any)
	if !ok {
		return
	}
	parsed := make(map[string][]string, len(usersMap))
	for uid, rawIPs := range usersMap {
		if rawIPs == nil {
			continue
		}
		switch typed := rawIPs.(type) {
		case []any:
			ips := make([]string, 0, len(typed))
			for _, item := range typed {
				if ipStr, ok := item.(string); ok {
					if normalized := normalizeUserIP(ipStr); normalized != "" {
						ips = append(ips, normalized)
					}
				}
			}
			if len(ips) > 0 {
				parsed[uid] = ips
			}
		case []string:
			ips := make([]string, 0, len(typed))
			for _, ipStr := range typed {
				if normalized := normalizeUserIP(ipStr); normalized != "" {
					ips = append(ips, normalized)
				}
			}
			if len(ips) > 0 {
				parsed[uid] = ips
			}
		}
	}
	s.tracker.updateRemoteDevices(managedNode.options.Inbound, parsed)
}

func (s *Service) syncAliveList(ctx context.Context, managedNode *node) error {
	var response struct {
		Alive map[string]int `json:"alive"`
	}
	_, _, err := s.doJSON(ctx, managedNode, http.MethodGet, "/api/v2/server/alivelist", "", nil, &response)
	if err != nil {
		return err
	}
	s.tracker.updateRemoteDeviceCounts(managedNode.options.Inbound, response.Alive)
	return nil
}

func (s *Service) tryApplyUserDelta(ctx context.Context, managedNode *node, data map[string]any) bool {
	if len(data) == 0 {
		return false
	}
	action, loaded := stringValue(data, "action")
	if !loaded || (action != "add" && action != "remove") {
		return false
	}
	rawUsers, exists := data["users"]
	if !exists || rawUsers == nil {
		return false
	}
	encoded, err := json.Marshal(rawUsers)
	if err != nil {
		return false
	}
	var deltaUsers []xboardUser
	if err := json.Unmarshal(encoded, &deltaUsers); err != nil || len(deltaUsers) == 0 {
		return false
	}
	for _, u := range deltaUsers {
		if u.ID <= 0 || (action == "add" && u.UUID == "") {
			return false
		}
	}
	managedNode.syncAccess.Lock()
	defer managedNode.syncAccess.Unlock()
	if managedNode.closed.Load() {
		return true
	}
	s.access.Lock()
	if managedNode.config == nil || managedNode.users == nil {
		s.access.Unlock()
		return false
	}
	byID := make(map[int]xboardUser, len(managedNode.users)+len(deltaUsers))
	for _, u := range managedNode.users {
		byID[u.ID] = u
	}
	for _, u := range deltaUsers {
		if action == "add" {
			byID[u.ID] = u
		} else {
			delete(byID, u.ID)
		}
	}
	nextUsers := make([]xboardUser, 0, len(byID))
	for _, u := range byID {
		nextUsers = append(nextUsers, u)
	}
	slices.SortFunc(nextUsers, func(a, b xboardUser) int {
		return cmp.Compare(a.ID, b.ID)
	})
	if reflect.DeepEqual(managedNode.users, nextUsers) {
		s.access.Unlock()
		return true
	}
	managedNode.users = nextUsers
	managedNode.usersETag = ""
	s.access.Unlock()
	err = s.reloadNodeUsers(ctx, managedNode)
	s.setPendingReload(managedNode, err != nil)
	if err != nil {
		s.logger.Warn("websocket delta user reload failed: ", managedNode.logFields(), ": ", err)
		return false
	}
	s.saveNodeCache(managedNode, true)
	return true
}

func (s *Service) scheduleNodeSync(ctx context.Context, managedNode *node, event string) {
	managedNode.eventAccess.Lock()
	defer managedNode.eventAccess.Unlock()
	if event == "sync.config" {
		managedNode.pendingEvents |= syncConfig
	} else {
		managedNode.pendingEvents |= syncUsers
	}
	if managedNode.syncScheduled {
		return
	}
	managedNode.syncScheduled = true
	s.goWorker(func() {
		defer func() {
			managedNode.eventAccess.Lock()
			managedNode.syncScheduled = false
			managedNode.eventAccess.Unlock()
		}()
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(50 * time.Millisecond):
			}
			managedNode.eventAccess.Lock()
			resources := managedNode.pendingEvents
			managedNode.pendingEvents = 0
			managedNode.eventAccess.Unlock()
			err := s.syncResources(ctx, managedNode, resources, false)
			if err != nil {
				s.recordAPIFailure(managedNode)
				s.logger.Warn("websocket pull sync failed: ", managedNode.logFields(), ": ", err)
			} else {
				s.recordAPISuccess(managedNode)
			}
			managedNode.eventAccess.Lock()
			if managedNode.pendingEvents == 0 {
				managedNode.eventAccess.Unlock()
				return
			}
			managedNode.eventAccess.Unlock()
		}
	})
}

type handshakeResult struct {
	enabled   bool
	url       string
	reason    string
	syncModes []string
}

func (r handshakeResult) preferredSyncMode() string {
	if slices.Contains(r.syncModes, "delta") {
		return "delta"
	}
	return "notify"
}

func (s *Service) handshake(ctx context.Context, managedNode *node) (handshakeResult, error) {
	requestURL, err := xboardURL(managedNode, handshakePath)
	if err != nil {
		return handshakeResult{}, err
	}
	return requestHandshake(ctx, managedNode.panel.client, requestURL, managedNode.panel.options.Token)
}

func requestHandshake(ctx context.Context, client *http.Client, requestURL string, token string) (handshakeResult, error) {
	var response struct {
		WebSocket struct {
			Enabled   bool     `json:"enabled"`
			URL       string   `json:"ws_url"`
			Reason    string   `json:"reason"`
			SyncModes []string `json:"sync_modes"`
		} `json:"websocket"`
	}
	_, _, err := doRequest(ctx, client, http.MethodPost, requestURL, handshakePath, token, "", nil, &response)
	if err != nil {
		return handshakeResult{}, err
	}
	return handshakeResult{
		enabled:   response.WebSocket.Enabled,
		url:       response.WebSocket.URL,
		reason:    response.WebSocket.Reason,
		syncModes: response.WebSocket.SyncModes,
	}, nil
}

func wsWriteJSON(ctx context.Context, conn *websocket.Conn, value any) error {
	content, err := json.Marshal(value)
	if err != nil {
		return err
	}
	writeCtx, cancel := context.WithTimeout(ctx, webSocketWriteTimeout)
	defer cancel()
	return conn.Write(writeCtx, websocket.MessageText, content)
}

var _ adapter.ConnectionTracker = (*trafficTracker)(nil)

type trafficTracker struct {
	access   sync.RWMutex
	inbounds map[string]*inboundTracker
}

type inboundTracker struct {
	access               sync.Mutex
	identity             nodeIdentity
	traffic              map[string]*userTraffic
	archivedUpload       int64
	archivedDownload     int64
	online               map[string]*atomic.Int64
	departed             map[int]struct{}
	connectionTotal      atomic.Int64
	rates                map[string]*trafficRate
	active               map[string]map[io.Closer]struct{}
	limits               map[string]*userLimit
	devices              map[string]map[string]int
	remoteDevices        map[string]map[string]struct{}
	remoteDevicesUpdated time.Time
	remoteCounts         map[string]int
	remoteCountsUpdated  time.Time
}

type nodeIdentity struct {
	panel  string
	nodeID int
}

type userTraffic struct {
	upload        atomic.Int64
	download      atomic.Int64
	uploadTotal   atomic.Int64
	downloadTotal atomic.Int64
}

type trafficRate struct {
	lastTime          time.Time
	lastUploadTotal   int64
	lastDownloadTotal int64
	uploadSpeed       int64
	downloadSpeed     int64
}

type userLimit struct {
	speedBytes      atomic.Int64
	deviceLimit     int
	uploadLimiter   atomic.Pointer[rate.Limiter]
	downloadLimiter atomic.Pointer[rate.Limiter]
}

type userDeviceLease struct {
	tracker *trafficTracker
	entry   *inboundTracker
	inbound string
	user    string
	ip      string
	once    sync.Once
}

func newTrafficTracker() *trafficTracker {
	return &trafficTracker{
		inbounds: make(map[string]*inboundTracker),
	}
}

func newInboundTracker(panel string, nodeID int) *inboundTracker {
	return &inboundTracker{
		identity: nodeIdentity{panel: panel, nodeID: nodeID},
		traffic:  make(map[string]*userTraffic),
		online:   make(map[string]*atomic.Int64),
		departed: make(map[int]struct{}),
		rates:    make(map[string]*trafficRate),
		active:   make(map[string]map[io.Closer]struct{}),
		limits:   make(map[string]*userLimit),
		devices:  make(map[string]map[string]int),
	}
}

func (t *trafficTracker) get(inbound string) *inboundTracker {
	if inbound == "" {
		return nil
	}
	t.access.RLock()
	entry := t.inbounds[inbound]
	t.access.RUnlock()
	return entry
}

func (t *trafficTracker) register(inbound string, panel string, nodeID int) {
	t.access.Lock()
	entry := t.inbounds[inbound]
	if entry == nil {
		entry = newInboundTracker(panel, nodeID)
		t.inbounds[inbound] = entry
		t.access.Unlock()
		return
	}
	t.access.Unlock()
	entry.access.Lock()
	entry.identity = nodeIdentity{panel: panel, nodeID: nodeID}
	entry.access.Unlock()
}

func (t *trafficTracker) updateUserLimits(inbound string, users []xboardUser) {
	entry := t.get(inbound)
	if entry == nil {
		return
	}
	entry.access.Lock()
	defer entry.access.Unlock()
	currentLimits := entry.limits
	nextLimits := make(map[string]*userLimit, len(users))
	for _, user := range users {
		userName := F.ToString(user.ID)
		limit := currentLimits[userName]
		if limit == nil {
			limit = new(userLimit)
		}
		limit.deviceLimit = user.DeviceLimit
		limit.setSpeed(speedLimitBytes(user.SpeedLimit))
		nextLimits[userName] = limit
	}
	entry.limits = nextLimits
}

func (t *trafficTracker) RoutedConnection(ctx context.Context, conn net.Conn, metadata adapter.InboundContext, _ adapter.Rule, _ adapter.Outbound) net.Conn {
	sourceIP := sourceIPString(metadata)
	entry, traffic, online, limit, deviceLease, allowed := t.prepareUserEntry(metadata.Inbound, metadata.User, sourceIP)
	if !allowed {
		_ = conn.Close()
		return conn
	}
	if traffic == nil {
		return conn
	}
	online.Add(1)
	var tracked net.Conn = bufio.NewInt64CounterConn(conn, []*atomic.Int64{&traffic.upload, &traffic.uploadTotal}, []*atomic.Int64{&traffic.download, &traffic.downloadTotal})
	if limit != nil && limit.speedBytes.Load() > 0 {
		tracked = &limitedUserConn{Conn: tracked, limit: limit, ctx: ctx}
	}
	trackedConn := &trackedUserConn{
		Conn:        tracked,
		online:      online,
		tracker:     t,
		entry:       entry,
		inbound:     metadata.Inbound,
		user:        metadata.User,
		deviceLease: deviceLease,
	}
	entry.addActive(metadata.User, trackedConn)
	return trackedConn
}

func (t *trafficTracker) RoutedPacketConnection(ctx context.Context, conn N.PacketConn, metadata adapter.InboundContext, _ adapter.Rule, _ adapter.Outbound) N.PacketConn {
	sourceIP := sourceIPString(metadata)
	entry, traffic, online, limit, deviceLease, allowed := t.prepareUserEntry(metadata.Inbound, metadata.User, sourceIP)
	if !allowed {
		_ = conn.Close()
		return conn
	}
	if traffic == nil {
		return conn
	}
	online.Add(1)
	var tracked N.PacketConn = bufio.NewInt64CounterPacketConn(conn, []*atomic.Int64{&traffic.upload, &traffic.uploadTotal}, nil, []*atomic.Int64{&traffic.download, &traffic.downloadTotal}, nil)
	if limit != nil && limit.speedBytes.Load() > 0 {
		tracked = &limitedUserPacketConn{PacketConn: tracked, limit: limit, ctx: ctx}
	}
	trackedConn := &trackedUserPacketConn{
		PacketConn:  tracked,
		online:      online,
		tracker:     t,
		entry:       entry,
		inbound:     metadata.Inbound,
		user:        metadata.User,
		deviceLease: deviceLease,
	}
	entry.addActive(metadata.User, trackedConn)
	return trackedConn
}

func (t *trafficTracker) RoutedFlow(ctx context.Context, metadata adapter.InboundContext, _ adapter.Rule, _ adapter.Outbound) tun.FlowTracker {
	sourceIP := sourceIPString(metadata)
	entry, traffic, online, _, deviceLease, allowed := t.prepareUserEntry(metadata.Inbound, metadata.User, sourceIP)
	if !allowed {
		return &rejectedUserFlow{}
	}
	if traffic == nil {
		return nil
	}
	online.Add(1)
	flow := &trackedUserFlow{
		traffic:     traffic,
		online:      online,
		tracker:     t,
		entry:       entry,
		inbound:     metadata.Inbound,
		user:        metadata.User,
		deviceLease: deviceLease,
	}
	entry.addActive(metadata.User, flow)
	return flow
}

var _ tun.FlowTracker = (*rejectedUserFlow)(nil)

type rejectedUserFlow struct{}

func (f *rejectedUserFlow) AttachFlow(handle tun.FlowHandle) {
	handle.CloseFlow()
}

func (f *rejectedUserFlow) CountForward(n int) {
}

func (f *rejectedUserFlow) CountReverse(n int) {
}

func (f *rejectedUserFlow) FlowEstablished() {
}

func (f *rejectedUserFlow) CloseFlow(reason tun.FlowCloseReason) {
}

var _ tun.FlowTracker = (*trackedUserFlow)(nil)

type trackedUserFlow struct {
	traffic     *userTraffic
	online      *atomic.Int64
	tracker     *trafficTracker
	entry       *inboundTracker
	inbound     string
	user        string
	deviceLease *userDeviceLease
	handle      tun.FlowHandle
	once        sync.Once
}

func (f *trackedUserFlow) AttachFlow(handle tun.FlowHandle) {
	f.handle = handle
}

func (f *trackedUserFlow) CountForward(n int) {
	f.traffic.upload.Add(int64(n))
	f.traffic.uploadTotal.Add(int64(n))
}

func (f *trackedUserFlow) CountReverse(n int) {
	f.traffic.download.Add(int64(n))
	f.traffic.downloadTotal.Add(int64(n))
}

func (f *trackedUserFlow) FlowEstablished() {
}

func (f *trackedUserFlow) CloseFlow(reason tun.FlowCloseReason) {
	f.cleanup()
}

func (f *trackedUserFlow) Close() error {
	if handle := f.handle; handle != nil {
		handle.CloseFlow()
	} else {
		f.cleanup()
	}
	return nil
}

func (f *trackedUserFlow) cleanup() {
	f.once.Do(func() {
		f.online.Add(-1)
		if f.entry != nil {
			f.entry.releaseConnection(f.user, f, f.deviceLease)
		} else {
			f.tracker.releaseConnection(f.inbound, f.user, f, f.deviceLease)
		}
	})
}

func (t *trafficTracker) prepareUser(inbound string, user string, ip string) (*userTraffic, *atomic.Int64, *userLimit, *userDeviceLease, bool) {
	_, traffic, online, limit, lease, allowed := t.prepareUserEntry(inbound, user, ip)
	return traffic, online, limit, lease, allowed
}

func (t *trafficTracker) prepareUserEntry(inbound string, user string, ip string) (*inboundTracker, *userTraffic, *atomic.Int64, *userLimit, *userDeviceLease, bool) {
	if inbound == "" || user == "" {
		return nil, nil, nil, nil, nil, true
	}
	entry := t.get(inbound)
	if entry == nil {
		return nil, nil, nil, nil, nil, true
	}
	entry.access.Lock()
	defer entry.access.Unlock()
	traffic, loaded := entry.traffic[user]
	if !loaded {
		traffic = &userTraffic{}
		entry.traffic[user] = traffic
	}
	userOnline, loaded := entry.online[user]
	if !loaded {
		userOnline = new(atomic.Int64)
		entry.online[user] = userOnline
	}
	limit := entry.limits[user]
	if ip == "" {
		entry.connectionTotal.Add(1)
		return entry, traffic, userOnline, limit, nil, true
	}
	userDevices := entry.devices[user]
	if userDevices == nil {
		userDevices = make(map[string]int)
		entry.devices[user] = userDevices
	}
	if userDevices[ip] == 0 && limit != nil && limit.deviceLimit > 0 {
		if entry.exceedsDeviceLimitLocked(user, ip, userDevices, limit.deviceLimit) {
			return entry, traffic, userOnline, limit, nil, false
		}
	}
	userDevices[ip]++
	entry.connectionTotal.Add(1)
	return entry, traffic, userOnline, limit, &userDeviceLease{tracker: t, entry: entry, inbound: inbound, user: user, ip: ip}, true
}

func (e *inboundTracker) exceedsDeviceLimitLocked(user string, ip string, localDevices map[string]int, deviceLimit int) bool {
	if !e.remoteDevicesUpdated.IsZero() && time.Since(e.remoteDevicesUpdated) <= remoteDeviceTTL {
		if remoteIPs := e.remoteDevices[user]; len(remoteIPs) > 0 {
			unionCount := len(localDevices)
			for remoteIP := range remoteIPs {
				if localDevices[remoteIP] == 0 {
					unionCount++
				}
			}
			if _, alreadyRemote := remoteIPs[ip]; alreadyRemote {
				return unionCount > deviceLimit
			}
			return unionCount >= deviceLimit
		}
	}
	if !e.remoteCountsUpdated.IsZero() && time.Since(e.remoteCountsUpdated) <= remoteDeviceTTL {
		if remoteCount := e.remoteCounts[user]; remoteCount > len(localDevices) {
			return remoteCount >= deviceLimit
		}
	}
	return len(localDevices) >= deviceLimit
}

func (t *trafficTracker) hasDeviceLimit(inbound string) bool {
	entry := t.get(inbound)
	if entry == nil {
		return false
	}
	entry.access.Lock()
	defer entry.access.Unlock()
	for _, limit := range entry.limits {
		if limit != nil && limit.deviceLimit > 0 {
			return true
		}
	}
	return false
}

func (t *trafficTracker) snapshotDevices(inbound string) map[string][]string {
	entry := t.get(inbound)
	if entry == nil {
		return nil
	}
	entry.access.Lock()
	defer entry.access.Unlock()
	if len(entry.devices) == 0 {
		return nil
	}
	result := make(map[string][]string, len(entry.devices))
	for user, ips := range entry.devices {
		if len(ips) > 0 {
			result[user] = slices.Sorted(maps.Keys(ips))
		}
	}
	return result
}

func (t *trafficTracker) updateRemoteDevices(inbound string, devices map[string][]string) {
	entry := t.get(inbound)
	if entry == nil {
		return
	}
	next := make(map[string]map[string]struct{}, len(devices))
	for user, ips := range devices {
		if len(ips) == 0 {
			continue
		}
		set := make(map[string]struct{}, len(ips))
		for _, ip := range ips {
			if ip != "" {
				set[ip] = struct{}{}
			}
		}
		if len(set) > 0 {
			next[user] = set
		}
	}
	entry.access.Lock()
	entry.remoteDevices = next
	entry.remoteDevicesUpdated = time.Now()
	entry.remoteCounts = nil
	entry.remoteCountsUpdated = time.Time{}
	entry.access.Unlock()
}

func (t *trafficTracker) updateRemoteDeviceCounts(inbound string, counts map[string]int) {
	entry := t.get(inbound)
	if entry == nil {
		return
	}
	next := make(map[string]int, len(counts))
	for user, count := range counts {
		if count > 0 {
			next[user] = count
		}
	}
	entry.access.Lock()
	entry.remoteCounts = next
	entry.remoteCountsUpdated = time.Now()
	entry.access.Unlock()
}

func (e *inboundTracker) addActive(user string, conn io.Closer) {
	e.access.Lock()
	activeByConn := e.active[user]
	if activeByConn == nil {
		activeByConn = make(map[io.Closer]struct{})
		e.active[user] = activeByConn
	}
	activeByConn[conn] = struct{}{}
	e.access.Unlock()
}

func (t *trafficTracker) addActive(inbound string, user string, conn io.Closer) {
	entry := t.get(inbound)
	if entry == nil {
		return
	}
	entry.addActive(user, conn)
}

func (e *inboundTracker) removeActiveLocked(user string, conn io.Closer) {
	activeByConn := e.active[user]
	if activeByConn == nil {
		return
	}
	delete(activeByConn, conn)
	if len(activeByConn) == 0 {
		delete(e.active, user)
	}
}

func (e *inboundTracker) releaseConnection(user string, conn io.Closer, lease *userDeviceLease) {
	e.access.Lock()
	e.removeActiveLocked(user, conn)
	if lease != nil {
		lease.once.Do(func() {
			e.releaseDeviceLocked(lease.user, lease.ip)
		})
	}
	e.access.Unlock()
}

func (t *trafficTracker) removeActive(inbound string, user string, conn io.Closer) {
	entry := t.get(inbound)
	if entry == nil {
		return
	}
	entry.access.Lock()
	entry.removeActiveLocked(user, conn)
	entry.access.Unlock()
}

func (t *trafficTracker) releaseConnection(inbound string, user string, conn io.Closer, lease *userDeviceLease) {
	entry := t.get(inbound)
	if entry == nil {
		return
	}
	entry.releaseConnection(user, conn, lease)
}

func (t *trafficTracker) closeRemovedUsers(inbound string, users []xboardUser) {
	entry := t.get(inbound)
	if entry == nil {
		return
	}
	allowedUsers := make(map[string]bool, len(users))
	for _, user := range users {
		allowedUsers[F.ToString(user.ID)] = true
	}
	var closeList []io.Closer
	entry.access.Lock()
	for user, activeByConn := range entry.active {
		if allowedUsers[user] {
			continue
		}
		for conn := range activeByConn {
			closeList = append(closeList, conn)
		}
	}
	entry.access.Unlock()
	for _, conn := range closeList {
		_ = conn.Close()
	}
}

func (t *trafficTracker) addConnection(inbound string) {
	if entry := t.get(inbound); entry != nil {
		entry.connectionTotal.Add(1)
	}
}

func (e *inboundTracker) releaseDeviceLocked(user string, ip string) {
	if user == "" || ip == "" {
		return
	}
	userDevices := e.devices[user]
	if userDevices == nil {
		return
	}
	if userDevices[ip] <= 1 {
		delete(userDevices, ip)
	} else {
		userDevices[ip]--
	}
	if len(userDevices) == 0 {
		delete(e.devices, user)
		if uid, err := strconv.Atoi(user); err == nil {
			e.departed[uid] = struct{}{}
		}
	}
}

func (t *trafficTracker) releaseDevice(inbound string, user string, ip string) {
	if inbound == "" || user == "" || ip == "" {
		return
	}
	entry := t.get(inbound)
	if entry == nil {
		return
	}
	entry.access.Lock()
	entry.releaseDeviceLocked(user, ip)
	entry.access.Unlock()
}

func (l *userLimit) setSpeed(speedBytes int64) {
	if l.speedBytes.Load() == speedBytes && (speedBytes <= 0 || (l.uploadLimiter.Load() != nil && l.downloadLimiter.Load() != nil)) {
		return
	}
	l.speedBytes.Store(speedBytes)
	if speedBytes <= 0 {
		l.uploadLimiter.Store(nil)
		l.downloadLimiter.Store(nil)
		return
	}
	burst := max(int(speedBytes), 1)
	l.uploadLimiter.Store(rate.NewLimiter(rate.Limit(speedBytes), burst))
	l.downloadLimiter.Store(rate.NewLimiter(rate.Limit(speedBytes), burst))
}

func (l *userLimit) waitUpload(ctx context.Context, n int) error {
	return waitRateLimit(ctx, l.uploadLimiter.Load(), n)
}

func (l *userLimit) waitDownload(ctx context.Context, n int) error {
	return waitRateLimit(ctx, l.downloadLimiter.Load(), n)
}

func waitRateLimit(ctx context.Context, limiter *rate.Limiter, n int) error {
	if limiter == nil || n <= 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	for n > 0 {
		chunk := min(max(limiter.Burst(), 1), n)
		if err := limiter.WaitN(ctx, chunk); err != nil {
			return err
		}
		n -= chunk
	}
	return nil
}

func speedLimitBytes(speedLimit int) int64 {
	if speedLimit <= 0 {
		return 0
	}
	return int64(speedLimit) * 1000 * 1000 / 8
}

func sourceIPString(metadata adapter.InboundContext) string {
	if !metadata.Source.Addr.IsValid() {
		return ""
	}
	return normalizeUserIP(metadata.Source.Addr.String())
}

func normalizeUserIP(ip string) string {
	if ip == "" || ip == "<nil>" {
		return ""
	}
	ip = strings.TrimPrefix(ip, "::ffff:")
	if addr, err := netip.ParseAddr(ip); err == nil {
		return addr.Unmap().String()
	}
	return ip
}

func (t *trafficTracker) readTraffic(inbound string) map[string][2]int64 {
	result := make(map[string][2]int64)
	entry := t.get(inbound)
	if entry == nil {
		return result
	}
	entry.access.Lock()
	defer entry.access.Unlock()
	for user, traffic := range entry.traffic {
		upload := traffic.upload.Swap(0)
		download := traffic.download.Swap(0)
		if upload > 0 || download > 0 {
			result[user] = [2]int64{upload, download}
			continue
		}
		if len(entry.limits) > 0 {
			if _, active := entry.limits[user]; !active {
				onlineCounter := entry.online[user]
				if onlineCounter == nil || onlineCounter.Load() <= 0 {
					entry.archivedUpload += traffic.uploadTotal.Load()
					entry.archivedDownload += traffic.downloadTotal.Load()
					delete(entry.traffic, user)
					delete(entry.online, user)
				}
			}
		}
	}
	return result
}

func (t *trafficTracker) addTraffic(inbound string, traffic map[string][2]int64) {
	if len(traffic) == 0 {
		return
	}
	entry := t.get(inbound)
	if entry == nil {
		return
	}
	entry.access.Lock()
	defer entry.access.Unlock()
	for user, value := range traffic {
		if value[0] == 0 && value[1] == 0 {
			continue
		}
		trackedTraffic, loaded := entry.traffic[user]
		if !loaded {
			trackedTraffic = &userTraffic{}
			entry.traffic[user] = trackedTraffic
		}
		trackedTraffic.upload.Add(value[0])
		trackedTraffic.download.Add(value[1])
	}
}

func (t *trafficTracker) totalTraffic(inbound string) (int64, int64) {
	entry := t.get(inbound)
	if entry == nil {
		return 0, 0
	}
	entry.access.Lock()
	defer entry.access.Unlock()
	return entry.totalTrafficLocked()
}

func (e *inboundTracker) totalTrafficLocked() (int64, int64) {
	uploadTotal := e.archivedUpload
	downloadTotal := e.archivedDownload
	for _, traffic := range e.traffic {
		uploadTotal += traffic.uploadTotal.Load()
		downloadTotal += traffic.downloadTotal.Load()
	}
	return uploadTotal, downloadTotal
}

func (t *trafficTracker) readTrafficRate(inbound string, consumer string) (int64, int64) {
	entry := t.get(inbound)
	if entry == nil {
		return 0, 0
	}
	entry.access.Lock()
	defer entry.access.Unlock()
	rate := entry.rates[consumer]
	if rate == nil {
		rate = new(trafficRate)
		entry.rates[consumer] = rate
	}
	uploadTotal, downloadTotal := entry.totalTrafficLocked()
	now := time.Now()
	if rate.lastTime.IsZero() {
		rate.lastTime = now
		rate.lastUploadTotal = uploadTotal
		rate.lastDownloadTotal = downloadTotal
		return rate.uploadSpeed, rate.downloadSpeed
	}
	elapsed := now.Sub(rate.lastTime)
	if elapsed < time.Second {
		return rate.uploadSpeed, rate.downloadSpeed
	}
	seconds := elapsed.Seconds()
	uploadSpeed := max(int64(float64(uploadTotal-rate.lastUploadTotal)/seconds), 0)
	downloadSpeed := max(int64(float64(downloadTotal-rate.lastDownloadTotal)/seconds), 0)
	rate.lastTime = now
	rate.lastUploadTotal = uploadTotal
	rate.lastDownloadTotal = downloadTotal
	rate.uploadSpeed = uploadSpeed
	rate.downloadSpeed = downloadSpeed
	return uploadSpeed, downloadSpeed
}

func (t *trafficTracker) totalConnections(inbound string) int64 {
	entry := t.get(inbound)
	if entry == nil {
		return 0
	}
	return entry.connectionTotal.Load()
}

func (t *trafficTracker) readOnline(inbound string) map[int]int {
	result := make(map[int]int)
	entry := t.get(inbound)
	if entry == nil {
		return result
	}
	entry.access.Lock()
	defer entry.access.Unlock()
	for user, online := range entry.online {
		if value := online.Load(); value > 0 {
			uid, err := strconv.Atoi(user)
			if err == nil {
				result[uid] = int(value)
			}
		}
	}
	return result
}

func (t *trafficTracker) takeAlive(inbound string) map[int][]string {
	result := make(map[int][]string)
	entry := t.get(inbound)
	if entry == nil {
		return result
	}
	entry.access.Lock()
	defer entry.access.Unlock()
	for uid := range entry.departed {
		result[uid] = []string{}
	}
	clear(entry.departed)
	for user, devices := range entry.devices {
		if uid, err := strconv.Atoi(user); err == nil {
			result[uid] = slices.Sorted(maps.Keys(devices))
		}
	}
	return result
}

func (t *trafficTracker) restoreAlive(inbound string, alive map[int][]string) {
	entry := t.get(inbound)
	if entry == nil {
		return
	}
	entry.access.Lock()
	defer entry.access.Unlock()
	for uid, devices := range alive {
		if len(devices) == 0 {
			entry.departed[uid] = struct{}{}
		}
	}
}

type trackedUserConn struct {
	net.Conn
	online      *atomic.Int64
	tracker     *trafficTracker
	entry       *inboundTracker
	inbound     string
	user        string
	deviceLease *userDeviceLease
	once        sync.Once
}

func (c *trackedUserConn) Close() error {
	c.once.Do(func() {
		c.online.Add(-1)
		if c.entry != nil {
			c.entry.releaseConnection(c.user, c, c.deviceLease)
		} else {
			c.tracker.releaseConnection(c.inbound, c.user, c, c.deviceLease)
		}
	})
	return c.Conn.Close()
}

func (c *trackedUserConn) Upstream() any {
	return c.Conn
}

func (c *trackedUserConn) ReaderReplaceable() bool {
	return true
}

func (c *trackedUserConn) WriterReplaceable() bool {
	return true
}

var _ N.PacketConn = (*trackedUserPacketConn)(nil)

type trackedUserPacketConn struct {
	N.PacketConn
	online      *atomic.Int64
	tracker     *trafficTracker
	entry       *inboundTracker
	inbound     string
	user        string
	deviceLease *userDeviceLease
	once        sync.Once
}

func (c *trackedUserPacketConn) Close() error {
	c.once.Do(func() {
		c.online.Add(-1)
		if c.entry != nil {
			c.entry.releaseConnection(c.user, c, c.deviceLease)
		} else {
			c.tracker.releaseConnection(c.inbound, c.user, c, c.deviceLease)
		}
	})
	return c.PacketConn.Close()
}

func (c *trackedUserPacketConn) Upstream() any {
	return c.PacketConn
}

func (c *trackedUserPacketConn) ReaderReplaceable() bool {
	return true
}

func (c *trackedUserPacketConn) WriterReplaceable() bool {
	return true
}

func (l *userDeviceLease) release() {
	l.once.Do(func() {
		if l.entry != nil {
			l.entry.access.Lock()
			l.entry.releaseDeviceLocked(l.user, l.ip)
			l.entry.access.Unlock()
			return
		}
		l.tracker.releaseDevice(l.inbound, l.user, l.ip)
	})
}

type limitedUserConn struct {
	net.Conn
	limit *userLimit
	ctx   context.Context
}

func (c *limitedUserConn) Read(p []byte) (n int, err error) {
	n, err = c.Conn.Read(p)
	if n > 0 {
		if limitErr := c.limit.waitUpload(c.ctx, n); limitErr != nil && err == nil {
			err = limitErr
		}
	}
	return
}

func (c *limitedUserConn) ReadBuffer(buffer *buf.Buffer) error {
	extendedReader, loaded := c.Conn.(N.ExtendedReader)
	if !loaded {
		extendedReader = bufio.NewExtendedReader(c.Conn)
	}
	err := extendedReader.ReadBuffer(buffer)
	if buffer.Len() > 0 {
		if limitErr := c.limit.waitUpload(c.ctx, buffer.Len()); limitErr != nil && err == nil {
			err = limitErr
		}
	}
	return err
}

func (c *limitedUserConn) Write(p []byte) (n int, err error) {
	if err = c.limit.waitDownload(c.ctx, len(p)); err != nil {
		return 0, err
	}
	return c.Conn.Write(p)
}

func (c *limitedUserConn) WriteBuffer(buffer *buf.Buffer) error {
	if err := c.limit.waitDownload(c.ctx, buffer.Len()); err != nil {
		buffer.Release()
		return err
	}
	extendedWriter, loaded := c.Conn.(N.ExtendedWriter)
	if !loaded {
		return bufio.NewExtendedWriter(c.Conn).WriteBuffer(buffer)
	}
	return extendedWriter.WriteBuffer(buffer)
}

func (c *limitedUserConn) Upstream() any {
	return c.Conn
}

var _ N.PacketConn = (*limitedUserPacketConn)(nil)

type limitedUserPacketConn struct {
	N.PacketConn
	limit *userLimit
	ctx   context.Context
}

func (c *limitedUserPacketConn) ReadPacket(buffer *buf.Buffer) (destination M.Socksaddr, err error) {
	destination, err = c.PacketConn.ReadPacket(buffer)
	if buffer.Len() > 0 {
		if limitErr := c.limit.waitUpload(c.ctx, buffer.Len()); limitErr != nil && err == nil {
			err = limitErr
		}
	}
	return
}

func (c *limitedUserPacketConn) WritePacket(buffer *buf.Buffer, destination M.Socksaddr) error {
	if err := c.limit.waitDownload(c.ctx, buffer.Len()); err != nil {
		buffer.Release()
		return err
	}
	return c.PacketConn.WritePacket(buffer, destination)
}

func (c *limitedUserPacketConn) Upstream() any {
	return c.PacketConn
}
