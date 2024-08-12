package rule

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/sagernet/sing-box/adapter"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/experimental/deprecated"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	"github.com/sagernet/sing/service"
	"github.com/sagernet/sing/service/filemanager"
)

const (
	defaultRemoteRuleSetTimeout      = 30 * time.Second
	defaultRemoteRuleSetCloseTimeout = 5 * time.Second
	maxRemoteRuleSetSize             = 64 << 20
)

var _ adapter.RuleSet = (*RemoteRuleSet)(nil)

type RemoteRuleSet struct {
	abstractRuleSet
	cancel         context.CancelFunc
	url            string
	urlHash        [32]byte
	initialPath    string
	options        option.RemoteRuleSet
	updateInterval time.Duration
	fetchTimeout   time.Duration
	closeTimeout   time.Duration
	maxContentSize int64
	httpClient     *http.Client
	lastEtag       string
	cacheFile      adapter.CacheFile
	updateAccess   chan struct{}
	cacheDirty     bool
}

func NewRemoteRuleSet(ctx context.Context, logger logger.ContextLogger, tag string, options option.RuleSet) (*RemoteRuleSet, error) {
	err := adapter.BindOutboundReference(ctx, options.RemoteOptions.DownloadDetour, nil) //nolint:staticcheck
	if err != nil {
		return nil, err
	}
	if client := options.RemoteOptions.HTTPClient; client != nil {
		err = adapter.BindOutboundReference(ctx, client.Detour, nil)
		if err != nil {
			return nil, err
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	if options.RemoteOptions.Path != "" && options.RemoteOptions.InitialPath != "" {
		cancel()
		return nil, E.New("rule-set path and initial_path are mutually exclusive")
	}
	var path string
	if options.RemoteOptions.Path != "" {
		path = filemanager.BasePath(ctx, strings.ReplaceAll(options.RemoteOptions.Path, C.RuleSetTagPlaceholder, tag))
		path, _ = filepath.Abs(path)
		if _, err := pathExists(ctx, path); err != nil {
			cancel()
			return nil, E.Cause(err, "check rule-set path")
		}
	}
	var updateInterval time.Duration
	if options.RemoteOptions.UpdateInterval > 0 {
		updateInterval = time.Duration(options.RemoteOptions.UpdateInterval)
	} else {
		updateInterval = 24 * time.Hour
	}
	var initialPath string
	if options.RemoteOptions.InitialPath != "" {
		initialPath = filemanager.BasePath(ctx, strings.ReplaceAll(options.RemoteOptions.InitialPath, C.RuleSetTagPlaceholder, tag))
		initialPath, _ = filepath.Abs(initialPath)
	}
	url := strings.ReplaceAll(options.RemoteOptions.URL, C.RuleSetTagPlaceholder, tag)
	return &RemoteRuleSet{
		abstractRuleSet: abstractRuleSet{
			ctx:    ctx,
			logger: logger,
			tag:    tag,
			sType:  options.Type,
			path:   path,
			format: options.Format,
		},
		url:            url,
		urlHash:        sha256.Sum256([]byte(url)),
		initialPath:    initialPath,
		cancel:         cancel,
		options:        options.RemoteOptions,
		updateInterval: updateInterval,
		updateAccess:   make(chan struct{}, 1),
	}, nil
}
func (s *RemoteRuleSet) StartContext(ctx context.Context, startContext *adapter.HTTPStartContext) error {
	s.cacheFile = service.FromContext[adapter.CacheFile](s.ctx)
	transport, err := s.resolveTransport()
	if err != nil {
		return E.Cause(err, "create rule-set http client")
	}
	startContext.Register(transport)
	s.httpClient = &http.Client{Transport: transport}
	if s.initialPath != "" && s.cacheFile == nil {
		return E.New("rule-set initial_path requires cache_file")
	}
	loadedFromCache, err := s.loadCacheFile()
	if err != nil {
		s.logger.Warn(E.Cause(err, "restore cached rule-set, will refetch"))
	}
	var loadedFromInitialPath bool
	if !loadedFromCache && s.initialPath != "" {
		var content []byte
		content, err = filemanager.ReadFile(s.ctx, s.initialPath)
		if err == nil {
			err = s.loadBytes(content, s)
		}
		if err != nil {
			s.logger.Warn(E.Cause(err, "load initial rule-set from ", s.initialPath))
		} else {
			loadedFromInitialPath = true
		}
	}
	if !loadedFromCache && !loadedFromInitialPath {
		err = s.fetch(ctx, true)
		if err != nil {
			return E.Cause(err, "initial rule-set: ", s.tag)
		}
	}
	return nil
}

func (s *RemoteRuleSet) update() {
	ctx := log.ContextWithNewID(s.ctx)
	err := s.Update(ctx)
	if err != nil {
		s.logger.ErrorContext(ctx, "fetch rule-set ", s.tag, ": ", err)
	}
}

func (s *RemoteRuleSet) Update(ctx context.Context) error {
	if _, loaded := log.IDFromContext(ctx); !loaded {
		ctx = log.ContextWithNewID(ctx)
	}
	err := s.fetch(ctx, false)
	if err != nil {
		return err
	}
	s.releaseUnreferencedRules()
	return nil
}

func (s *RemoteRuleSet) acquireUpdate(ctx context.Context) error {
	select {
	case s.updateAccess <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

func (s *RemoteRuleSet) releaseUpdate() {
	<-s.updateAccess
}

func (s *RemoteRuleSet) fetch(ctx context.Context, isStart bool) error {
	if err := s.acquireUpdate(ctx); err != nil {
		return err
	}
	defer s.releaseUpdate()
	if err := s.ctx.Err(); err != nil {
		return err
	}
	fetchTimeout := s.fetchTimeout
	if fetchTimeout <= 0 {
		fetchTimeout = defaultRemoteRuleSetTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, fetchTimeout)
	stopCancel := context.AfterFunc(s.ctx, cancel)
	defer stopCancel()
	defer cancel()
	if err := s.updateContextError(ctx); err != nil {
		return err
	}
	s.logger.DebugContext(ctx, "updating rule-set ", s.tag, " from URL: ", s.url)
	request, err := http.NewRequest("GET", s.url, nil)
	if err != nil {
		return err
	}
	if s.lastEtag != "" && !s.cacheDirty {
		request.Header.Set("If-None-Match", s.lastEtag)
	}
	if !isStart {
		defer s.httpClient.CloseIdleConnections()
	}
	response, err := s.httpClient.Do(request.WithContext(ctx))
	if err != nil {
		return err
	}
	defer response.Body.Close()
	switch response.StatusCode {
	case http.StatusOK:
	case http.StatusNotModified:
		if s.lastEtag == "" || s.cacheDirty {
			return E.New("rule-set returned not modified without a valid cache")
		}
		if err = s.updateContextError(ctx); err != nil {
			return err
		}
		lastUpdated := time.Now()
		if s.cacheFile != nil {
			s.cacheDirty = true
			savedRuleSet := s.cacheFile.LoadRuleSet(s.tag)
			if savedRuleSet == nil {
				s.logger.WarnContext(ctx, "rule-set cache metadata is missing, will download again on next update")
			} else {
				savedRuleSet.LastUpdated = lastUpdated
				savedRuleSet.URLHash = s.urlHash[:]
				if err = s.cacheFile.SaveRuleSet(s.tag, savedRuleSet); err != nil {
					s.logger.ErrorContext(ctx, E.Cause(err, "save rule-set updated time"))
				} else {
					s.cacheDirty = false
				}
			}
		}
		if err = s.updateContextError(ctx); err != nil {
			return err
		}
		s.setUpdatedTime(lastUpdated)
		s.logger.InfoContext(ctx, "update rule-set ", s.tag, ": not modified")
		return nil
	default:
		return E.New("unexpected status: ", response.Status)
	}
	maxSize := s.maxContentSize
	if maxSize <= 0 {
		maxSize = maxRemoteRuleSetSize
	}
	content, err := io.ReadAll(io.LimitReader(response.Body, maxSize+1))
	if err != nil {
		return err
	}
	if int64(len(content)) > maxSize {
		return E.New("rule-set content exceeds maximum size of ", maxSize, " bytes")
	}
	rules, err := s.parseBytes(content)
	if err != nil {
		return err
	}
	eTagHeader := response.Header.Get("Etag")
	if err = s.updateContextError(ctx); err != nil {
		return err
	}
	lastUpdated := time.Now()
	// A partially persisted update must be retried without a conditional request.
	s.cacheDirty = true
	persisted := true
	fileSaved := s.path != ""
	if s.path != "" {
		if err = s.saveCacheFile(ctx, content); err != nil {
			if ctxErr := s.updateContextError(ctx); ctxErr != nil {
				return ctxErr
			}
			s.logger.ErrorContext(ctx, E.Cause(err, "save rule-set cache file"))
			persisted = false
			fileSaved = false
		}
	}
	if s.cacheFile != nil {
		if err = s.updateContextError(ctx); err != nil {
			return err
		}
		contentHash := sha256.Sum256(content)
		savedRuleSet := &adapter.SavedBinary{
			ContentHash: contentHash[:],
			LastUpdated: lastUpdated,
			LastEtag:    eTagHeader,
			URLHash:     s.urlHash[:],
		}
		if !fileSaved {
			savedRuleSet.Content = content
		}
		if err = s.cacheFile.SaveRuleSet(s.tag, savedRuleSet); err != nil {
			s.logger.ErrorContext(ctx, E.Cause(err, "save rule-set cache metadata"))
			persisted = false
		}
	}
	if err = s.updateContextError(ctx); err != nil {
		return err
	}
	s.lastEtag = eTagHeader
	s.cacheDirty = !persisted
	if err = s.applyRules(rules, s, lastUpdated); err != nil {
		return err
	}
	s.logger.InfoContext(ctx, "updated rule-set ", s.tag)
	return nil
}

func (s *RemoteRuleSet) resolveTransport() (adapter.HTTPTransport, error) {
	httpClientManager := service.FromContext[adapter.HTTPClientManager](s.ctx)
	if s.options.HTTPClient != nil && !s.options.HTTPClient.IsEmpty() {
		if s.options.DownloadDetour.Tag != "" { //nolint:staticcheck
			return nil, E.New("http_client is conflict with deprecated download_detour field")
		}
		return httpClientManager.ResolveTransport(s.ctx, s.logger, *s.options.HTTPClient)
	}
	if s.options.DownloadDetour.Tag != "" { //nolint:staticcheck
		deprecated.Report(s.ctx, deprecated.OptionLegacyRuleSetDownloadDetour)
		return httpClientManager.ResolveTransport(s.ctx, s.logger, option.HTTPClientOptions{
			DialerOptions: option.DialerOptions{
				Detour: s.options.DownloadDetour, //nolint:staticcheck
			},
			DisableEmptyDirectCheck: true,
		})
	}
	defaultTransport := httpClientManager.DefaultTransport()
	if defaultTransport == nil {
		return nil, E.New("default http client transport is not initialized")
	}
	return defaultTransport, nil
}

func (s *RemoteRuleSet) updateContextError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.ctx.Err()
}

func (s *RemoteRuleSet) loadCacheFile() (bool, error) {
	var content []byte
	var lastUpdated time.Time
	var lastEtag string
	var cacheDirty bool
	var savedSet *adapter.SavedBinary
	if s.cacheFile != nil {
		if savedSet = s.cacheFile.LoadRuleSet(s.tag); savedSet != nil {
			if len(savedSet.URLHash) > 0 && !bytes.Equal(savedSet.URLHash, s.urlHash[:]) {
				s.logger.Info("cached rule-set was downloaded from another URL, will refetch")
				return false, nil
			}
		}
	}
	if s.path != "" {
		exists, err := pathExists(s.ctx, s.path)
		if err != nil {
			return false, err
		}
		if !exists {
			if savedSet == nil || len(savedSet.Content) == 0 {
				return false, nil
			}
			s.logger.Warn("rule-set cache file is missing, restoring database content")
			return s.applyCachedContent(savedSet.Content, savedSet.LastUpdated, savedSet.LastEtag, true)
		}
		file, err := filemanager.Open(s.ctx, s.path)
		if err != nil {
			return false, err
		}
		content, err = io.ReadAll(file)
		if err != nil {
			file.Close()
			return false, err
		}
		info, err := file.Stat()
		closeErr := file.Close()
		if err != nil {
			return false, err
		}
		if closeErr != nil {
			return false, closeErr
		}
		if savedSet != nil {
			if len(savedSet.ContentHash) == sha256.Size {
				contentHash := sha256.Sum256(content)
				if bytes.Equal(savedSet.ContentHash, contentHash[:]) {
					lastUpdated = savedSet.LastUpdated
					lastEtag = savedSet.LastEtag
				} else if len(savedSet.Content) > 0 {
					s.logger.Warn("rule-set cache file differs from database, restoring database content")
					content = savedSet.Content
					lastUpdated = savedSet.LastUpdated
					lastEtag = savedSet.LastEtag
					cacheDirty = true
				} else {
					s.logger.Warn("rule-set cache file hash differs from database, reloading file")
					lastUpdated = info.ModTime()
					cacheDirty = true
				}
			} else if len(savedSet.Content) > 0 {
				if !bytes.Equal(savedSet.Content, content) {
					s.logger.Warn("rule-set cache file differs from database, restoring database content")
					content = savedSet.Content
					cacheDirty = true
				}
				lastUpdated = savedSet.LastUpdated
				lastEtag = savedSet.LastEtag
			} else {
				return false, E.New("load rule-set cache file failed: validation failed")
			}
		} else {
			lastUpdated = info.ModTime()
		}
	} else if savedSet != nil && len(savedSet.Content) > 0 {
		content = savedSet.Content
		lastUpdated = savedSet.LastUpdated
		lastEtag = savedSet.LastEtag
	} else {
		return false, nil
	}
	return s.applyCachedContent(content, lastUpdated, lastEtag, cacheDirty)
}

func (s *RemoteRuleSet) applyCachedContent(content []byte, lastUpdated time.Time, lastEtag string, cacheDirty bool) (bool, error) {
	rules, err := s.parseBytes(content)
	if err != nil {
		return false, err
	}
	if err = s.applyRules(rules, s, lastUpdated); err != nil {
		return false, err
	}
	s.lastEtag = lastEtag
	s.cacheDirty = cacheDirty
	return true, nil
}

func pathExists(ctx context.Context, path string) (bool, error) {
	info, err := filemanager.Stat(ctx, path)
	if err == nil {
		if info.IsDir() {
			return false, E.New("rule_set path is a directory: ", path)
		}
		return true, nil
	}
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return false, err
}

func (s *RemoteRuleSet) saveCacheFile(ctx context.Context, content []byte) error {
	dir := filepath.Dir(s.path)
	err := filemanager.MkdirAll(s.ctx, dir, 0o755)
	if err != nil {
		return err
	}
	mode := os.FileMode(0o600)
	if info, statErr := filemanager.Stat(s.ctx, s.path); statErr == nil {
		mode = info.Mode().Perm()
	} else if !errors.Is(statErr, fs.ErrNotExist) {
		return statErr
	}
	tempPath := filepath.Join(dir, ".rule-set-"+rand.Text()+".tmp")
	file, err := filemanager.OpenFile(s.ctx, tempPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		return err
	}
	defer filemanager.Remove(s.ctx, tempPath)
	_, err = file.Write(content)
	if err == nil {
		err = file.Sync()
	}
	closeErr := file.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err = s.updateContextError(ctx); err != nil {
		return err
	}
	return filemanager.Rename(s.ctx, tempPath, s.path)
}

func (s *RemoteRuleSet) Close() error {
	if s.cancel != nil {
		s.cancel()
	}
	s.closeRules()
	if s.updateAccess != nil {
		closeTimeout := s.closeTimeout
		if closeTimeout <= 0 {
			closeTimeout = defaultRemoteRuleSetCloseTimeout
		}
		timer := time.NewTimer(closeTimeout)
		defer timer.Stop()
		select {
		case s.updateAccess <- struct{}{}:
			s.releaseUpdate()
		case <-timer.C:
		}
	}
	return nil
}
