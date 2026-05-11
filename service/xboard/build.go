package xboard

import (
	"net"
	"reflect"
	"strconv"
	"strings"

	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/option"
	E "github.com/sagernet/sing/common/exceptions"
)

const (
	tlsModeDisabled = iota
	tlsModeEnabled
	tlsModeReality
)

type inboundBuildOptions struct {
	listen     string
	listenUnix string
	tls        *option.InboundTLSOptions
	transport  *option.V2RayTransportOptions
	machine    bool
	machineTLS *option.InboundTLSOptions
}

func buildInboundOptions(template option.Inbound, listen string, listenUnix string, manualTLS *option.InboundTLSOptions, manualTransport *option.V2RayTransportOptions, config map[string]any, users []xboardUser) (option.Inbound, error) {
	inboundOptions, _, err := buildManagedInboundOptions(template, inboundBuildOptions{
		listen:     listen,
		listenUnix: listenUnix,
		tls:        manualTLS,
		transport:  manualTransport,
	}, config, users)
	return inboundOptions, err
}

func buildManagedInboundOptions(template option.Inbound, build inboundBuildOptions, config map[string]any, users []xboardUser) (option.Inbound, []string, error) {
	listen, listenUnix := resolveListen(build.listen, build.listenUnix, config)
	inboundOptions := template
	finalType := inboundOptions.Type
	if protocol, loaded := stringValue(config, "protocol"); loaded && protocol != "" {
		if protocol == "hysteria" {
			if version, _ := intValue(config, "version"); version == 2 {
				finalType = C.TypeHysteria2
			} else {
				finalType = C.TypeHysteria
			}
		} else {
			finalType = nodeType(protocol)
		}
	}
	if finalType == "" {
		return inboundOptions, nil, E.New("missing xboard inbound type")
	}
	inboundOptions.Type = finalType
	if inboundOptions.Options != nil {
		if template.Type != "" && template.Type != finalType {
			return inboundOptions, nil, E.New("xboard inbound type mismatch: template=", template.Type, " panel=", finalType)
		}
		inboundOptions.Options = cloneOptions(template.Options)
	} else {
		options, err := defaultInboundOptions(inboundOptions.Type, listen, listenUnix)
		if err != nil {
			return inboundOptions, nil, err
		}
		inboundOptions.Options = options
	}
	// server_port is the port the panel advertises to clients, which has no
	// relation to the local socket when listening on a UNIX socket.
	if listenUnix == "" {
		if port, loaded := intValue(config, "server_port"); loaded && port > 0 && port <= 65535 {
			setUint16Field(inboundOptions.Options, "ListenPort", uint16(port))
		}
	}
	var warnings []string
	if build.machine {
		warnings = applyMachineTLSConfig(inboundOptions.Type, inboundOptions.Options, config, build.machineTLS, build.tls)
	} else {
		applyTLSConfig(inboundOptions.Type, inboundOptions.Options, config)
		applyManualTLSConfig(inboundOptions.Options, build.tls)
	}
	applyTransportConfig(inboundOptions.Options, build.transport, config)
	applyMultiplexConfig(inboundOptions.Options, config)
	return inboundOptions, warnings, applyUsersAndConfig(inboundOptions.Type, inboundOptions.Options, config, users)
}

func panelTLSMode(inboundType string, config map[string]any) int {
	switch inboundType {
	case C.TypeHysteria, C.TypeHysteria2, C.TypeTUIC, C.TypeAnyTLS:
		return tlsModeEnabled
	}
	mode, _ := intValue(config, "tls")
	switch {
	case mode <= 0:
		return tlsModeDisabled
	case mode == 2 && (inboundType == C.TypeVLESS || inboundType == C.TypeTrojan):
		return tlsModeReality
	default:
		return tlsModeEnabled
	}
}

func applyTLSConfig(inboundType string, options any, config map[string]any) {
	tlsOptions, loaded := options.(option.InboundTLSOptionsWrapper)
	if !loaded {
		return
	}
	mode, explicit := explicitPanelTLSMode(inboundType, config)
	if explicit && mode == tlsModeDisabled {
		return
	}
	tlsValue := tlsOptions.TakeInboundTLSOptions()
	if tlsValue == nil {
		tlsValue = new(option.InboundTLSOptions)
	}
	enabled := mode != tlsModeDisabled
	tlsSettings := extractTLSSettings(config)
	if serverName, loaded := stringValue(config, "server_name"); loaded && serverName != "" {
		tlsValue.ServerName = serverName
		if !explicit {
			enabled = true
		}
	}
	if tlsSettings != nil {
		if serverName, loaded := stringValue(tlsSettings, "server_name"); loaded && serverName != "" && (tlsValue.ServerName == "" || mode == tlsModeReality) {
			tlsValue.ServerName = serverName
			if !explicit {
				enabled = true
			}
		}
		if insecure, loaded := boolValue(tlsSettings, "allow_insecure"); loaded {
			tlsValue.Insecure = insecure
		}
		if !explicit && tlsValue.ServerName != "" {
			enabled = true
		}
	}
	if mode == tlsModeReality {
		applyRealitySettings(tlsValue, tlsSettings, tlsValue.ServerName)
		enabled = true
	} else {
		if certConfig, loaded := mapValue(config, "cert_config"); loaded {
			if applyCertConfig(tlsValue, certConfig, false) == "" {
				if len(tlsValue.Certificate) > 0 || tlsValue.CertificatePath != "" || len(tlsValue.Key) > 0 || tlsValue.KeyPath != "" {
					enabled = true
				}
			}
		}
		applyECHConfig(tlsValue, tlsSettings)
	}
	applyALPNConfig(tlsValue, config, tlsSettings)
	if enabled {
		tlsValue.Enabled = true
		tlsOptions.ReplaceInboundTLSOptions(tlsValue)
	}
}

func explicitPanelTLSMode(inboundType string, config map[string]any) (int, bool) {
	switch inboundType {
	case C.TypeHysteria, C.TypeHysteria2, C.TypeTUIC, C.TypeAnyTLS:
		return tlsModeEnabled, true
	}
	mode, loaded := intValue(config, "tls")
	if !loaded {
		return tlsModeDisabled, false
	}
	switch {
	case mode <= 0:
		return tlsModeDisabled, true
	case mode == 2 && (inboundType == C.TypeVLESS || inboundType == C.TypeTrojan):
		return tlsModeReality, true
	default:
		return tlsModeEnabled, true
	}
}

func extractTLSSettings(config map[string]any) map[string]any {
	if tlsSettings, loaded := mapValue(config, "tls_settings"); loaded {
		return tlsSettings
	}
	if tlsSettings, loaded := mapValue(config, "tls"); loaded {
		return tlsSettings
	}
	return nil
}

func applyRealitySettings(tlsValue *option.InboundTLSOptions, tlsSettings map[string]any, serverName string) {
	clearTLSCertificate(tlsValue)
	handshakeServer := serverName
	handshakePort := uint16(443)
	if dest, loaded := stringValue(tlsSettings, "dest"); loaded && dest != "" {
		if host, portStr, err := net.SplitHostPort(dest); err == nil {
			if host != "" {
				handshakeServer = host
			}
			if port, err := strconv.Atoi(portStr); err == nil && port > 0 && port <= 65535 {
				handshakePort = uint16(port)
			}
		} else {
			handshakeServer = dest
		}
	}
	if port, loaded := intValue(tlsSettings, "server_port"); loaded && port > 0 && port <= 65535 {
		handshakePort = uint16(port)
	}
	reality := &option.InboundRealityOptions{Enabled: true}
	reality.Handshake.Server = handshakeServer
	reality.Handshake.ServerPort = handshakePort
	reality.PrivateKey, _ = stringValue(tlsSettings, "private_key")
	if shortIDs := extractShortIDs(tlsSettings); len(shortIDs) > 0 {
		reality.ShortID = shortIDs
	}
	tlsValue.Reality = reality
}

func extractShortIDs(tlsSettings map[string]any) []string {
	if tlsSettings == nil {
		return nil
	}
	raw, exists := tlsSettings["short_id"]
	if !exists || raw == nil {
		raw, exists = tlsSettings["short_ids"]
		if !exists || raw == nil {
			return nil
		}
	}
	switch typed := raw.(type) {
	case string:
		if strings.Contains(typed, ",") {
			parts := strings.Split(typed, ",")
			out := make([]string, 0, len(parts))
			for _, part := range parts {
				out = append(out, strings.TrimSpace(part))
			}
			return out
		}
		return []string{typed}
	case []string:
		return typed
	case []any:
		out := make([]string, 0, len(typed))
		for _, item := range typed {
			if item != nil {
				out = append(out, strings.TrimSpace(toString(item)))
			}
		}
		return out
	default:
		return []string{toString(raw)}
	}
}

func toString(value any) string {
	switch typed := value.(type) {
	case string:
		return typed
	default:
		return strings.TrimSpace(stringFromAny(typed))
	}
}

func stringFromAny(value any) string {
	if value == nil {
		return ""
	}
	if s, ok := value.(string); ok {
		return s
	}
	if f, ok := value.(float64); ok {
		return strconv.FormatInt(int64(f), 10)
	}
	if i, ok := value.(int); ok {
		return strconv.Itoa(i)
	}
	return ""
}

func applyCertConfig(tlsValue *option.InboundTLSOptions, certConfig map[string]any, warnUnsupported bool) string {
	certMode, _ := stringValue(certConfig, "cert_mode")
	switch certMode {
	case "", "none":
		certPath, hasCertPath := firstStringValue(certConfig, "certificate_path", "cert_path", "cert_file", "fullchain_path", "fullchain")
		keyPath, hasKeyPath := firstStringValue(certConfig, "key_path", "private_key_path", "key_file", "private_key_file")
		if hasCertPath {
			tlsValue.CertificatePath = certPath
		}
		if hasKeyPath {
			tlsValue.KeyPath = keyPath
		}
		return ""
	case "content", "file":
		certificate, _ := stringValue(certConfig, "cert_content")
		key, _ := stringValue(certConfig, "key_content")
		if strings.TrimSpace(certificate) != "" && strings.TrimSpace(key) != "" {
			clearTLSCertificate(tlsValue)
			tlsValue.Certificate = splitLines(certificate)
			tlsValue.Key = splitLines(key)
			return ""
		}
		if certMode == "file" {
			certPath, hasCertPath := firstStringValue(certConfig, "certificate_path", "cert_path", "cert_file", "fullchain_path", "fullchain")
			keyPath, hasKeyPath := firstStringValue(certConfig, "key_path", "private_key_path", "key_file", "private_key_file")
			if hasCertPath && hasKeyPath {
				clearTLSCertificate(tlsValue)
				tlsValue.CertificatePath = certPath
				tlsValue.KeyPath = keyPath
				return ""
			}
		}
		if warnUnsupported {
			return "incomplete xboard cert_config content, using panel tls"
		}
		return ""
	default:
		if warnUnsupported {
			return "unsupported xboard cert_mode " + certMode + ", using panel tls"
		}
		return ""
	}
}

func applyECHConfig(tlsValue *option.InboundTLSOptions, tlsSettings map[string]any) {
	echConfig, loaded := mapValue(tlsSettings, "ech")
	if !loaded {
		return
	}
	enabled, _ := boolValue(echConfig, "enabled")
	if !enabled {
		return
	}
	ech := &option.InboundECHOptions{Enabled: true}
	if key, loaded := stringValue(echConfig, "key"); loaded && strings.TrimSpace(key) != "" {
		ech.Key = splitLines(key)
	}
	if keyPath, loaded := stringValue(echConfig, "key_path"); loaded && keyPath != "" {
		ech.KeyPath = keyPath
	}
	tlsValue.ECH = ech
}

func applyALPNConfig(tlsValue *option.InboundTLSOptions, config map[string]any, tlsSettings map[string]any) {
	if alpn, loaded := stringListValue(tlsSettings, "alpn"); loaded && len(alpn) > 0 {
		tlsValue.ALPN = splitCommaList(alpn)
		return
	}
	if alpn, loaded := stringListValue(config, "alpn"); loaded && len(alpn) > 0 {
		tlsValue.ALPN = splitCommaList(alpn)
	}
}

func splitCommaList(values []string) []string {
	out := make([]string, 0, len(values))
	for _, value := range values {
		for _, part := range strings.Split(value, ",") {
			trimmed := strings.TrimSpace(part)
			if trimmed != "" {
				out = append(out, trimmed)
			}
		}
	}
	return out
}

func applyMultiplexConfig(options any, config map[string]any) {
	muxConfig, loaded := mapValue(config, "multiplex")
	if !loaded {
		return
	}
	enabled, _ := boolValue(muxConfig, "enabled")
	if !enabled {
		return
	}
	mux := &option.InboundMultiplexOptions{Enabled: true}
	if padding, loaded := boolValue(muxConfig, "padding"); loaded {
		mux.Padding = padding
	}
	if brutalConfig, loaded := mapValue(muxConfig, "brutal"); loaded {
		if brutalEnabled, _ := boolValue(brutalConfig, "enabled"); brutalEnabled {
			brutal := &option.BrutalOptions{Enabled: true}
			if up, loaded := intValue(brutalConfig, "up_mbps"); loaded && up > 0 {
				brutal.UpMbps = up
			}
			if down, loaded := intValue(brutalConfig, "down_mbps"); loaded && down > 0 {
				brutal.DownMbps = down
			}
			mux.Brutal = brutal
		}
	}
	switch typed := options.(type) {
	case *option.VMessInboundOptions:
		typed.Multiplex = mux
	case *option.TrojanInboundOptions:
		typed.Multiplex = mux
	case *option.VLESSInboundOptions:
		typed.Multiplex = mux
	}
}

func applyMachineTLSConfig(inboundType string, options any, config map[string]any, machineTLS *option.InboundTLSOptions, nodeTLS *option.InboundTLSOptions) []string {
	tlsOptions, loaded := options.(option.InboundTLSOptionsWrapper)
	if !loaded {
		return nil
	}
	mode := panelTLSMode(inboundType, config)
	if mode == tlsModeDisabled {
		tlsOptions.ReplaceInboundTLSOptions(nil)
		return nil
	}
	var (
		tlsValue option.InboundTLSOptions
		warnings []string
	)
	if machineTLS != nil {
		tlsValue = *machineTLS
	}
	tlsSettings := extractTLSSettings(config)
	serverName, _ := stringValue(config, "server_name")
	if settingsServerName, _ := stringValue(tlsSettings, "server_name"); settingsServerName != "" && (serverName == "" || mode == tlsModeReality) {
		serverName = settingsServerName
	}
	if mode == tlsModeReality {
		applyRealitySettings(&tlsValue, tlsSettings, serverName)
	} else {
		if certConfig, loaded := mapValue(config, "cert_config"); loaded {
			if warning := applyCertConfig(&tlsValue, certConfig, true); warning != "" {
				warnings = append(warnings, warning)
			}
		}
		applyECHConfig(&tlsValue, tlsSettings)
	}
	if serverName != "" {
		tlsValue.ServerName = serverName
	}
	applyALPNConfig(&tlsValue, config, tlsSettings)
	mergeTLSOptions(&tlsValue, nodeTLS)
	tlsValue.Enabled = true
	tlsOptions.ReplaceInboundTLSOptions(&tlsValue)
	return warnings
}

func clearTLSCertificate(tlsValue *option.InboundTLSOptions) {
	tlsValue.Certificate = nil
	tlsValue.CertificatePath = ""
	tlsValue.Key = nil
	tlsValue.KeyPath = ""
	tlsValue.CertificateProvider = nil
	tlsValue.ACME = nil
}

func mergeTLSOptions(tlsValue *option.InboundTLSOptions, override *option.InboundTLSOptions) {
	if override == nil {
		return
	}
	if len(override.Certificate) > 0 || override.CertificatePath != "" || override.CertificateProvider != nil || override.ACME != nil {
		tlsValue.Certificate = nil
		tlsValue.CertificatePath = ""
		tlsValue.CertificateProvider = nil
		tlsValue.ACME = nil
	}
	if len(override.Key) > 0 || override.KeyPath != "" {
		tlsValue.Key = nil
		tlsValue.KeyPath = ""
	}
	target := reflect.ValueOf(tlsValue).Elem()
	source := reflect.ValueOf(override).Elem()
	for i := 0; i < source.NumField(); i++ {
		field := source.Field(i)
		if field.IsZero() {
			continue
		}
		target.Field(i).Set(field)
	}
}

func splitLines(content string) []string {
	return strings.Split(strings.ReplaceAll(strings.TrimSpace(content), "\r\n", "\n"), "\n")
}
