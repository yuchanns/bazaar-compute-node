package plugin

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// APIVersion is the current plugin manifest API contract version.
const APIVersion = 1

// HostKind identifies which Bazaar Compute host is validating or loading a plugin.
type HostKind string

const (
	HostNode   HostKind = "node"
	HostServer HostKind = "server"
	HostAny    HostKind = "any"
)

// Kind classifies a plugin's domain contract and permission boundaries.
type Kind string

const (
	KindChannel      Kind = "channel"
	KindHarness      Kind = "harness"
	KindBridge       Kind = "bridge"
	KindConfigSource Kind = "config-source"
	KindDBResolver   Kind = "db-resolver"
	KindTheme        Kind = "theme"
	KindAuth         Kind = "auth"
	KindExtension    Kind = "extension"
	KindRelay        Kind = "relay"
)

var (
	idPattern             = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{1,62}$`)
	collectionNamePattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,62}$`)
	fieldNamePattern      = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_.-]{0,62}$`)
	semverPattern         = regexp.MustCompile(`^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-([0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?(?:\+([0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?$`)
	hostAPIScopePattern   = regexp.MustCompile(`^[a-z][a-z0-9_-]*(\.[a-z0-9_*-]+)+$`)
	execCmdPattern        = regexp.MustCompile(`^[A-Za-z0-9._+-]+$`)
)

// Manifest is the static plugin.json descriptor bundled at the root of every plugin.zip.
type Manifest struct {
	ID             string                    `json:"id"`
	Name           string                    `json:"name"`
	Description    string                    `json:"description,omitempty"`
	Kind           Kind                      `json:"kind"`
	Version        string                    `json:"version"`
	APIVersion     int                       `json:"apiVersion"`
	MinHostVersion string                    `json:"minHostVersion"`
	License        string                    `json:"license,omitempty"`
	Main           string                    `json:"main,omitempty"`
	ConfigSchema   *ConfigSchema             `json:"configSchema,omitempty"`
	Capabilities   []string                  `json:"capabilities,omitempty"`
	Permissions    Permissions               `json:"permissions"`
	Collections    map[string]CollectionSpec `json:"collections,omitempty"`
}

// ConfigSchema represents the supported JSON Schema subset for plugin configuration.
type ConfigSchema struct {
	Type                 string                    `json:"type"`
	AdditionalProperties *bool                     `json:"additionalProperties,omitempty"`
	Required             []string                  `json:"required,omitempty"`
	Properties           map[string]ConfigProperty `json:"properties,omitempty"`
}

// ConfigProperty describes a single property in ConfigSchema.
type ConfigProperty struct {
	Type        string `json:"type"`
	Title       string `json:"title,omitempty"`
	Description string `json:"description,omitempty"`
	Default     any    `json:"default,omitempty"`
	Enum        []any  `json:"enum,omitempty"`
	WriteOnly   bool   `json:"writeOnly,omitempty"`
	XInspect    string `json:"x-inspect,omitempty"`
}

// CollectionSpec declares a dialect-agnostic plugin collection and its indexed fields.
type CollectionSpec struct {
	Indexes map[string]string `json:"indexes,omitempty"`
}

// Permissions declares all privileged host capabilities requested by a plugin.
type Permissions struct {
	Exec         []string `json:"exec,omitempty"`
	FSRead       []string `json:"fsRead,omitempty"`
	Network      []string `json:"network,omitempty"`
	Webhook      bool     `json:"webhook,omitempty"`
	Attachments  bool     `json:"attachments,omitempty"`
	HostAPI      []string `json:"hostApi,omitempty"`
	Crypto       bool     `json:"crypto,omitempty"`
	Cache        bool     `json:"cache,omitempty"`
	PrivateHosts []string `json:"privateHosts,omitempty"`
	Env          bool     `json:"env,omitempty"`
}

// PermissionDiff captures newly added permissions between an approved and incoming manifest.
type PermissionDiff struct {
	Exec         []string `json:"exec,omitempty"`
	FSRead       []string `json:"fsRead,omitempty"`
	Network      []string `json:"network,omitempty"`
	Webhook      bool     `json:"webhook,omitempty"`
	Attachments  bool     `json:"attachments,omitempty"`
	HostAPI      []string `json:"hostApi,omitempty"`
	Crypto       bool     `json:"crypto,omitempty"`
	Cache        bool     `json:"cache,omitempty"`
	PrivateHosts []string `json:"privateHosts,omitempty"`
	Env          bool     `json:"env,omitempty"`
}

// ParseManifest decodes plugin.json strictly (rejecting unknown fields and trailing data)
// and validates it against hostKind and hostVersion.
func ParseManifest(data []byte, hostKind HostKind, hostVersion string) (*Manifest, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()

	var m Manifest
	if err := dec.Decode(&m); err != nil {
		return nil, fmt.Errorf("plugin: parse plugin.json: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, errors.New("plugin: plugin.json contains trailing data")
	}

	if err := m.Validate(hostKind, hostVersion); err != nil {
		return nil, err
	}
	m.Permissions = m.Permissions.Normalize()
	if len(m.Capabilities) > 0 {
		slices.Sort(m.Capabilities)
	}
	return &m, nil
}

// Validate checks every static manifest invariant without executing any plugin code.
func (m *Manifest) Validate(hostKind HostKind, hostVersion string) error {
	if !idPattern.MatchString(m.ID) {
		return fmt.Errorf("plugin: invalid id %q (must match %s)", m.ID, idPattern.String())
	}
	if strings.TrimSpace(m.Name) == "" {
		return errors.New("plugin: name is required")
	}
	if !m.Kind.ValidForHost(hostKind) {
		return fmt.Errorf("plugin: kind %q is not supported by %s host", m.Kind, hostKind)
	}
	if !semverPattern.MatchString(m.Version) {
		return fmt.Errorf("plugin: invalid version %q (must be semver)", m.Version)
	}
	if m.APIVersion != APIVersion {
		return fmt.Errorf("plugin: unsupported apiVersion %d (host supports %d)", m.APIVersion, APIVersion)
	}
	if !semverPattern.MatchString(m.MinHostVersion) {
		return fmt.Errorf("plugin: invalid minHostVersion %q (must be semver)", m.MinHostVersion)
	}
	if hostVersion != "" {
		cmp, err := CompareSemver(hostVersion, m.MinHostVersion)
		if err != nil {
			return fmt.Errorf("plugin: compare host version: %w", err)
		}
		if cmp < 0 {
			return fmt.Errorf("plugin: requires host >= %s (current host is %s)", m.MinHostVersion, hostVersion)
		}
	}

	if err := m.validateEntrypoint(); err != nil {
		return err
	}
	if err := m.validateCapabilities(); err != nil {
		return err
	}
	if err := m.validatePermissions(); err != nil {
		return err
	}
	if err := m.validateConfigSchema(); err != nil {
		return err
	}
	if err := m.validateCollections(); err != nil {
		return err
	}
	return nil
}

// ValidForHost reports whether k is valid for the given hostKind.
func (k Kind) ValidForHost(hostKind HostKind) bool {
	switch hostKind {
	case HostNode:
		switch k {
		case KindChannel, KindHarness, KindBridge, KindConfigSource, KindDBResolver:
			return true
		}
	case HostServer:
		switch k {
		case KindTheme, KindAuth, KindExtension, KindRelay, KindConfigSource, KindDBResolver:
			return true
		}
	case HostAny:
		switch k {
		case KindChannel, KindHarness, KindBridge, KindConfigSource, KindDBResolver,
			KindTheme, KindAuth, KindExtension, KindRelay:
			return true
		}
	}
	return false
}

// UsesCode reports whether plugins of kind k execute Lua code in moelua.
func (k Kind) UsesCode() bool {
	return k != KindTheme
}

func (m *Manifest) validateEntrypoint() error {
	if m.Kind == KindTheme {
		if m.Main != "" {
			return errors.New("plugin: theme plugins must not declare main")
		}
		return nil
	}
	if m.Main == "" {
		return fmt.Errorf("plugin: kind %q requires main entrypoint", m.Kind)
	}
	clean, err := sanitizeArchivePath(m.Main)
	if err != nil {
		return fmt.Errorf("plugin: invalid main path %q: %w", m.Main, err)
	}
	if !strings.EqualFold(path.Ext(clean), ".lua") {
		return fmt.Errorf("plugin: main entrypoint %q must have .lua extension", m.Main)
	}
	m.Main = clean
	return nil
}

func allowedCapabilities(k Kind) map[string]bool {
	switch k {
	case KindChannel:
		return map[string]bool{
			"typing":             true,
			"interactive_prompt": true,
			"dm_resolve":         true,
			"conversation_key":   true,
			"webhook":            true,
		}
	case KindHarness:
		return map[string]bool{
			"inspect":          true,
			"steer":            true,
			"approval":         true,
			"background_check": true,
			"quota":            true,
		}
	case KindBridge:
		return map[string]bool{}
	case KindConfigSource:
		return map[string]bool{
			"save": true,
		}
	case KindDBResolver:
		return map[string]bool{
			"on_config_change": true,
		}
	case KindAuth:
		return map[string]bool{
			"oidc":   true,
			"custom": true,
		}
	case KindExtension:
		return map[string]bool{
			"sidebar":  true,
			"overview": true,
			"settings": true,
			"detail":   true,
		}
	case KindRelay:
		return map[string]bool{}
	default:
		return nil
	}
}

func (m *Manifest) validateCapabilities() error {
	if m.Kind == KindTheme {
		if len(m.Capabilities) > 0 {
			return errors.New("plugin: theme plugins must not declare capabilities")
		}
		return nil
	}
	allowed := allowedCapabilities(m.Kind)
	seen := make(map[string]struct{}, len(m.Capabilities))
	for _, capName := range m.Capabilities {
		if !allowed[capName] {
			return fmt.Errorf("plugin: capability %q is not valid for kind %q", capName, m.Kind)
		}
		if _, dup := seen[capName]; dup {
			return fmt.Errorf("plugin: duplicate capability %q", capName)
		}
		seen[capName] = struct{}{}
	}
	return nil
}

func (m *Manifest) validatePermissions() error {
	p := m.Permissions
	if m.Kind == KindTheme {
		if !p.IsEmpty() || p.Crypto || p.Cache {
			return errors.New("plugin: theme plugins must not declare permissions")
		}
		return nil
	}

	// Per-kind permission boundary matrix (§5.1 & §5.2).
	switch m.Kind {
	case KindChannel:
		if len(p.Exec) > 0 {
			return errors.New("plugin: channel plugins cannot request exec permission")
		}
		if len(p.FSRead) > 0 {
			return errors.New("plugin: channel plugins cannot request fsRead permission")
		}
		if len(p.HostAPI) > 0 {
			return errors.New("plugin: channel plugins cannot request hostApi permission")
		}
		if p.Cache {
			return errors.New("plugin: channel plugins cannot request infra cache permission")
		}
	case KindHarness:
		if p.Webhook {
			return errors.New("plugin: harness plugins cannot request webhook permission")
		}
		if p.Attachments {
			return errors.New("plugin: harness plugins cannot request attachments permission")
		}
		if len(p.HostAPI) > 0 {
			return errors.New("plugin: harness plugins cannot request hostApi permission")
		}
		if p.Cache {
			return errors.New("plugin: harness plugins cannot request infra cache permission")
		}
	case KindBridge:
		if len(p.Exec) > 0 {
			return errors.New("plugin: bridge plugins cannot request exec permission")
		}
		if len(p.FSRead) > 0 {
			return errors.New("plugin: bridge plugins cannot request fsRead permission")
		}
		if p.Webhook {
			return errors.New("plugin: bridge plugins cannot request webhook permission")
		}
		if p.Attachments {
			return errors.New("plugin: bridge plugins cannot request attachments permission")
		}
		if p.Cache {
			return errors.New("plugin: bridge plugins cannot request infra cache permission")
		}
	case KindConfigSource, KindDBResolver:
		if len(p.Exec) > 0 {
			return fmt.Errorf("plugin: %s plugins cannot request exec permission", m.Kind)
		}
		if len(p.FSRead) > 0 {
			return fmt.Errorf("plugin: %s plugins cannot request fsRead permission", m.Kind)
		}
		if p.Webhook {
			return fmt.Errorf("plugin: %s plugins cannot request webhook permission", m.Kind)
		}
		if p.Attachments {
			return fmt.Errorf("plugin: %s plugins cannot request attachments permission", m.Kind)
		}
		if len(p.HostAPI) > 0 {
			return fmt.Errorf("plugin: %s plugins cannot request hostApi permission", m.Kind)
		}
	case KindAuth, KindRelay:
		if len(p.Exec) > 0 || len(p.FSRead) > 0 || p.Webhook || p.Attachments || len(p.HostAPI) > 0 {
			return fmt.Errorf("plugin: %s plugins can only request network/crypto/cache permissions", m.Kind)
		}
	case KindExtension:
		if len(p.Exec) > 0 || len(p.FSRead) > 0 || p.Webhook || p.Cache {
			return errors.New("plugin: extension plugins cannot request exec, fsRead, webhook, or infra cache permissions")
		}
	}

	// Validate individual permission entries.
	for _, cmd := range p.Exec {
		if !execCmdPattern.MatchString(cmd) {
			return fmt.Errorf("plugin: invalid exec command %q (must be a bare executable name, no paths or shell syntax)", cmd)
		}
	}
	for _, rawPath := range p.FSRead {
		if err := validateFSReadDecl(rawPath); err != nil {
			return err
		}
	}
	for _, hostPat := range p.Network {
		if err := validateHostPattern(hostPat); err != nil {
			return fmt.Errorf("plugin: invalid network host %q: %w", hostPat, err)
		}
	}
	for _, priv := range p.PrivateHosts {
		if err := validatePrivateHost(priv); err != nil {
			return fmt.Errorf("plugin: invalid privateHost %q: %w", priv, err)
		}
	}
	for _, scope := range p.HostAPI {
		if !hostAPIScopePattern.MatchString(scope) {
			return fmt.Errorf("plugin: invalid hostApi scope %q", scope)
		}
	}
	if slices.Contains(m.Capabilities, "webhook") && !p.Webhook {
		return errors.New("plugin: webhook capability requires permissions.webhook = true")
	}
	return nil
}

func validateFSReadDecl(p string) error {
	if p == "" || strings.ContainsRune(p, '\x00') || strings.ContainsRune(p, '\\') {
		return fmt.Errorf("plugin: invalid fsRead path %q", p)
	}
	if after, ok := strings.CutPrefix(p, "~/"); ok {
		rest := after
		if rest == "" {
			return errors.New("plugin: fsRead cannot grant entire home directory ~/")
		}
		for seg := range strings.SplitSeq(rest, "/") {
			if seg == "" || seg == "." || seg == ".." {
				return fmt.Errorf("plugin: invalid fsRead path %q", p)
			}
		}
		return nil
	}
	if strings.HasPrefix(p, "/") {
		if p == "/" {
			return errors.New("plugin: fsRead cannot grant filesystem root /")
		}
		for seg := range strings.SplitSeq(strings.TrimPrefix(p, "/"), "/") {
			if seg == "" || seg == "." || seg == ".." {
				return fmt.Errorf("plugin: invalid fsRead path %q", p)
			}
		}
		return nil
	}
	// Normalized Windows drive path (e.g. C:/Users/alice/state), forbidding bare drive root C:/.
	if len(p) >= 4 && p[1] == ':' && p[2] == '/' && ((p[0] >= 'a' && p[0] <= 'z') || (p[0] >= 'A' && p[0] <= 'Z')) {
		rest := p[3:]
		for seg := range strings.SplitSeq(rest, "/") {
			if seg == "" || seg == "." || seg == ".." {
				return fmt.Errorf("plugin: invalid fsRead path %q", p)
			}
		}
		return nil
	}
	return fmt.Errorf("plugin: fsRead path %q must be absolute or start with ~/", p)
}

func validateHostPattern(pattern string) error {
	h := strings.ToLower(strings.TrimSpace(pattern))
	if h == "" || h != pattern && strings.TrimSpace(pattern) != pattern {
		return errors.New("must not be empty or have surrounding whitespace")
	}
	// Recognize valid IPv4/IPv6 literals (including bracketed IPv6) before applying
	// hostname-only colon restrictions.
	if !strings.ContainsAny(h, " \t\r\n/@?#") {
		bare := strings.TrimPrefix(strings.TrimSuffix(h, "]"), "[")
		if ip := net.ParseIP(bare); ip != nil {
			return nil
		}
	}
	if strings.ContainsAny(h, " \t\r\n/:@?#") {
		return errors.New("must be a bare hostname, IP literal, or *.domain pattern without scheme, port, or path")
	}
	if h == "*" {
		return nil
	}
	if after, ok := strings.CutPrefix(h, "*."); ok {
		h = after
		if h == "" || strings.Contains(h, "*") {
			return errors.New("invalid wildcard host")
		}
	} else if strings.Contains(h, "*") {
		return errors.New("wildcard is only allowed as leading *.")
	}
	if ip := net.ParseIP(h); ip != nil {
		return nil
	}
	labels := strings.SplitSeq(h, ".")
	for label := range labels {
		if label == "" || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return errors.New("invalid DNS label")
		}
		for i := range len(label) {
			c := label[i]
			if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-') {
				return errors.New("invalid character in hostname")
			}
		}
	}
	return nil
}

func validatePrivateHost(entry string) error {
	e := strings.TrimSpace(entry)
	if e == "" {
		return errors.New("must not be empty")
	}
	if _, _, err := net.ParseCIDR(e); err == nil {
		return nil
	}
	return validateHostPattern(e)
}

func (m *Manifest) validateConfigSchema() error {
	if m.ConfigSchema == nil {
		return nil
	}
	if m.ConfigSchema.Type != "object" {
		return fmt.Errorf("plugin: configSchema.type must be \"object\", got %q", m.ConfigSchema.Type)
	}
	for propName, prop := range m.ConfigSchema.Properties {
		if strings.TrimSpace(propName) == "" {
			return errors.New("plugin: configSchema property name cannot be empty")
		}
		switch prop.Type {
		case "string", "number", "integer", "boolean", "array", "object":
		default:
			return fmt.Errorf("plugin: configSchema property %q has unsupported type %q", propName, prop.Type)
		}
	}
	for _, req := range m.ConfigSchema.Required {
		if _, ok := m.ConfigSchema.Properties[req]; !ok {
			return fmt.Errorf("plugin: configSchema required field %q is not defined in properties", req)
		}
	}
	return nil
}

func (m *Manifest) validateCollections() error {
	if len(m.Collections) == 0 {
		return nil
	}
	if m.Kind == KindTheme {
		return errors.New("plugin: theme plugins must not declare collections")
	}
	if m.Kind == KindConfigSource || m.Kind == KindDBResolver {
		return fmt.Errorf("plugin: %s plugins cannot declare database collections", m.Kind)
	}
	for colName, spec := range m.Collections {
		if !collectionNamePattern.MatchString(colName) {
			return fmt.Errorf("plugin: invalid collection name %q", colName)
		}
		for fieldName, fieldType := range spec.Indexes {
			if !fieldNamePattern.MatchString(fieldName) {
				return fmt.Errorf("plugin: invalid index field %q in collection %q", fieldName, colName)
			}
			switch fieldType {
			case "string", "number", "boolean":
			default:
				return fmt.Errorf("plugin: collection %q index field %q has invalid type %q (must be string, number, or boolean)", colName, fieldName, fieldType)
			}
		}
	}
	return nil
}

// WriteOnlyFields returns sorted property names marked writeOnly: true in configSchema.
func (m *Manifest) WriteOnlyFields() []string {
	if m.ConfigSchema == nil || len(m.ConfigSchema.Properties) == 0 {
		return nil
	}
	var out []string
	for name, prop := range m.ConfigSchema.Properties {
		if prop.WriteOnly {
			out = append(out, name)
		}
	}
	slices.Sort(out)
	return out
}

// Normalize returns a canonical copy of p with sorted, deduplicated slices.
func (p Permissions) Normalize() Permissions {
	return Permissions{
		Exec:         normalizeList(p.Exec, false),
		FSRead:       normalizeList(p.FSRead, false),
		Network:      normalizeList(p.Network, true),
		Webhook:      p.Webhook,
		Attachments:  p.Attachments,
		HostAPI:      normalizeList(p.HostAPI, false),
		Crypto:       p.Crypto,
		Cache:        p.Cache,
		PrivateHosts: normalizeList(p.PrivateHosts, true),
		Env:          p.Env,
	}
}

func normalizeList(in []string, lower bool) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, 0, len(in))
	for _, v := range in {
		v = strings.TrimSpace(v)
		if v == "" {
			continue
		}
		if lower {
			v = strings.ToLower(v)
		}
		out = append(out, v)
	}
	slices.Sort(out)
	out = slices.Compact(out)
	if len(out) == 0 {
		return nil
	}
	return out
}

// IsEmpty reports whether p requests zero privileged capabilities requiring human review.
func (p Permissions) IsEmpty() bool {
	return len(p.Exec) == 0 &&
		len(p.FSRead) == 0 &&
		len(p.Network) == 0 &&
		!p.Webhook &&
		!p.Attachments &&
		len(p.HostAPI) == 0 &&
		len(p.PrivateHosts) == 0 &&
		!p.Cache &&
		!p.Env
}

// ApprovalHash computes the deterministic SHA-256 hex digest of the normalized permissions set.
func (p Permissions) ApprovalHash() string {
	norm := p.Normalize()
	raw, _ := json.Marshal(norm)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// Summary returns a compact single-line permission summary for table output.
func (p Permissions) Summary() string {
	norm := p.Normalize()
	var parts []string
	if len(norm.Exec) > 0 {
		parts = append(parts, fmt.Sprintf("exec(%d)", len(norm.Exec)))
	}
	if len(norm.FSRead) > 0 {
		parts = append(parts, fmt.Sprintf("fsRead(%d)", len(norm.FSRead)))
	}
	if len(norm.Network) > 0 {
		parts = append(parts, fmt.Sprintf("net(%d)", len(norm.Network)))
	}
	if len(norm.PrivateHosts) > 0 {
		parts = append(parts, fmt.Sprintf("privateNet(%d)", len(norm.PrivateHosts)))
	}
	if norm.Webhook {
		parts = append(parts, "webhook")
	}
	if norm.Attachments {
		parts = append(parts, "attachments")
	}
	if len(norm.HostAPI) > 0 {
		parts = append(parts, fmt.Sprintf("hostApi(%d)", len(norm.HostAPI)))
	}
	if norm.Cache {
		parts = append(parts, "cache")
	}
	if norm.Env {
		parts = append(parts, "env")
	}
	if len(parts) == 0 {
		return "none"
	}
	return strings.Join(parts, " ")
}

// AddedPermissions computes permissions requested by incoming that are not covered by existing.
func AddedPermissions(existing, incoming Permissions) PermissionDiff {
	a := existing.Normalize()
	b := incoming.Normalize()
	return PermissionDiff{
		Exec:         diffAdded(a.Exec, b.Exec),
		FSRead:       diffAdded(a.FSRead, b.FSRead),
		Network:      diffAdded(a.Network, b.Network),
		Webhook:      !a.Webhook && b.Webhook,
		Attachments:  !a.Attachments && b.Attachments,
		HostAPI:      diffAdded(a.HostAPI, b.HostAPI),
		Crypto:       !a.Crypto && b.Crypto,
		Cache:        !a.Cache && b.Cache,
		PrivateHosts: diffAdded(a.PrivateHosts, b.PrivateHosts),
		Env:          !a.Env && b.Env,
	}
}

func diffAdded(existing, incoming []string) []string {
	if len(incoming) == 0 {
		return nil
	}
	set := make(map[string]struct{}, len(existing))
	for _, v := range existing {
		set[v] = struct{}{}
	}
	var added []string
	for _, v := range incoming {
		if _, ok := set[v]; !ok {
			added = append(added, v)
		}
	}
	return added
}

// IsEmpty reports whether the diff contains zero newly added permissions.
func (d PermissionDiff) IsEmpty() bool {
	return len(d.Exec) == 0 &&
		len(d.FSRead) == 0 &&
		len(d.Network) == 0 &&
		!d.Webhook &&
		!d.Attachments &&
		len(d.HostAPI) == 0 &&
		!d.Crypto &&
		!d.Cache &&
		len(d.PrivateHosts) == 0 &&
		!d.Env
}

// Lines formats the added permissions as human-readable "+ category: value" lines.
func (d PermissionDiff) Lines() []string {
	var lines []string
	for _, v := range d.Exec {
		lines = append(lines, "+ exec: "+v)
	}
	for _, v := range d.FSRead {
		lines = append(lines, "+ fsRead: "+v)
	}
	for _, v := range d.Network {
		lines = append(lines, "+ network: "+v)
	}
	for _, v := range d.PrivateHosts {
		lines = append(lines, "+ privateHosts: "+v)
	}
	if d.Webhook {
		lines = append(lines, "+ webhook: true")
	}
	if d.Attachments {
		lines = append(lines, "+ attachments: true")
	}
	for _, v := range d.HostAPI {
		lines = append(lines, "+ hostApi: "+v)
	}
	if d.Cache {
		lines = append(lines, "+ cache: true")
	}
	if d.Crypto {
		lines = append(lines, "+ crypto: true")
	}
	if d.Env {
		lines = append(lines, "+ env: true (configured writeOnly *_env variables)")
	}
	return lines
}

// CompareSemver compares two semantic version strings (a < b => -1, a == b => 0, a > b => 1).
func CompareSemver(a, b string) (int, error) {
	pa, err := parseSemver(a)
	if err != nil {
		return 0, err
	}
	pb, err := parseSemver(b)
	if err != nil {
		return 0, err
	}
	for i := range 3 {
		if c := cmp.Compare(pa.core[i], pb.core[i]); c != 0 {
			return c, nil
		}
	}
	// Release > prerelease.
	if pa.pre == "" && pb.pre == "" {
		return 0, nil
	}
	if pa.pre == "" {
		return 1, nil
	}
	if pb.pre == "" {
		return -1, nil
	}
	aParts := strings.Split(pa.pre, ".")
	bParts := strings.Split(pb.pre, ".")
	for i := range min(len(aParts), len(bParts)) {
		if aParts[i] == bParts[i] {
			continue
		}
		ai, aErr := strconv.Atoi(aParts[i])
		bi, bErr := strconv.Atoi(bParts[i])
		switch {
		case aErr == nil && bErr == nil:
			return cmp.Compare(ai, bi), nil
		case aErr == nil && bErr != nil:
			return -1, nil
		case aErr != nil && bErr == nil:
			return 1, nil
		default:
			return cmp.Compare(aParts[i], bParts[i]), nil
		}
	}
	return cmp.Compare(len(aParts), len(bParts)), nil
}

type parsedSemver struct {
	core [3]int
	pre  string
}

func parseSemver(s string) (parsedSemver, error) {
	m := semverPattern.FindStringSubmatch(s)
	if m == nil {
		return parsedSemver{}, fmt.Errorf("invalid semver %q", s)
	}
	var out parsedSemver
	for i := range 3 {
		n, err := strconv.Atoi(m[i+1])
		if err != nil {
			return parsedSemver{}, fmt.Errorf("invalid semver %q: %w", s, err)
		}
		out.core[i] = n
	}
	out.pre = m[4]
	return out, nil
}
