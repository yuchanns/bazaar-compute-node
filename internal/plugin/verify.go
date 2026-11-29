package plugin

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/moelua/bytecode"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin/luatask"
)

// DefaultCompileTimeout bounds static compilation of untrusted plugin bundles.
const DefaultCompileTimeout = 10 * time.Second

// CompiledModule holds the statically compiled Lua 5.5.1 chunks for an Archive without
// having executed any plugin code.
type CompiledModule struct {
	Main    string
	Chunks  map[string]*moelua.Chunk
	exports []string
}

// Exports returns the sorted list of verified export names for the module.
func (m *CompiledModule) Exports() []string {
	if m == nil {
		return nil
	}
	return slices.Clone(m.exports)
}

// RequiredExports returns the export function names statically required for a manifest's
// kind and declared capabilities.
func RequiredExports(m *Manifest) []string {
	if !m.Kind.UsesCode() {
		return nil
	}
	var req []string
	switch m.Kind {
	case KindChannel:
		req = append(req, "connect", "send", "disconnect")
		for _, c := range m.Capabilities {
			switch c {
			case "turn_events":
				req = append(req, "onTurnEvent")
			case "interactive_prompt":
				req = append(req, "promptInteraction")
			case "dm_resolve":
				req = append(req, "resolveDM")
			case "conversation_key":
				req = append(req, "conversationKey")
			case "webhook":
				req = append(req, "handleWebhook")
			}
		}
	case KindHarness:
		req = append(req, "openSession", "startTurn", "cancelTurn", "closeSession")
		for _, c := range m.Capabilities {
			switch c {
			case "inspect":
				req = append(req, "inspect")
			case "steer":
				req = append(req, "steerTurn")
			case "approval":
				req = append(req, "respondApproval")
			case "background_check":
				req = append(req, "hasBackgroundJob")
			case "quota":
				req = append(req, "readQuota")
			case "reconcile":
				req = append(req, "reconcileSession")
			}
		}
	case KindBridge:
		req = append(req, "start", "stop")
	case KindAuth:
		if slices.Contains(m.Capabilities, "custom") {
			req = append(req, "authenticate")
		}
	case KindExtension:
		req = append(req, "handleRequest")
	case KindRelay:
		req = append(req, "submit", "poll", "complete", "heartbeat")
	}
	slices.Sort(req)
	return slices.Compact(req)
}

// CompileAndVerifyArchive statically compiles every .lua file in the plugin archive using
// moelua without executing any Lua code, rejects binary bytecode chunks and forbidden external
// require() specifiers, and verifies all required exports are referenced by the module bundle.
// For non-code kinds (e.g. theme), it returns (nil, nil).
func CompileAndVerifyArchive(ctx context.Context, arc *Archive) (*CompiledModule, error) {
	return CompileAndVerifyArchiveWithModules(ctx, arc, nil)
}

// CompileAndVerifyArchiveWithModules performs the same static compilation and export verification
// as CompileAndVerifyArchive while also allowing require() calls targeting authorized custom
// host modules listed in allowedHostModules.
func CompileAndVerifyArchiveWithModules(ctx context.Context, arc *Archive, allowedHostModules map[string]struct{}) (*CompiledModule, error) {
	if arc == nil || arc.Manifest == nil {
		return nil, errors.New("plugin: nil archive or manifest")
	}
	if !arc.Manifest.Kind.UsesCode() {
		return nil, nil
	}
	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), DefaultCompileTimeout)
		defer cancel()
	}

	luaPaths := make([]string, 0, len(arc.Files))
	for name := range arc.Files {
		if strings.EqualFold(path.Ext(name), ".lua") {
			luaPaths = append(luaPaths, name)
		}
	}
	slices.Sort(luaPaths)

	if _, ok := arc.Files[arc.Manifest.Main]; !ok {
		return nil, fmt.Errorf("plugin: main module %q not found in archive", arc.Manifest.Main)
	}

	chunks := make(map[string]*moelua.Chunk, len(luaPaths))
	constStrings := make(map[string]struct{})

	for _, archivePath := range luaPaths {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("plugin: compile aborted: %w", err)
		}
		src := arc.Files[archivePath]
		if bytes.HasPrefix(src, []byte("\x1bLua")) {
			return nil, fmt.Errorf("plugin: precompiled binary bytecode %q is forbidden in plugin.zip", archivePath)
		}
		ch, err := moelua.Compile("@"+archivePath, string(src))
		if err != nil {
			return nil, fmt.Errorf("plugin: compile %q: %w", archivePath, err)
		}
		chunks[archivePath] = ch
		collectProtoStrings(ch.Proto(), constStrings)
		if err := verifyStaticRequires(arc.Files, archivePath, src, allowedHostModules); err != nil {
			return nil, err
		}
	}

	req := RequiredExports(arc.Manifest)
	var missing []string
	for _, name := range req {
		if _, ok := constStrings[name]; !ok {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("plugin: %q (kind %q) missing required static exports: %s", arc.Manifest.ID, arc.Manifest.Kind, strings.Join(missing, ", "))
	}

	return &CompiledModule{
		Main:    arc.Manifest.Main,
		Chunks:  chunks,
		exports: req,
	}, nil
}

func collectProtoStrings(p *bytecode.Proto, out map[string]struct{}) {
	if p == nil {
		return
	}
	for _, c := range p.Consts {
		if c.Kind == bytecode.ConstString {
			out[c.Str] = struct{}{}
		}
	}
	for _, child := range p.Protos {
		collectProtoStrings(child, out)
	}
}

// BuiltinHostModules lists all policy-gated or built-in host Lua modules exposed via require("bazaar.*").
var builtinHostModules = map[string]struct{}{
	"bazaar.task":        {},
	"bazaar.timers":      {},
	"bazaar.json":        {},
	"bazaar.url":         {},
	"bazaar.time":        {},
	"bazaar.crypto":      {},
	"bazaar.compress":    {},
	"bazaar.log":         {},
	"bazaar.audit":       {},
	"bazaar.review":      {},
	"bazaar.secrets":     {},
	"bazaar.kv":          {},
	"bazaar.http":        {},
	"bazaar.ws":          {},
	"bazaar.attachments": {},
	"bazaar.process":     {},
	"bazaar.fs":          {},
	"bazaar.collections": {},
	"bazaar.api":         {},
}

// IsBuiltinHostModule reports whether specifier names a known built-in bazaar.* host module.
func IsBuiltinHostModule(specifier string) bool {
	_, ok := builtinHostModules[specifier]
	return ok
}

func verifyStaticRequires(files map[string][]byte, archivePath string, src []byte, allowedHostModules map[string]struct{}) error {
	for _, spec := range extractStaticRequireSpecifiers(string(src)) {
		if strings.HasPrefix(spec, "bazaar.") {
			if !IsBuiltinHostModule(spec) {
				return fmt.Errorf("plugin: %q: unknown host module %q", archivePath, spec)
			}
			continue
		}
		if _, ok := allowedHostModules[spec]; ok {
			continue
		}
		if _, err := ResolveArchiveLuaModule(files, spec); err != nil {
			return fmt.Errorf("plugin: %q: %w", archivePath, err)
		}
	}
	return nil
}

// extractStaticRequireSpecifiers lexically scans Lua 5.5 source for bare `require("...")`,
// `require '...'`, and `require [[...]]` calls while ignoring comments, string literal
// contents, and property/method accesses such as `obj.require("...")` or `obj:require("...")`.
func extractStaticRequireSpecifiers(src string) []string {
	var out []string
	n := len(src)
	prevNonWS := byte(0)

	skipWSAndComments := func(pos int) int {
		for pos < n {
			c := src[pos]
			if c == ' ' || c == '\t' || c == '\r' || c == '\n' || c == '\f' || c == '\v' {
				pos++
				continue
			}
			if c == '-' && pos+1 < n && src[pos+1] == '-' {
				pos += 2
				if pos < n && src[pos] == '[' {
					if _, end, ok := readLuaLongBracket(src, pos); ok {
						pos = end
						continue
					}
				}
				for pos < n && src[pos] != '\n' {
					pos++
				}
				continue
			}
			break
		}
		return pos
	}

	for i := 0; i < n; {
		c := src[i]
		if c == ' ' || c == '\t' || c == '\r' || c == '\n' || c == '\f' || c == '\v' {
			i++
			continue
		}
		if c == '-' && i+1 < n && src[i+1] == '-' {
			i = skipWSAndComments(i)
			continue
		}
		if c == '"' || c == '\'' {
			_, end := readLuaShortString(src, i)
			prevNonWS = c
			i = end
			continue
		}
		if c == '[' {
			if _, end, ok := readLuaLongBracket(src, i); ok {
				prevNonWS = ']'
				i = end
				continue
			}
		}
		if isLuaIdentStart(c) {
			start := i
			i++
			for i < n && isLuaIdentPart(src[i]) {
				i++
			}
			ident := src[start:i]
			if ident == "require" && prevNonWS != '.' && prevNonWS != ':' {
				j := skipWSAndComments(i)
				if j < n && src[j] == '(' {
					k := skipWSAndComments(j + 1)
					if spec, afterStr, ok := readLuaStringLiteral(src, k); ok {
						afterWS := skipWSAndComments(afterStr)
						if afterWS < n && src[afterWS] == ')' {
							out = append(out, spec)
							prevNonWS = ')'
							i = afterWS + 1
							continue
						}
					}
				} else if spec, afterStr, ok := readLuaStringLiteral(src, j); ok {
					out = append(out, spec)
					prevNonWS = '"'
					i = afterStr
					continue
				}
			}
			prevNonWS = src[i-1]
			continue
		}
		prevNonWS = c
		i++
	}
	return out
}

func isLuaIdentStart(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
}

func isLuaIdentPart(c byte) bool {
	return isLuaIdentStart(c) || (c >= '0' && c <= '9')
}

func readLuaStringLiteral(src string, pos int) (string, int, bool) {
	if pos >= len(src) {
		return "", pos, false
	}
	if src[pos] == '"' || src[pos] == '\'' {
		s, end := readLuaShortString(src, pos)
		return s, end, true
	}
	if src[pos] == '[' {
		return readLuaLongBracket(src, pos)
	}
	return "", pos, false
}

func readLuaShortString(src string, pos int) (string, int) {
	quote := src[pos]
	n := len(src)
	var b strings.Builder
	i := pos + 1
	for i < n {
		ch := src[i]
		i++
		if ch == '\\' && i < n {
			esc := src[i]
			i++
			switch esc {
			case 'n':
				b.WriteByte('\n')
			case 'r':
				b.WriteByte('\r')
			case 't':
				b.WriteByte('\t')
			case '\\', '"', '\'':
				b.WriteByte(esc)
			default:
				b.WriteByte('\\')
				b.WriteByte(esc)
			}
			continue
		}
		if ch == quote {
			return b.String(), i
		}
		b.WriteByte(ch)
	}
	return b.String(), n
}

func readLuaLongBracket(src string, pos int) (string, int, bool) {
	n := len(src)
	if pos >= n || src[pos] != '[' {
		return "", pos, false
	}
	j := pos + 1
	for j < n && src[j] == '=' {
		j++
	}
	if j >= n || src[j] != '[' {
		return "", pos, false
	}
	eqs := j - (pos + 1)
	closing := "]" + strings.Repeat("=", eqs) + "]"
	bodyStart := j + 1
	if bodyStart < n && src[bodyStart] == '\n' {
		bodyStart++
	} else if bodyStart+1 < n && src[bodyStart] == '\r' && src[bodyStart+1] == '\n' {
		bodyStart += 2
	}
	idx := strings.Index(src[bodyStart:], closing)
	if idx < 0 {
		return src[bodyStart:], n, true
	}
	return src[bodyStart : bodyStart+idx], bodyStart + idx + len(closing), true
}

// ResolveArchiveLuaModule resolves a Lua require() module name strictly within the plugin archive.
// Supports dotted module names (e.g. "helper", "sub.mod" -> "sub/mod.lua" or "sub/mod/init.lua")
// and relative dot-slash paths ("./helper" -> "helper.lua"), while rejecting parent traversal,
// absolute paths, OS stdlib names, or missing modules.
func ResolveArchiveLuaModule(files map[string][]byte, specifier string) (string, error) {
	if specifier == "" || strings.ContainsRune(specifier, '\\') || strings.ContainsRune(specifier, '\x00') {
		return "", fmt.Errorf("invalid require specifier %q", specifier)
	}
	if strings.HasPrefix(specifier, "/") || strings.Contains(specifier, "..") {
		return "", fmt.Errorf("external or escaping require %q is forbidden in plugin.zip", specifier)
	}
	norm := strings.TrimPrefix(specifier, "./")
	norm = strings.TrimSuffix(norm, ".lua")
	if norm == "" {
		return "", fmt.Errorf("invalid require specifier %q", specifier)
	}
	slashPath := strings.ReplaceAll(norm, ".", "/")
	cleaned := path.Clean(slashPath)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.HasPrefix(cleaned, "/") {
		return "", fmt.Errorf("require specifier %q escapes plugin archive root", specifier)
	}

	candidates := []string{
		cleaned + ".lua",
		path.Join(cleaned, "init.lua"),
	}
	for _, cand := range candidates {
		if _, ok := files[cand]; ok {
			return cand, nil
		}
	}
	return "", fmt.Errorf("external or missing require %q is forbidden in plugin.zip (module must exist inside archive)", specifier)
}

// VerifyRuntimeExports verifies that the Lua value returned by executing the plugin entrypoint
// is a table containing callable functions for every export required by m.Kind and m.Capabilities.
func VerifyRuntimeExports(s *moelua.State, m *Manifest, exportsVal moelua.Value) (*moelua.Table, error) {
	if !m.Kind.UsesCode() {
		return nil, nil
	}
	if !exportsVal.IsTable() {
		return nil, fmt.Errorf("plugin: %q entrypoint %q must return an exports table", m.ID, m.Main)
	}
	tbl := s.TableOf(exportsVal)
	var missing []string
	for _, req := range RequiredExports(m) {
		v := tbl.GetString(req)
		if !luatask.IsCallable(s, v) {
			missing = append(missing, req)
		}
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("plugin: %q (kind %q) missing required runtime exports: %s", m.ID, m.Kind, strings.Join(missing, ", "))
	}
	return tbl, nil
}
