package cfgmigrate

import (
	"errors"
	"fmt"
	"runtime"
	"strings"
)

type markerEnv struct {
	sysPlatform     string
	osName          string
	platformSystem  string
	platformMachine string
}

func resolveMarkerEnv(goos, goarch string) markerEnv {
	if goos == "" {
		goos = runtime.GOOS
	}
	if goarch == "" {
		goarch = runtime.GOARCH
	}

	var sysPlatform, osName, platformSystem string
	switch goos {
	case "windows":
		sysPlatform = "win32"
		osName = "nt"
		platformSystem = "Windows"
	case "darwin":
		sysPlatform = "darwin"
		osName = "posix"
		platformSystem = "Darwin"
	case "linux":
		sysPlatform = "linux"
		osName = "posix"
		platformSystem = "Linux"
	case "freebsd":
		sysPlatform = "freebsd"
		osName = "posix"
		platformSystem = "FreeBSD"
	case "openbsd":
		sysPlatform = "openbsd"
		osName = "posix"
		platformSystem = "OpenBSD"
	case "netbsd":
		sysPlatform = "netbsd"
		osName = "posix"
		platformSystem = "NetBSD"
	default:
		sysPlatform = goos
		osName = "posix"
		platformSystem = goos
	}

	var platformMachine string
	switch {
	case goos == "windows" && goarch == "amd64":
		platformMachine = "AMD64"
	case goos == "windows" && goarch == "arm64":
		platformMachine = "ARM64"
	case goos == "windows" && goarch == "386":
		platformMachine = "x86"
	case goarch == "amd64":
		platformMachine = "x86_64"
	case goos == "darwin" && goarch == "arm64":
		platformMachine = "arm64"
	case goarch == "arm64":
		platformMachine = "aarch64"
	case goarch == "386":
		platformMachine = "i686"
	default:
		platformMachine = goarch
	}

	return markerEnv{
		sysPlatform:     sysPlatform,
		osName:          osName,
		platformSystem:  platformSystem,
		platformMachine: platformMachine,
	}
}

func (e markerEnv) lookup(name string) (string, bool) {
	switch name {
	case "sys_platform":
		return e.sysPlatform, true
	case "os_name":
		return e.osName, true
	case "platform_system":
		return e.platformSystem, true
	case "platform_machine":
		return e.platformMachine, true
	default:
		return "", false
	}
}

// packageApplies evaluates the optional PEP 508 environment marker on a v5
// contrib package requirement (e.g. "bazaar-contrib-sqlite~=0.3; sys_platform != 'win32'").
// Supported OS/arch markers are evaluated against env; malformed or unsupported
// markers return an explicit error instead of silently activating entries.
func packageApplies(pkgSpec string, env markerEnv) (bool, error) {
	_, rawMarker, hasMarker := strings.Cut(pkgSpec, ";")
	if !hasMarker {
		return true, nil
	}
	expr := strings.TrimSpace(rawMarker)
	if expr == "" {
		return false, fmt.Errorf("empty environment marker in package requirement %q", pkgSpec)
	}
	tokens, err := lexMarker(expr)
	if err != nil {
		return false, fmt.Errorf("invalid environment marker %q in %q: %w", expr, pkgSpec, err)
	}
	p := markerParser{tokens: tokens, env: env}
	val, err := p.parseOr()
	if err != nil {
		return false, fmt.Errorf("environment marker %q in %q: %w", expr, pkgSpec, err)
	}
	if p.pos != len(p.tokens) {
		return false, fmt.Errorf("environment marker %q in %q: unexpected token %q", expr, pkgSpec, p.tokens[p.pos].text)
	}
	return val, nil
}

type markerTokKind int

const (
	tokLParen markerTokKind = iota
	tokRParen
	tokIdent
	tokString
	tokOp
)

type markerToken struct {
	kind markerTokKind
	text string
}

func lexMarker(input string) ([]markerToken, error) {
	var tokens []markerToken
	i := 0
	for i < len(input) {
		ch := input[i]
		if ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n' {
			i++
			continue
		}
		if ch == '(' {
			tokens = append(tokens, markerToken{kind: tokLParen, text: "("})
			i++
			continue
		}
		if ch == ')' {
			tokens = append(tokens, markerToken{kind: tokRParen, text: ")"})
			i++
			continue
		}
		if ch == '\'' || ch == '"' {
			quote := ch
			i++
			start := i
			for i < len(input) && input[i] != quote {
				i++
			}
			if i >= len(input) {
				return nil, errors.New("unterminated string literal")
			}
			tokens = append(tokens, markerToken{kind: tokString, text: input[start:i]})
			i++
			continue
		}
		if strings.HasPrefix(input[i:], "===") {
			tokens = append(tokens, markerToken{kind: tokOp, text: "==="})
			i += 3
			continue
		}
		if i+1 < len(input) {
			two := input[i : i+2]
			if two == "==" || two == "!=" || two == "<=" || two == ">=" || two == "~=" {
				tokens = append(tokens, markerToken{kind: tokOp, text: two})
				i += 2
				continue
			}
		}
		if ch == '<' || ch == '>' {
			tokens = append(tokens, markerToken{kind: tokOp, text: string(ch)})
			i++
			continue
		}
		if isMarkerIdentStart(ch) {
			start := i
			i++
			for i < len(input) && isMarkerIdentContinue(input[i]) {
				i++
			}
			tokens = append(tokens, markerToken{kind: tokIdent, text: input[start:i]})
			continue
		}
		return nil, fmt.Errorf("unexpected character %q", ch)
	}
	return tokens, nil
}

func isMarkerIdentStart(ch byte) bool {
	return (ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z') || ch == '_'
}

func isMarkerIdentContinue(ch byte) bool {
	return isMarkerIdentStart(ch) || (ch >= '0' && ch <= '9')
}

type markerParser struct {
	tokens []markerToken
	pos    int
	env    markerEnv
}

func (p *markerParser) peek() (markerToken, bool) {
	if p.pos >= len(p.tokens) {
		return markerToken{}, false
	}
	return p.tokens[p.pos], true
}

func (p *markerParser) parseOr() (bool, error) {
	left, err := p.parseAnd()
	if err != nil {
		return false, err
	}
	for {
		tok, ok := p.peek()
		if !ok || tok.kind != tokIdent || tok.text != "or" {
			return left, nil
		}
		p.pos++
		right, err := p.parseAnd()
		if err != nil {
			return false, err
		}
		left = left || right
	}
}

func (p *markerParser) parseAnd() (bool, error) {
	left, err := p.parseExpr()
	if err != nil {
		return false, err
	}
	for {
		tok, ok := p.peek()
		if !ok || tok.kind != tokIdent || tok.text != "and" {
			return left, nil
		}
		p.pos++
		right, err := p.parseExpr()
		if err != nil {
			return false, err
		}
		left = left && right
	}
}

func (p *markerParser) parseExpr() (bool, error) {
	tok, ok := p.peek()
	if !ok {
		return false, errors.New("unexpected end of marker")
	}
	if tok.kind == tokLParen {
		p.pos++
		val, err := p.parseOr()
		if err != nil {
			return false, err
		}
		closeTok, ok := p.peek()
		if !ok || closeTok.kind != tokRParen {
			return false, errors.New("missing closing ')'")
		}
		p.pos++
		return val, nil
	}

	lhs, err := p.parseValue()
	if err != nil {
		return false, err
	}
	op, err := p.parseOp()
	if err != nil {
		return false, err
	}
	rhs, err := p.parseValue()
	if err != nil {
		return false, err
	}
	return evalMarkerOp(lhs, op, rhs)
}

func (p *markerParser) parseValue() (string, error) {
	tok, ok := p.peek()
	if !ok {
		return "", errors.New("expected marker variable or string literal")
	}
	p.pos++
	switch tok.kind {
	case tokString:
		return tok.text, nil
	case tokIdent:
		val, supported := p.env.lookup(tok.text)
		if !supported {
			return "", fmt.Errorf("unsupported marker variable %q", tok.text)
		}
		return val, nil
	default:
		return "", fmt.Errorf("expected marker variable or string literal, got %q", tok.text)
	}
}

func (p *markerParser) parseOp() (string, error) {
	tok, ok := p.peek()
	if !ok {
		return "", errors.New("expected comparison operator")
	}
	if tok.kind == tokOp {
		p.pos++
		return tok.text, nil
	}
	if tok.kind == tokIdent && tok.text == "in" {
		p.pos++
		return "in", nil
	}
	if tok.kind == tokIdent && tok.text == "not" {
		p.pos++
		next, ok := p.peek()
		if !ok || next.kind != tokIdent || next.text != "in" {
			return "", errors.New("expected 'in' after 'not'")
		}
		p.pos++
		return "not in", nil
	}
	return "", fmt.Errorf("expected comparison operator, got %q", tok.text)
}

func evalMarkerOp(lhs, op, rhs string) (bool, error) {
	switch op {
	case "==", "===":
		return lhs == rhs, nil
	case "!=":
		return lhs != rhs, nil
	case "<":
		return lhs < rhs, nil
	case "<=":
		return lhs <= rhs, nil
	case ">":
		return lhs > rhs, nil
	case ">=":
		return lhs >= rhs, nil
	case "in":
		return strings.Contains(rhs, lhs), nil
	case "not in":
		return !strings.Contains(rhs, lhs), nil
	default:
		return false, fmt.Errorf("unsupported marker operator %q", op)
	}
}
