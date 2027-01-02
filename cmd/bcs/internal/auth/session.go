package auth

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcs/internal/config"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcs/internal/store"
)

const SessionCookieName = "bcs_session"

var (
	ErrInvalidCredentials = errors.New("invalid username or password")
	ErrUnauthenticated    = errors.New("unauthenticated")
	ErrCSRFRejected       = errors.New("csrf verification failed")
)

type ctxKey struct{}

// Manager handles account authentication, signed sliding session cookies, and CSRF validation.
type Manager struct {
	store      *store.Store
	signingKey []byte
	ttl        time.Duration
	trustProxy bool
	publicURL  string
	now        func() time.Time
}

// NewManager creates an auth Manager deriving its HMAC key from box.
func NewManager(st *store.Store, box *config.SecretBox, cfg config.ServerConfig) *Manager {
	return &Manager{
		store:      st,
		signingKey: box.DeriveKey("bcs:session-cookie:v1"),
		ttl:        cfg.SessionTTL(),
		trustProxy: cfg.TrustProxy,
		publicURL:  cfg.PublicURL,
		now:        time.Now,
	}
}

// EnsureAdmin guarantees the built-in local admin account exists.
// When newly created, it returns the one-time generated plaintext password and created=true.
func (m *Manager) EnsureAdmin(ctx context.Context) (acc store.Account, generatedPassword string, created bool, err error) {
	acc, err = m.store.GetAccountByName(ctx, store.AdminAccountName)
	if err == nil {
		return acc, "", false, nil
	}
	if !errors.Is(err, store.ErrNotFound) {
		return store.Account{}, "", false, err
	}
	plain, err := GenerateRandomPassword(18)
	if err != nil {
		return store.Account{}, "", false, err
	}
	hash, err := HashPassword(plain)
	if err != nil {
		return store.Account{}, "", false, err
	}
	acc, err = m.store.CreateAccount(ctx, store.AdminAccountName, "Administrator", store.AuthTypeLocal, hash)
	if errors.Is(err, store.ErrConflict) {
		existing, gerr := m.store.GetAccountByName(ctx, store.AdminAccountName)
		return existing, "", false, gerr
	}
	if err != nil {
		return store.Account{}, "", false, err
	}
	return acc, plain, true, nil
}

// ResetPassword changes username's password (generating a random password if newPassword is empty)
// and bumps session_version to revoke all active sessions immediately.
func (m *Manager) ResetPassword(ctx context.Context, username, newPassword string) (string, error) {
	acc, err := m.store.GetAccountByName(ctx, strings.TrimSpace(username))
	if err != nil {
		return "", err
	}
	plain := newPassword
	if plain == "" {
		plain, err = GenerateRandomPassword(18)
		if err != nil {
			return "", err
		}
	}
	hash, err := HashPassword(plain)
	if err != nil {
		return "", err
	}
	if err := m.store.UpdatePassword(ctx, acc.ID, hash); err != nil {
		return "", err
	}
	return plain, nil
}

// Authenticate verifies username + password in timing-safe manner.
func (m *Manager) Authenticate(ctx context.Context, username, password string) (store.Account, error) {
	username = strings.TrimSpace(username)
	if username == "" || password == "" {
		_ = VerifyPassword(password, getDummyHash())
		return store.Account{}, ErrInvalidCredentials
	}
	acc, err := m.store.GetAccountByName(ctx, username)
	if err != nil {
		// Equalize scrypt work so unknown usernames cannot be distinguished by latency.
		_ = VerifyPassword(password, getDummyHash())
		if errors.Is(err, store.ErrNotFound) {
			return store.Account{}, ErrInvalidCredentials
		}
		return store.Account{}, err
	}
	if acc.AuthType != store.AuthTypeLocal || acc.PasswordHash == "" {
		_ = VerifyPassword(password, getDummyHash())
		return store.Account{}, ErrInvalidCredentials
	}
	if !VerifyPassword(password, acc.PasswordHash) {
		return store.Account{}, ErrInvalidCredentials
	}
	return acc, nil
}

func (m *Manager) signPayload(payload string) string {
	mac := hmac.New(sha256.New, m.signingKey)
	_, _ = mac.Write([]byte(payload))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func (m *Manager) encodeToken(accountID string, sessionVersion int64, expiresAt time.Time) string {
	payload := fmt.Sprintf("%s|%d|%d", accountID, sessionVersion, expiresAt.UnixMilli())
	return payload + "." + m.signPayload(payload)
}

func (m *Manager) parseToken(token string) (accountID string, sessionVersion int64, expiresAt time.Time, ok bool) {
	payload, sig, hasDot := strings.Cut(token, ".")
	if !hasDot || payload == "" || sig == "" {
		return "", 0, time.Time{}, false
	}
	wantSig := m.signPayload(payload)
	if !hmac.Equal([]byte(sig), []byte(wantSig)) {
		return "", 0, time.Time{}, false
	}
	parts := strings.Split(payload, "|")
	if len(parts) != 3 || parts[0] == "" {
		return "", 0, time.Time{}, false
	}
	ver, err1 := strconv.ParseInt(parts[1], 10, 64)
	expMs, err2 := strconv.ParseInt(parts[2], 10, 64)
	if err1 != nil || err2 != nil || ver < 1 {
		return "", 0, time.Time{}, false
	}
	exp := time.UnixMilli(expMs)
	if !exp.After(m.now()) {
		return "", 0, time.Time{}, false
	}
	return parts[0], ver, exp, true
}

func (m *Manager) isHTTPS(r *http.Request) bool {
	if r != nil && r.TLS != nil {
		return true
	}
	if m.trustProxy && r != nil && strings.EqualFold(strings.TrimSpace(r.Header.Get("X-Forwarded-Proto")), "https") {
		return true
	}
	return strings.HasPrefix(strings.ToLower(m.publicURL), "https://")
}

// SetSessionCookie writes a fresh signed sliding session cookie onto w.
func (m *Manager) SetSessionCookie(w http.ResponseWriter, r *http.Request, acc store.Account) {
	exp := m.now().Add(m.ttl)
	http.SetCookie(w, &http.Cookie{
		Name:     SessionCookieName,
		Value:    m.encodeToken(acc.ID, acc.SessionVersion, exp),
		Path:     "/",
		Expires:  exp,
		MaxAge:   int(m.ttl.Seconds()),
		HttpOnly: true,
		Secure:   m.isHTTPS(r),
		SameSite: http.SameSiteLaxMode,
	})
}

// ClearSessionCookie deletes the session cookie from the browser.
func (m *Manager) ClearSessionCookie(w http.ResponseWriter, r *http.Request) {
	http.SetCookie(w, &http.Cookie{
		Name:     SessionCookieName,
		Value:    "",
		Path:     "/",
		Expires:  time.Unix(0, 0),
		MaxAge:   -1,
		HttpOnly: true,
		Secure:   m.isHTTPS(r),
		SameSite: http.SameSiteLaxMode,
	})
}

// ResolveRequest authenticates r via the signed session cookie, verifies session_version
// against the database, and slides the cookie expiration forward once past half-life.
func (m *Manager) ResolveRequest(w http.ResponseWriter, r *http.Request) (store.Account, error) {
	c, err := r.Cookie(SessionCookieName)
	if err != nil || c.Value == "" {
		return store.Account{}, ErrUnauthenticated
	}
	accID, ver, exp, ok := m.parseToken(c.Value)
	if !ok {
		return store.Account{}, ErrUnauthenticated
	}
	acc, err := m.store.GetAccountByID(r.Context(), accID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return store.Account{}, ErrUnauthenticated
		}
		return store.Account{}, err
	}
	if acc.SessionVersion != ver {
		return store.Account{}, ErrUnauthenticated
	}
	if w != nil && exp.Sub(m.now()) < m.ttl/2 {
		m.SetSessionCookie(w, r, acc)
	}
	return acc, nil
}

// CheckCSRF enforces Fetch Metadata + Origin/Referer same-origin verification on every
// non-safe HTTP method.
func (m *Manager) CheckCSRF(r *http.Request) error {
	switch r.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return nil
	}

	expectedHost := m.expectedHost(r)
	sawTrustSignal := false

	if sfs := strings.TrimSpace(r.Header.Get("Sec-Fetch-Site")); sfs != "" {
		if !strings.EqualFold(sfs, "same-origin") && !strings.EqualFold(sfs, "none") {
			return ErrCSRFRejected
		}
		sawTrustSignal = true
	}

	if origin := strings.TrimSpace(r.Header.Get("Origin")); origin != "" {
		u, err := url.Parse(origin)
		if err != nil || u.Host == "" || !strings.EqualFold(u.Host, expectedHost) {
			return ErrCSRFRejected
		}
		sawTrustSignal = true
	} else if ref := strings.TrimSpace(r.Header.Get("Referer")); ref != "" {
		u, err := url.Parse(ref)
		if err != nil || u.Host == "" || !strings.EqualFold(u.Host, expectedHost) {
			return ErrCSRFRejected
		}
		sawTrustSignal = true
	}

	if !sawTrustSignal {
		return ErrCSRFRejected
	}
	return nil
}

func (m *Manager) expectedHost(r *http.Request) string {
	if m.trustProxy {
		if xfHost := strings.TrimSpace(r.Header.Get("X-Forwarded-Host")); xfHost != "" {
			if first, _, ok := strings.Cut(xfHost, ","); ok {
				xfHost = strings.TrimSpace(first)
			}
			if xfHost != "" {
				return xfHost
			}
		}
	}
	if r.Host != "" {
		return r.Host
	}
	if m.publicURL != "" {
		if u, err := url.Parse(m.publicURL); err == nil && u.Host != "" {
			return u.Host
		}
	}
	return ""
}

func ContextWithAccount(ctx context.Context, acc store.Account) context.Context {
	return context.WithValue(ctx, ctxKey{}, acc)
}

func AccountFromContext(ctx context.Context) (store.Account, bool) {
	acc, ok := ctx.Value(ctxKey{}).(store.Account)
	return acc, ok
}
