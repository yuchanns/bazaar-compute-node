package auth

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcs/internal/config"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcs/internal/store"
)

func openAuthFixture(t *testing.T) (*store.Store, *Manager, *time.Time) {
	t.Helper()
	dir := t.TempDir()
	box, err := config.OpenSecretBox(dir)
	if err != nil {
		t.Fatalf("OpenSecretBox: %v", err)
	}
	st, err := store.Open(context.Background(), "sqlite", filepath.Join(dir, "bcs.sqlite3"), box)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	now := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	mgr := NewManager(st, box, config.ServerConfig{SessionTTLDays: 7})
	mgr.now = func() time.Time { return now }
	return st, mgr, &now
}

func TestEnsureAdminAuthSlidingAndRevocation(t *testing.T) {
	ctx := context.Background()
	_, mgr, now := openAuthFixture(t)

	admin, pass, created, err := mgr.EnsureAdmin(ctx)
	if err != nil || !created || pass == "" || !admin.IsAdmin() {
		t.Fatalf("EnsureAdmin initial: acc=%+v created=%v err=%v", admin, created, err)
	}
	// Idempotent second call.
	_, pass2, created2, err := mgr.EnsureAdmin(ctx)
	if err != nil || created2 || pass2 != "" {
		t.Fatalf("EnsureAdmin repeat should not recreate: created=%v err=%v", created2, err)
	}

	if _, err := mgr.Authenticate(ctx, "admin", "wrong"); err != ErrInvalidCredentials {
		t.Fatalf("wrong password err = %v", err)
	}
	if _, err := mgr.Authenticate(ctx, "nobody", "wrong"); err != ErrInvalidCredentials {
		t.Fatalf("unknown user err = %v", err)
	}
	authed, err := mgr.Authenticate(ctx, "admin", pass)
	if err != nil || authed.ID != admin.ID {
		t.Fatalf("valid login failed: %v", err)
	}

	// Issue cookie and validate resolution.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "http://bcs.local/login", nil)
	mgr.SetSessionCookie(rec, req, authed)
	cookies := rec.Result().Cookies()
	if len(cookies) != 1 || !cookies[0].HttpOnly || cookies[0].SameSite != http.SameSiteLaxMode {
		t.Fatalf("unexpected session cookie: %+v", cookies)
	}

	// Advance 4 days (> half of 7-day TTL) -> should slide cookie forward.
	*now = now.Add(4 * 24 * time.Hour)
	req2 := httptest.NewRequest(http.MethodGet, "http://bcs.local/computers", nil)
	req2.AddCookie(cookies[0])
	rec2 := httptest.NewRecorder()
	resolved, err := mgr.ResolveRequest(rec2, req2)
	if err != nil || resolved.ID != admin.ID {
		t.Fatalf("ResolveRequest after 4d: %v", err)
	}
	renewed := rec2.Result().Cookies()
	if len(renewed) != 1 || !renewed[0].Expires.After(cookies[0].Expires) {
		t.Fatalf("expected sliding cookie renewal, got %+v", renewed)
	}

	// Reset password -> bumps session_version -> both old and renewed cookies immediately invalid!
	newPass, err := mgr.ResetPassword(ctx, "admin", "new-secret-pass-42")
	if err != nil || newPass != "new-secret-pass-42" {
		t.Fatalf("ResetPassword: %v", err)
	}
	req3 := httptest.NewRequest(http.MethodGet, "http://bcs.local/computers", nil)
	req3.AddCookie(renewed[0])
	if _, err := mgr.ResolveRequest(httptest.NewRecorder(), req3); err != ErrUnauthenticated {
		t.Fatalf("revoked session should fail with ErrUnauthenticated, got %v", err)
	}

	// Old password fails, new password succeeds.
	if _, err := mgr.Authenticate(ctx, "admin", pass); err != ErrInvalidCredentials {
		t.Fatalf("old password should fail")
	}
	if _, err := mgr.Authenticate(ctx, "admin", "new-secret-pass-42"); err != nil {
		t.Fatalf("new password should succeed: %v", err)
	}
}

func TestCSRFProtection(t *testing.T) {
	_, mgr, _ := openAuthFixture(t)

	// GET allowed without headers.
	if err := mgr.CheckCSRF(httptest.NewRequest(http.MethodGet, "http://bcs.local/computers", nil)); err != nil {
		t.Fatalf("GET should pass CSRF: %v", err)
	}

	// POST with no Fetch Metadata / Origin / Referer -> rejected.
	if err := mgr.CheckCSRF(httptest.NewRequest(http.MethodPost, "http://bcs.local/computers", nil)); err != ErrCSRFRejected {
		t.Fatalf("bare POST should fail CSRF, got %v", err)
	}

	// Cross-site Sec-Fetch-Site -> rejected even if Origin omitted.
	reqCross := httptest.NewRequest(http.MethodPost, "http://bcs.local/computers", nil)
	reqCross.Header.Set("Sec-Fetch-Site", "cross-site")
	if err := mgr.CheckCSRF(reqCross); err != ErrCSRFRejected {
		t.Fatalf("cross-site POST should fail CSRF, got %v", err)
	}

	// Mismatched Origin -> rejected.
	reqBadOrigin := httptest.NewRequest(http.MethodPost, "http://bcs.local/computers", nil)
	reqBadOrigin.Header.Set("Origin", "https://evil.example")
	if err := mgr.CheckCSRF(reqBadOrigin); err != ErrCSRFRejected {
		t.Fatalf("bad Origin POST should fail CSRF, got %v", err)
	}

	// Matching same-origin Sec-Fetch-Site + Origin -> allowed.
	reqOK := httptest.NewRequest(http.MethodPost, "http://bcs.local/computers", nil)
	reqOK.Header.Set("Sec-Fetch-Site", "same-origin")
	reqOK.Header.Set("Origin", "http://bcs.local")
	if err := mgr.CheckCSRF(reqOK); err != nil {
		t.Fatalf("same-origin POST should pass CSRF: %v", err)
	}
}
