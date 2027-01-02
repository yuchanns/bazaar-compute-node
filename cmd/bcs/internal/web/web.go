package web

import (
	"bytes"
	"encoding/json/v2"
	"errors"
	"fmt"
	"html/template"
	"io/fs"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcs/internal/auth"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcs/internal/config"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcs/internal/starlink"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcs/internal/store"
)

// Handler serves the single-document Bazaar 0.5 web UI, static assets, SSE bus, and Starlink v2 WS edge.
type Handler struct {
	cfg    config.ServerConfig
	store  *store.Store
	auth   *auth.Manager
	hub    *starlink.Hub
	themes *ThemeCatalog
	icons  map[string]template.HTML
	logos  map[string]template.HTML
	tmpls  *template.Template
	mux    *http.ServeMux
}

func NewHandler(cfg config.ServerConfig, st *store.Store, authMgr *auth.Manager, hub *starlink.Hub) (*Handler, error) {
	themes, err := LoadThemes()
	if err != nil {
		return nil, err
	}
	icons, err := loadSVGs(iconsFS)
	if err != nil {
		return nil, err
	}
	logos, err := loadSVGs(logosFS)
	if err != nil {
		return nil, err
	}

	h := &Handler{
		cfg:    cfg,
		store:  st,
		auth:   authMgr,
		hub:    hub,
		themes: themes,
		icons:  icons,
		logos:  logos,
		mux:    http.NewServeMux(),
	}

	funcs := template.FuncMap{
		"t": translate,
		"icon": func(name string) template.HTML {
			return h.icons[name]
		},
		"logo": func(name string) template.HTML {
			key := strings.ToLower(strings.TrimSpace(name))
			if svg, ok := h.logos[key]; ok {
				return svg
			}
			return h.icons["puzzle"]
		},
		"avatarInitial": avatarInitial,
		"lanternClass":  lanternClass,
		"stateLabel":    stateLabel,
		"formatTime":    formatTime,
		"formatBytes":   formatBytes,
		"urlQuery":      url.QueryEscape,
		"containsStr": func(slice []string, item string) bool {
			return slices.Contains(slice, item)
		},
	}

	tmpls, err := template.New("").Funcs(funcs).ParseFS(tmplFS, "*.html")
	if err != nil {
		return nil, fmt.Errorf("parse templates: %w", err)
	}
	h.tmpls = tmpls
	h.registerRoutes()
	return h, nil
}

func loadSVGs(fsys fs.FS) (map[string]template.HTML, error) {
	entries, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return nil, err
	}
	out := make(map[string]template.HTML, len(entries))
	for _, ent := range entries {
		if ent.IsDir() || !strings.HasSuffix(ent.Name(), ".svg") {
			continue
		}
		raw, err := fs.ReadFile(fsys, ent.Name())
		if err != nil {
			return nil, err
		}
		name := strings.TrimSuffix(ent.Name(), ".svg")
		out[name] = template.HTML(raw)
	}
	return out, nil
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Referrer-Policy", "same-origin")
	if !strings.HasPrefix(r.URL.Path, "/starlink/") {
		w.Header().Set("X-Frame-Options", "DENY")
	}
	h.mux.ServeHTTP(w, r)
}

func (h *Handler) registerRoutes() {
	// Public assets, health, auth, and Starlink v2 WebSocket edge.
	staticSrv := http.StripPrefix("/static/", http.FileServerFS(staticFS))
	h.mux.Handle("GET /static/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
		staticSrv.ServeHTTP(w, r)
	}))
	h.mux.HandleFunc("GET /theme.css", h.handleThemeCSS)
	h.mux.HandleFunc("GET /healthz", h.handleHealthz)
	h.mux.HandleFunc("GET /starlink/v2/ws", h.hub.HandleWS)

	h.mux.HandleFunc("GET /login", h.handleLoginPage)
	h.mux.HandleFunc("POST /login", h.withCSRF(h.handleLoginSubmit))
	h.mux.HandleFunc("POST /logout", h.withCSRF(h.handleLogout))

	// Authenticated routes.
	h.mux.HandleFunc("GET /{$}", h.requireAuth(func(w http.ResponseWriter, r *http.Request, _ store.Account) {
		http.Redirect(w, r, "/computers", http.StatusSeeOther)
	}))
	h.mux.HandleFunc("GET /events", h.requireAuth(h.handleSSE))
	h.mux.HandleFunc("POST /preferences/theme", h.withCSRF(h.requireAuth(h.handleToggleTheme)))

	// Computers.
	h.mux.HandleFunc("GET /computers", h.requireAuth(h.handleComputersList))
	h.mux.HandleFunc("GET /computers/table", h.requireAuth(h.handleComputersTable))
	h.mux.HandleFunc("POST /computers", h.withCSRF(h.requireAuth(h.handleComputerEnrol)))
	h.mux.HandleFunc("GET /computers/{id}", h.requireAuth(h.handleComputerDetail))
	h.mux.HandleFunc("POST /computers/{id}/rename", h.withCSRF(h.requireAuth(h.handleComputerRename)))
	h.mux.HandleFunc("POST /computers/{id}/rotate-token", h.withCSRF(h.requireAuth(h.handleComputerRotate)))
	h.mux.HandleFunc("POST /computers/{id}/delete", h.withCSRF(h.requireAuth(h.handleComputerDelete)))
	h.mux.HandleFunc("POST /computers/{id}/share", h.withCSRF(h.requireAuth(h.handleComputerShare)))
	h.mux.HandleFunc("POST /computers/{id}/unshare", h.withCSRF(h.requireAuth(h.handleComputerUnshare)))
	h.mux.HandleFunc("POST /computers/{id}/sync", h.withCSRF(h.requireAuth(h.handleComputerSync)))
	h.mux.HandleFunc("GET /computers/{id}/files", h.requireAuth(h.handleComputerFiles))
	h.mux.HandleFunc("GET /computers/{id}/files/download", h.requireAuth(h.handleComputerFileDownload))

	// Agents.
	h.mux.HandleFunc("GET /agents", h.requireAuth(h.handleAgentsList))
	h.mux.HandleFunc("GET /agents/table", h.requireAuth(h.handleAgentsTable))
	h.mux.HandleFunc("GET /agents/{computer_id}/{agent_id}", h.requireAuth(h.handleAgentDetail))

	// Settings.
	h.mux.HandleFunc("GET /settings", h.requireAuth(func(w http.ResponseWriter, r *http.Request, _ store.Account) {
		http.Redirect(w, r, "/settings/appearance", http.StatusSeeOther)
	}))
	h.mux.HandleFunc("GET /settings/appearance", h.requireAuth(h.handleSettingsAppearance))
	h.mux.HandleFunc("POST /settings/appearance", h.withCSRF(h.requireAuth(h.handleSettingsAppearanceSave)))
	h.mux.HandleFunc("GET /settings/accounts", h.requireAuth(h.handleSettingsAccounts))
	h.mux.HandleFunc("POST /settings/accounts", h.withCSRF(h.requireAuth(h.handleSettingsAccountCreate)))
	h.mux.HandleFunc("POST /settings/accounts/{id}/password", h.withCSRF(h.requireAuth(h.handleSettingsAccountPassword)))
	h.mux.HandleFunc("POST /settings/accounts/{id}/roles", h.withCSRF(h.requireAuth(h.handleSettingsAccountRoles)))
	h.mux.HandleFunc("POST /settings/accounts/{id}/delete", h.withCSRF(h.requireAuth(h.handleSettingsAccountDelete)))
	h.mux.HandleFunc("GET /settings/roles", h.requireAuth(h.handleSettingsRoles))
	h.mux.HandleFunc("POST /settings/roles", h.withCSRF(h.requireAuth(h.handleSettingsRoleCreate)))
	h.mux.HandleFunc("POST /settings/roles/{id}/delete", h.withCSRF(h.requireAuth(h.handleSettingsRoleDelete)))
}

func (h *Handler) withCSRF(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if err := h.auth.CheckCSRF(r); err != nil {
			http.Error(w, "forbidden: csrf check failed", http.StatusForbidden)
			return
		}
		next(w, r)
	}
}

func (h *Handler) requireAuth(next func(http.ResponseWriter, *http.Request, store.Account)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		acc, err := h.auth.ResolveRequest(w, r)
		if err != nil {
			if r.Header.Get("HX-Request") == "true" {
				w.Header().Set("HX-Redirect", "/login")
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			nextURL := r.URL.RequestURI()
			if !strings.HasPrefix(nextURL, "/") || strings.HasPrefix(nextURL, "//") {
				nextURL = "/computers"
			}
			http.Redirect(w, r, "/login?next="+url.QueryEscape(nextURL), http.StatusSeeOther)
			return
		}
		next(w, r, acc)
	}
}

func (h *Handler) handleThemeCSS(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/css; charset=utf-8")
	w.Header().Set("Cache-Control", "public, max-age=3600")
	_, _ = w.Write([]byte(h.themes.CSS))
}

func (h *Handler) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = fmt.Fprintf(w, `{"status":"ok","online_computers":%d}`, h.hub.OnlineCount())
}

func (h *Handler) handleLoginPage(w http.ResponseWriter, r *http.Request) {
	if _, err := h.auth.ResolveRequest(nil, r); err == nil {
		http.Redirect(w, r, "/computers", http.StatusSeeOther)
		return
	}
	h.renderLogin(w, r, "", r.URL.Query().Get("next"), "")
}

func (h *Handler) renderLogin(w http.ResponseWriter, r *http.Request, username, nextPath, errMsg string) {
	lang := resolveLang("", r.Header.Get("Accept-Language"))
	themeName, day, night := h.themes.ResolveDataTheme("", "day", "night")
	data := map[string]any{
		"Lang":       lang,
		"ThemeName":  themeName,
		"DayTheme":   day,
		"NightTheme": night,
		"ThemeMode":  "",
		"Username":   username,
		"Next":       safeRedirectPath(nextPath, "/computers"),
		"Error":      errMsg,
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	if errMsg != "" {
		w.WriteHeader(http.StatusUnauthorized)
	}
	_ = h.tmpls.ExecuteTemplate(w, "login.html", data)
}

func (h *Handler) handleLoginSubmit(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		http.Error(w, "bad form", http.StatusBadRequest)
		return
	}
	username := strings.TrimSpace(r.FormValue("username"))
	password := r.FormValue("password")
	nextPath := safeRedirectPath(r.FormValue("next"), "/computers")

	acc, err := h.auth.Authenticate(r.Context(), username, password)
	if err != nil {
		lang := resolveLang("", r.Header.Get("Accept-Language"))
		h.renderLogin(w, r, username, nextPath, translate(lang, "login.invalid"))
		return
	}
	h.auth.SetSessionCookie(w, r, acc)
	http.Redirect(w, r, nextPath, http.StatusSeeOther)
}

func (h *Handler) handleLogout(w http.ResponseWriter, r *http.Request) {
	h.auth.ClearSessionCookie(w, r)
	http.Redirect(w, r, "/login", http.StatusSeeOther)
}

func (h *Handler) handleToggleTheme(w http.ResponseWriter, r *http.Request, acc store.Account) {
	_ = r.ParseForm()
	mode := r.FormValue("mode")
	if mode != "light" && mode != "dark" && mode != "" {
		mode = ""
	}
	_ = h.store.UpdateAppearance(r.Context(), acc.ID, acc.Language, mode, acc.DayTheme, acc.NightTheme)
	http.Redirect(w, r, safeRedirectPath(r.FormValue("redirect"), "/computers"), http.StatusSeeOther)
}

// handleSSE streams permission-scoped live invalidation events to browser tabs (zero polling).
func (h *Handler) handleSSE(w http.ResponseWriter, r *http.Request, acc store.Account) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(": connected\n\n"))
	flusher.Flush()

	evCh, unsub := h.hub.Bus().Subscribe()
	defer unsub()

	ping := time.NewTicker(25 * time.Second)
	defer ping.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-h.hub.Bus().Done():
			return
		case <-ping.C:
			if cur, err := h.store.GetAccountByID(r.Context(), acc.ID); err != nil || cur.SessionVersion != acc.SessionVersion {
				return
			}
			_, _ = w.Write([]byte(": ping\n\n"))
			flusher.Flush()
		case ev := <-evCh:
			if ev.ComputerID != "" {
				var allowed bool
				var err error
				if ev.Topic == "agents.updated" {
					allowed, err = h.store.CanAccessAgent(r.Context(), acc, ev.ComputerID)
				} else {
					allowed, err = h.store.CanAccessComputer(r.Context(), acc, ev.ComputerID, false)
				}
				if err != nil || !allowed {
					continue
				}
			}
			raw, err := json.Marshal(ev)
			if err != nil {
				continue
			}
			_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.Topic, raw)
			flusher.Flush()
		}
	}
}

func (h *Handler) renderPage(
	w http.ResponseWriter,
	r *http.Request,
	acc store.Account,
	nav, title, bodyTmpl string,
	data map[string]any,
) {
	lang := resolveLang(acc.Language, r.Header.Get("Accept-Language"))
	if data == nil {
		data = make(map[string]any)
	}
	data["Lang"] = lang
	data["Account"] = acc

	var body bytes.Buffer
	if err := h.tmpls.ExecuteTemplate(&body, bodyTmpl, data); err != nil {
		http.Error(w, "render error: "+err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	if isMainViewHTMXTarget(r) {
		_, _ = w.Write(body.Bytes())
		return
	}

	themeName, day, night := h.themes.ResolveDataTheme(acc.Theme, acc.DayTheme, acc.NightTheme)
	visibleOnline := 0
	if comps, err := h.store.ListAccessibleComputers(r.Context(), acc); err == nil {
		for _, c := range comps {
			if c.Status == "online" {
				visibleOnline++
			}
		}
	}
	shellData := map[string]any{
		"Lang":        lang,
		"Title":       title,
		"Nav":         nav,
		"Path":        r.URL.RequestURI(),
		"Account":     acc,
		"ThemeName":   themeName,
		"DayTheme":    day,
		"NightTheme":  night,
		"ThemeMode":   acc.Theme,
		"OnlineCount": visibleOnline,
		"BodyHTML":    template.HTML(body.String()),
	}
	_ = h.tmpls.ExecuteTemplate(w, "shell.html", shellData)
}

func (h *Handler) serverPublicURL(r *http.Request) string {
	if h.cfg.PublicURL != "" {
		return h.cfg.PublicURL
	}
	scheme := "http"
	if r.TLS != nil || (h.cfg.TrustProxy && strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https")) {
		scheme = "https"
	}
	host := r.Host
	if h.cfg.TrustProxy {
		if xf := strings.TrimSpace(r.Header.Get("X-Forwarded-Host")); xf != "" {
			if first, _, ok := strings.Cut(xf, ","); ok {
				host = strings.TrimSpace(first)
			} else {
				host = xf
			}
		}
	}
	if host == "" {
		host = h.cfg.Listen
	}
	return scheme + "://" + host
}

func buildInstallCommand(serverURL, token string) string {
	return fmt.Sprintf(
		"bcn plugin install open-bazaar/plugin-bridge-starlink --pre --approve \\\n  --option server=%s \\\n  --option token=%s",
		serverURL, token,
	)
}

// --- Computers ---

func (h *Handler) handleComputersList(w http.ResponseWriter, r *http.Request, acc store.Account) {
	comps, err := h.store.ListAccessibleComputers(r.Context(), acc)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	canEnrol, _ := h.store.HasPermission(r.Context(), acc, store.PermComputersManage)
	lang := resolveLang(acc.Language, r.Header.Get("Accept-Language"))
	h.renderPage(w, r, acc, "computers", translate(lang, "computers.title"), "computers.html", map[string]any{
		"Computers": comps,
		"CanEnrol":  canEnrol,
	})
}

func (h *Handler) handleComputersTable(w http.ResponseWriter, r *http.Request, acc store.Account) {
	comps, err := h.store.ListAccessibleComputers(r.Context(), acc)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	lang := resolveLang(acc.Language, r.Header.Get("Accept-Language"))
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_ = h.tmpls.ExecuteTemplate(w, "computers_table.html", map[string]any{
		"Lang":      lang,
		"Computers": comps,
	})
}

func (h *Handler) handleComputerEnrol(w http.ResponseWriter, r *http.Request, acc store.Account) {
	if ok, _ := h.store.HasPermission(r.Context(), acc, store.PermComputersManage); !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	if err := r.ParseForm(); err != nil {
		http.Error(w, "bad form", http.StatusBadRequest)
		return
	}
	name := strings.TrimSpace(r.FormValue("name"))
	comp, token, err := h.store.EnrolComputer(r.Context(), name, acc.ID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	comps, _ := h.store.ListAccessibleComputers(r.Context(), acc)
	lang := resolveLang(acc.Language, r.Header.Get("Accept-Language"))
	h.renderPage(w, r, acc, "computers", translate(lang, "computers.title"), "computers.html", map[string]any{
		"Computers":       comps,
		"CanEnrol":        true,
		"NewToken":        token,
		"NewComputerName": comp.Name,
		"InstallCommand":  buildInstallCommand(h.serverPublicURL(r), token),
	})
}

func (h *Handler) renderComputerDetail(w http.ResponseWriter, r *http.Request, acc store.Account, compID, newToken, flash, flashKind string) {
	allowed, err := h.store.CanAccessComputer(r.Context(), acc, compID, false)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if !allowed {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	comp, err := h.store.GetComputer(r.Context(), compID)
	if errors.Is(err, store.ErrNotFound) {
		http.Error(w, "computer not found", http.StatusNotFound)
		return
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	canWrite, _ := h.store.CanAccessComputer(r.Context(), acc, compID, true)
	canManage, _ := h.store.CanManageComputer(r.Context(), acc, compID)
	agents, _ := h.store.ListAccessibleAgents(r.Context(), acc, compID)
	auditEvents, _ := h.store.ListRecentAuditEvents(r.Context(), compID, 30)
	gaps, _ := h.store.ListRecentAuditGaps(r.Context(), compID, 10)
	var shares []store.ResourceShare
	var candidates []store.Account
	if canManage {
		shares, _ = h.store.ListComputerShares(r.Context(), compID)
		allAccs, _ := h.store.ListAccounts(r.Context())
		for _, a := range allAccs {
			if a.ID != comp.OwnerID && !a.IsAdmin() {
				candidates = append(candidates, a)
			}
		}
	}
	defaultBrowse := ""
	for _, a := range agents {
		if a.Workspace != "" {
			defaultBrowse = a.Workspace
			break
		}
	}

	data := map[string]any{
		"Computer":          comp,
		"CanWrite":          canWrite,
		"CanManage":         canManage,
		"Agents":            agents,
		"AuditEvents":       auditEvents,
		"Gaps":              gaps,
		"Shares":            shares,
		"ShareCandidates":   candidates,
		"DefaultBrowsePath": defaultBrowse,
		"Flash":             flash,
		"FlashKind":         flashKind,
	}
	if newToken != "" {
		data["NewToken"] = newToken
		data["InstallCommand"] = buildInstallCommand(h.serverPublicURL(r), newToken)
	}
	h.renderPage(w, r, acc, "computers", comp.Name, "computer_detail.html", data)
}

func (h *Handler) handleComputerDetail(w http.ResponseWriter, r *http.Request, acc store.Account) {
	h.renderComputerDetail(w, r, acc, r.PathValue("id"), "", "", "")
}

func (h *Handler) handleComputerRename(w http.ResponseWriter, r *http.Request, acc store.Account) {
	id := r.PathValue("id")
	if ok, _ := h.store.CanAccessComputer(r.Context(), acc, id, true); !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	_ = r.ParseForm()
	if err := h.store.RenameComputer(r.Context(), id, r.FormValue("name")); err != nil {
		h.renderComputerDetail(w, r, acc, id, "", err.Error(), "err")
		return
	}
	http.Redirect(w, r, "/computers/"+id, http.StatusSeeOther)
}

func (h *Handler) handleComputerRotate(w http.ResponseWriter, r *http.Request, acc store.Account) {
	id := r.PathValue("id")
	if ok, _ := h.store.CanManageComputer(r.Context(), acc, id); !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	token, err := h.store.RotateComputerToken(r.Context(), id)
	if err != nil {
		h.renderComputerDetail(w, r, acc, id, "", err.Error(), "err")
		return
	}
	h.hub.KickComputer(id, 4001, "token rotated")
	h.renderComputerDetail(w, r, acc, id, token, "", "")
}

func (h *Handler) handleComputerDelete(w http.ResponseWriter, r *http.Request, acc store.Account) {
	id := r.PathValue("id")
	if ok, _ := h.store.CanManageComputer(r.Context(), acc, id); !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	if err := h.store.DeleteComputer(r.Context(), id); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	h.hub.RemoveComputer(id)
	http.Redirect(w, r, "/computers", http.StatusSeeOther)
}

func (h *Handler) handleComputerShare(w http.ResponseWriter, r *http.Request, acc store.Account) {
	id := r.PathValue("id")
	if ok, _ := h.store.CanManageComputer(r.Context(), acc, id); !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	_ = r.ParseForm()
	if err := h.store.ShareComputer(r.Context(), id, r.FormValue("account_id"), r.FormValue("role")); err != nil {
		h.renderComputerDetail(w, r, acc, id, "", err.Error(), "err")
		return
	}
	http.Redirect(w, r, "/computers/"+id, http.StatusSeeOther)
}

func (h *Handler) handleComputerUnshare(w http.ResponseWriter, r *http.Request, acc store.Account) {
	id := r.PathValue("id")
	if ok, _ := h.store.CanManageComputer(r.Context(), acc, id); !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	_ = r.ParseForm()
	_ = h.store.UnshareComputer(r.Context(), id, r.FormValue("account_id"))
	http.Redirect(w, r, "/computers/"+id, http.StatusSeeOther)
}

func (h *Handler) handleComputerSync(w http.ResponseWriter, r *http.Request, acc store.Account) {
	id := r.PathValue("id")
	if ok, _ := h.store.CanAccessComputer(r.Context(), acc, id, true); !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	h.hub.TriggerSync(id)
	http.Redirect(w, r, "/computers/"+id, http.StatusSeeOther)
}

type fileEntry struct {
	Name      string `json:"name"`
	Dir       bool   `json:"dir"`
	Size      int64  `json:"size"`
	ModTimeMs int64  `json:"mod_time_ms"`
	FullPath  string `json:"-"`
}

func (h *Handler) handleComputerFiles(w http.ResponseWriter, r *http.Request, acc store.Account) {
	id := r.PathValue("id")
	if ok, _ := h.store.CanAccessComputer(r.Context(), acc, id, false); !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	comp, err := h.store.GetComputer(r.Context(), id)
	if err != nil {
		http.Error(w, "computer not found", http.StatusNotFound)
		return
	}
	reqPath := strings.TrimSpace(r.URL.Query().Get("path"))
	if reqPath == "" {
		agents, _ := h.store.ListAccessibleAgents(r.Context(), acc, id)
		for _, a := range agents {
			if a.Workspace != "" {
				reqPath = a.Workspace
				break
			}
		}
	}

	lang := resolveLang(acc.Language, r.Header.Get("Accept-Language"))
	var entries []fileEntry
	errMsg := ""
	if reqPath == "" {
		errMsg = "no workspace path specified"
	} else if hasPathTraversal(reqPath) {
		errMsg = "invalid path"
	} else {
		raw, rpcErr := h.hub.CallRPC(r.Context(), id, "starlink-file", "list", []any{reqPath}, nil, 15*time.Second)
		if rpcErr != nil {
			if errors.Is(rpcErr, starlink.ErrOffline) {
				errMsg = translate(lang, "files.offline")
			} else {
				errMsg = rpcErr.Error()
			}
		} else {
			var rawList []map[string]any
			if decErr := starlink.UnwrapRPCResult(raw, &rawList); decErr != nil {
				errMsg = decErr.Error()
			} else {
				for _, item := range rawList {
					name, _ := item["name"].(string)
					if name == "" {
						continue
					}
					dir, _ := item["dir"].(bool)
					size := int64(asFloat(item["size"]))
					modMs := int64(asFloat(item["mod_time_ms"]))
					if modMs == 0 {
						if mt := int64(asFloat(item["mod_time"])); mt > 0 {
							if mt < 1e12 {
								modMs = mt * 1000
							} else {
								modMs = mt
							}
						}
					}
					entries = append(entries, fileEntry{
						Name:      name,
						Dir:       dir,
						Size:      size,
						ModTimeMs: modMs,
						FullPath:  joinRemotePath(reqPath, name),
					})
				}
				slices.SortFunc(entries, func(a, b fileEntry) int {
					if a.Dir != b.Dir {
						if a.Dir {
							return -1
						}
						return 1
					}
					return strings.Compare(a.Name, b.Name)
				})
			}
		}
	}

	h.renderPage(w, r, acc, "computers", translate(lang, "files.title"), "files.html", map[string]any{
		"Computer":    comp,
		"CurrentPath": reqPath,
		"ParentPath":  parentRemotePath(reqPath),
		"Entries":     entries,
		"Error":       errMsg,
	})
}

func (h *Handler) handleComputerFileDownload(w http.ResponseWriter, r *http.Request, acc store.Account) {
	id := r.PathValue("id")
	if ok, _ := h.store.CanAccessComputer(r.Context(), acc, id, false); !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	reqPath := strings.TrimSpace(r.URL.Query().Get("path"))
	if reqPath == "" || hasPathTraversal(reqPath) {
		http.Error(w, "invalid path", http.StatusBadRequest)
		return
	}
	stream, err := h.hub.StreamFile(r.Context(), id, reqPath, 8<<20)
	if err != nil {
		if errors.Is(err, starlink.ErrOffline) {
			http.Error(w, "computer offline", http.StatusServiceUnavailable)
			return
		}
		var rerr *starlink.RemoteError
		if errors.As(err, &rerr) {
			switch rerr.Type {
			case "FileNotFoundError":
				http.Error(w, rerr.Message, http.StatusNotFound)
				return
			case "PermissionError":
				http.Error(w, rerr.Message, http.StatusForbidden)
				return
			case "ResultTooLarge":
				http.Error(w, rerr.Message, http.StatusRequestEntityTooLarge)
				return
			}
		}
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}

	base := sanitizeFilename(remoteBaseName(reqPath))
	w.Header().Set("Content-Type", stream.ContentType)
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename=%q`, base))
	if stream.TotalBytes > 0 {
		w.Header().Set("Content-Length", fmt.Sprintf("%d", stream.TotalBytes))
	}
	w.WriteHeader(http.StatusOK)
	_, _ = starlink.CopyStream(r.Context(), w, stream)
}

// --- Agents ---

func (h *Handler) filteredAgents(r *http.Request, acc store.Account) ([]store.Agent, string, string, string, error) {
	q := strings.TrimSpace(r.URL.Query().Get("q"))
	stateFilter := strings.TrimSpace(r.URL.Query().Get("state"))
	compFilter := strings.TrimSpace(r.URL.Query().Get("computer"))

	agents, err := h.store.ListAccessibleAgents(r.Context(), acc, compFilter)
	if err != nil {
		return nil, q, stateFilter, compFilter, err
	}
	if q == "" && stateFilter == "" {
		return agents, q, stateFilter, compFilter, nil
	}
	lq := strings.ToLower(q)
	out := make([]store.Agent, 0, len(agents))
	for _, a := range agents {
		if stateFilter != "" && a.State != stateFilter {
			continue
		}
		if lq != "" {
			if !strings.Contains(strings.ToLower(a.Name), lq) &&
				!strings.Contains(strings.ToLower(a.AgentID), lq) &&
				!strings.Contains(strings.ToLower(a.ComputerName), lq) {
				continue
			}
		}
		out = append(out, a)
	}
	return out, q, stateFilter, compFilter, nil
}

func (h *Handler) handleAgentsList(w http.ResponseWriter, r *http.Request, acc store.Account) {
	agents, q, stFilter, cFilter, err := h.filteredAgents(r, acc)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	comps, _ := h.store.ListAccessibleComputers(r.Context(), acc)
	lang := resolveLang(acc.Language, r.Header.Get("Accept-Language"))
	h.renderPage(w, r, acc, "agents", translate(lang, "agents.title"), "agents.html", map[string]any{
		"Agents":         agents,
		"Computers":      comps,
		"Query":          q,
		"StateFilter":    stFilter,
		"ComputerFilter": cFilter,
	})
}

func (h *Handler) handleAgentsTable(w http.ResponseWriter, r *http.Request, acc store.Account) {
	agents, _, _, _, err := h.filteredAgents(r, acc)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	lang := resolveLang(acc.Language, r.Header.Get("Accept-Language"))
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_ = h.tmpls.ExecuteTemplate(w, "agents_table.html", map[string]any{
		"Lang":   lang,
		"Agents": agents,
	})
}

func (h *Handler) handleAgentDetail(w http.ResponseWriter, r *http.Request, acc store.Account) {
	cid := r.PathValue("computer_id")
	aid := r.PathValue("agent_id")
	if ok, _ := h.store.CanAccessAgent(r.Context(), acc, cid); !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	ag, err := h.store.GetAgent(r.Context(), cid, aid)
	if errors.Is(err, store.ErrNotFound) {
		http.Error(w, "agent not found", http.StatusNotFound)
		return
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	pretty := ag.MetaJSON
	var raw any
	if err := json.Unmarshal([]byte(ag.MetaJSON), &raw); err == nil {
		if formatted, err := json.Marshal(raw); err == nil {
			pretty = string(formatted)
		}
	}
	h.renderPage(w, r, acc, "agents", ag.Name, "agent_detail.html", map[string]any{
		"Agent":      ag,
		"PrettyMeta": pretty,
	})
}

// --- Settings ---

func (h *Handler) canManageAccess(r *http.Request, acc store.Account) bool {
	ok, _ := h.store.HasPermission(r.Context(), acc, store.PermAccessManage)
	return ok
}

func (h *Handler) handleSettingsAppearance(w http.ResponseWriter, r *http.Request, acc store.Account) {
	lang := resolveLang(acc.Language, r.Header.Get("Accept-Language"))
	_, day, night := h.themes.ResolveDataTheme(acc.Theme, acc.DayTheme, acc.NightTheme)
	flash := ""
	if r.URL.Query().Get("saved") == "1" {
		flash = translate(lang, "settings.saved")
	}
	h.renderPage(w, r, acc, "settings", translate(lang, "settings.appearance"), "settings.html", map[string]any{
		"Section":         "appearance",
		"CanManageAccess": h.canManageAccess(r, acc),
		"DayTheme":        day,
		"NightTheme":      night,
		"Flash":           flash,
		"FlashKind":       "ok",
	})
}

func (h *Handler) handleSettingsAppearanceSave(w http.ResponseWriter, r *http.Request, acc store.Account) {
	_ = r.ParseForm()
	lang := r.FormValue("language")
	if lang != "en" && lang != "zh-CN" {
		lang = "en"
	}
	mode := r.FormValue("theme")
	if mode != "" && mode != "light" && mode != "dark" {
		mode = ""
	}
	day := r.FormValue("day_theme")
	night := r.FormValue("night_theme")
	_ = h.store.UpdateAppearance(r.Context(), acc.ID, lang, mode, day, night)
	http.Redirect(w, r, "/settings/appearance?saved=1", http.StatusSeeOther)
}

func (h *Handler) handleSettingsAccounts(w http.ResponseWriter, r *http.Request, acc store.Account) {
	if !h.canManageAccess(r, acc) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	accounts, _ := h.store.ListAccounts(r.Context())
	roles, _ := h.store.ListRoles(r.Context())
	roleMap, _ := h.store.AccountRoleMap(r.Context())
	lang := resolveLang(acc.Language, r.Header.Get("Accept-Language"))
	h.renderPage(w, r, acc, "settings", translate(lang, "settings.accounts"), "settings.html", map[string]any{
		"Section":         "accounts",
		"CanManageAccess": true,
		"Accounts":        accounts,
		"Roles":           roles,
		"AccountRoles":    roleMap,
	})
}

func (h *Handler) handleSettingsAccountCreate(w http.ResponseWriter, r *http.Request, acc store.Account) {
	if !h.canManageAccess(r, acc) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	_ = r.ParseForm()
	name := strings.TrimSpace(r.FormValue("name"))
	display := strings.TrimSpace(r.FormValue("display_name"))
	pw := r.FormValue("password")
	if len(pw) < 8 {
		http.Error(w, "password must be at least 8 characters", http.StatusBadRequest)
		return
	}
	hash, err := auth.HashPassword(pw)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if _, err := h.store.CreateAccount(r.Context(), name, display, store.AuthTypeLocal, hash); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	http.Redirect(w, r, "/settings/accounts", http.StatusSeeOther)
}

func (h *Handler) handleSettingsAccountPassword(w http.ResponseWriter, r *http.Request, acc store.Account) {
	targetID := r.PathValue("id")
	if targetID != acc.ID && !h.canManageAccess(r, acc) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	_ = r.ParseForm()
	pw := r.FormValue("password")
	if len(pw) < 8 {
		http.Error(w, "password must be at least 8 characters", http.StatusBadRequest)
		return
	}
	hash, err := auth.HashPassword(pw)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if err := h.store.UpdatePassword(r.Context(), targetID, hash); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if targetID == acc.ID {
		// Re-issue cookie with bumped session_version so the user stays signed in on this browser
		// while all other sessions are immediately invalidated.
		if updated, err := h.store.GetAccountByID(r.Context(), acc.ID); err == nil {
			h.auth.SetSessionCookie(w, r, updated)
		}
		http.Redirect(w, r, "/settings/appearance?saved=1", http.StatusSeeOther)
		return
	}
	http.Redirect(w, r, "/settings/accounts", http.StatusSeeOther)
}

func (h *Handler) handleSettingsAccountRoles(w http.ResponseWriter, r *http.Request, acc store.Account) {
	if !h.canManageAccess(r, acc) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	_ = r.ParseForm()
	if err := h.store.SetAccountRoles(r.Context(), r.PathValue("id"), r.Form["role_ids"]); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	http.Redirect(w, r, "/settings/accounts", http.StatusSeeOther)
}

func (h *Handler) handleSettingsAccountDelete(w http.ResponseWriter, r *http.Request, acc store.Account) {
	if !h.canManageAccess(r, acc) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	ownedComputers, err := h.store.DeleteAccount(r.Context(), r.PathValue("id"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	for _, cid := range ownedComputers {
		h.hub.RemoveComputer(cid)
	}
	http.Redirect(w, r, "/settings/accounts", http.StatusSeeOther)
}

func (h *Handler) handleSettingsRoles(w http.ResponseWriter, r *http.Request, acc store.Account) {
	if !h.canManageAccess(r, acc) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	roles, _ := h.store.ListRoles(r.Context())
	lang := resolveLang(acc.Language, r.Header.Get("Accept-Language"))
	h.renderPage(w, r, acc, "settings", translate(lang, "settings.roles"), "settings.html", map[string]any{
		"Section":         "roles",
		"CanManageAccess": true,
		"Roles":           roles,
		"AllPermissions":  store.AllPermissions,
	})
}

func (h *Handler) handleSettingsRoleCreate(w http.ResponseWriter, r *http.Request, acc store.Account) {
	if !h.canManageAccess(r, acc) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	_ = r.ParseForm()
	if _, err := h.store.SaveRole(r.Context(), "", r.FormValue("name"), r.FormValue("description"), r.Form["permissions"]); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	http.Redirect(w, r, "/settings/roles", http.StatusSeeOther)
}

func (h *Handler) handleSettingsRoleDelete(w http.ResponseWriter, r *http.Request, acc store.Account) {
	if !h.canManageAccess(r, acc) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	_ = h.store.DeleteRole(r.Context(), r.PathValue("id"))
	http.Redirect(w, r, "/settings/roles", http.StatusSeeOther)
}

// --- Helpers ---

// isMainViewHTMXTarget matches both HTMX 4's tag#id format ("main#main-view") and bare IDs ("main-view").
func isMainViewHTMXTarget(r *http.Request) bool {
	if r.Header.Get("HX-Request") != "true" {
		return false
	}
	target := strings.TrimSpace(r.Header.Get("HX-Target"))
	return target == "main-view" || target == "main#main-view" || strings.HasSuffix(target, "#main-view")
}

func safeRedirectPath(raw, fallback string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" || !strings.HasPrefix(raw, "/") || strings.HasPrefix(raw, "//") {
		return fallback
	}
	return raw
}

func avatarInitial(name string) string {
	name = strings.TrimSpace(name)
	if name == "" {
		return "?"
	}
	r, _ := utf8.DecodeRuneInString(name)
	return strings.ToUpper(string(r))
}

func lanternClass(state string) string {
	switch state {
	case "working":
		return "work"
	case "idle", "running":
		return "on"
	case "failed":
		return "fail"
	default:
		return "off"
	}
}

func stateLabel(lang, state string) string {
	switch state {
	case "working":
		return translate(lang, "state.working")
	case "idle", "running":
		return translate(lang, "state.idle")
	case "failed":
		return translate(lang, "state.failed")
	default:
		return translate(lang, "state.stopped")
	}
}

func formatTime(lang string, ms int64) string {
	if ms <= 0 {
		return translate(lang, "common.never")
	}
	return time.UnixMilli(ms).UTC().Format("2006-01-02 15:04:05Z")
}

func formatBytes(n int64) string {
	switch {
	case n < 1024:
		return fmt.Sprintf("%d B", n)
	case n < 1024*1024:
		return fmt.Sprintf("%.1f KiB", float64(n)/1024)
	default:
		return fmt.Sprintf("%.1f MiB", float64(n)/(1024*1024))
	}
}

func asFloat(v any) float64 {
	switch x := v.(type) {
	case float64:
		return x
	case int64:
		return float64(x)
	case int:
		return float64(x)
	default:
		return 0
	}
}

func hasPathTraversal(p string) bool {
	if strings.ContainsRune(p, 0) {
		return true
	}
	for _, seg := range strings.FieldsFunc(p, func(r rune) bool { return r == '/' || r == '\\' }) {
		if seg == ".." {
			return true
		}
	}
	return false
}

func joinRemotePath(base, name string) string {
	if strings.Contains(base, `\`) && !strings.Contains(base, "/") {
		return strings.TrimRight(base, `\`) + `\` + name
	}
	return strings.TrimRight(base, "/") + "/" + name
}

func parentRemotePath(p string) string {
	if p == "" || p == "/" {
		return ""
	}
	if strings.Contains(p, `\`) && !strings.Contains(p, "/") {
		trimmed := strings.TrimRight(p, `\`)
		idx := strings.LastIndex(trimmed, `\`)
		if idx <= 0 {
			return ""
		}
		return trimmed[:idx]
	}
	parent := path.Dir(strings.TrimRight(p, "/"))
	if parent == "." || parent == p {
		return ""
	}
	return parent
}

func remoteBaseName(p string) string {
	p = strings.TrimRight(p, `/\`)
	idx := strings.LastIndexAny(p, `/\`)
	if idx < 0 {
		return p
	}
	return p[idx+1:]
}

func sanitizeFilename(name string) string {
	name = strings.Map(func(r rune) rune {
		if r < 32 || r == '"' || r == '\\' || r == '/' {
			return '_'
		}
		return r
	}, strings.TrimSpace(name))
	if name == "" {
		return "download"
	}
	return name
}
