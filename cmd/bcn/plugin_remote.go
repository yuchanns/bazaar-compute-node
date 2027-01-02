package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"strings"

	bcn "github.com/yuchanns/bazaar-compute-node"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/plugins"
)

// maxRemoteArchiveBytes bounds decoded archive_base64 uploads to 32 MiB (~42.7 MiB base64)
// so JSON-RPC requests fit cleanly inside the 64 MiB IPC line limit (internal/ipc) while
// capping base64 decode allocations. Disk/HTTP installs stream directly via Store.Stage.
const maxRemoteArchiveBytes = 32 << 20

type remotePendingInfo struct {
	Version              string              `json:"version"`
	SHA256               string              `json:"sha256"`
	Permissions          plugins.Permissions `json:"permissions"`
	PermissionsHash      string              `json:"permissions_hash"`
	AddedPermissionLines []string            `json:"added_permission_lines"`
}

type remotePluginItem struct {
	Name                    string                    `json:"name"`
	Version                 string                    `json:"version"`
	Kind                    bcn.Kind                  `json:"kind"`
	Source                  string                    `json:"source"`
	Registry                string                    `json:"registry,omitempty"`
	SHA256                  string                    `json:"sha256"`
	Description             string                    `json:"description,omitempty"`
	ApprovedPermissions     plugins.Permissions       `json:"approved_permissions"`
	ApprovedPermissionsHash string                    `json:"approved_permissions_hash"`
	ApprovedPermissionLines []string                  `json:"approved_permission_lines"`
	Pending                 *remotePendingInfo        `json:"pending,omitempty"`
	Options                 map[string]plugins.Option `json:"options,omitempty"`
}

type remoteInspectResult struct {
	Name                 string                    `json:"name"`
	Version              string                    `json:"version"`
	Kind                 bcn.Kind                  `json:"kind"`
	Source               string                    `json:"source"`
	Registry             string                    `json:"registry,omitempty"`
	SHA256               string                    `json:"sha256"`
	Description          string                    `json:"description,omitempty"`
	Permissions          plugins.Permissions       `json:"permissions"`
	PermissionsHash      string                    `json:"permissions_hash"`
	PermissionLines      []string                  `json:"permission_lines"`
	AddedPermissionLines []string                  `json:"added_permission_lines"`
	AlreadyInstalled     bool                      `json:"already_installed"`
	CurrentVersion       string                    `json:"current_version,omitempty"`
	NeedsApproval        bool                      `json:"needs_approval"`
	SourceConflict       string                    `json:"source_conflict,omitempty"`
	Options              map[string]plugins.Option `json:"options,omitempty"`
}

type remoteInstallResult struct {
	Name                 string   `json:"name"`
	Version              string   `json:"version"`
	Kind                 bcn.Kind `json:"kind"`
	Source               string   `json:"source"`
	Registry             string   `json:"registry,omitempty"`
	SHA256               string   `json:"sha256"`
	Pending              bool     `json:"pending"`
	PendingVersion       string   `json:"pending_version,omitempty"`
	PermissionsHash      string   `json:"permissions_hash"`
	AddedPermissionLines []string `json:"added_permission_lines,omitempty"`
}

func (n *node) loadRegistries(ctx context.Context) ([]plugins.RegistryConfig, error) {
	cfg, _, err := n.load(ctx)
	if err != nil {
		return nil, err
	}
	return plugins.ParseRegistries(cfg.Section("plugin_registries"))
}

func (n *node) resolveLang(ctx context.Context, lang string) (string, error) {
	if lang != "" {
		return lang, nil
	}
	cfg, _, err := n.load(ctx)
	if err != nil {
		return "", err
	}
	return cfg.Lang, nil
}

func (n *node) stageFromSpec(ctx context.Context, spec map[string]any) (*plugins.Package, plugins.Origin, error) {
	store := n.plugins()
	if b64, _ := spec["archive_base64"].(string); b64 != "" {
		// Reject oversized base64 payload before decoding.
		if len(b64) > base64.StdEncoding.EncodedLen(maxRemoteArchiveBytes)+4 {
			return nil, plugins.Origin{}, &bcn.RemoteError{Type: "ValueError", Message: "archive_base64 exceeds 32 MiB limit"}
		}
		raw, err := base64.StdEncoding.DecodeString(b64)
		if err != nil {
			return nil, plugins.Origin{}, &bcn.RemoteError{Type: "ValueError", Message: fmt.Sprintf("invalid archive_base64: %v", err)}
		}
		if len(raw) > maxRemoteArchiveBytes {
			return nil, plugins.Origin{}, &bcn.RemoteError{Type: "ValueError", Message: "archive exceeds 32 MiB limit"}
		}
		pkg, err := store.Stage(bytes.NewReader(raw))
		if err != nil {
			return nil, plugins.Origin{}, err
		}
		source, _ := spec["source"].(string)
		source = strings.TrimSpace(source)
		if source == "" {
			source = "remote"
		}
		return pkg, plugins.Origin{Source: source, Archive: true}, nil
	}

	repo, _ := spec["repo"].(string)
	repo = strings.TrimSpace(repo)
	if repo == "" {
		return nil, plugins.Origin{}, &bcn.RemoteError{Type: "ValueError", Message: "spec requires either repo or archive_base64"}
	}
	registryName, _ := spec["registry"].(string)
	ver, _ := spec["version"].(string)
	pre, _ := spec["pre"].(bool)

	registries, err := n.loadRegistries(ctx)
	if err != nil {
		return nil, plugins.Origin{}, err
	}
	target, err := plugins.ResolveTarget(repo, strings.TrimSpace(registryName), registries)
	if err != nil {
		return nil, plugins.Origin{}, &bcn.RemoteError{Type: "ValueError", Message: err.Error()}
	}
	pkg, source, reg, err := plugins.FetchTarget(ctx, target, strings.TrimSpace(ver), pre, store, plugins.GitHub{})
	if err != nil {
		return nil, plugins.Origin{}, err
	}
	prefix, err := target.Prefix()
	if err != nil {
		store.Discard(pkg)
		return nil, plugins.Origin{}, err
	}
	return pkg, plugins.Origin{Source: source, Registry: reg, RegistryPrefix: prefix}, nil
}

func parseSpecArg(r bcn.Request, method string) (map[string]any, error) {
	if len(r.Args) == 1 && len(r.Kwargs) == 0 {
		m, ok := r.Args[0].(map[string]any)
		if !ok {
			return nil, &bcn.RemoteError{Type: "TypeError", Message: fmt.Sprintf("plugins.%s spec must be an object", method)}
		}
		return m, nil
	}
	if len(r.Args) == 0 && len(r.Kwargs) > 0 {
		return r.Kwargs, nil
	}
	return nil, &bcn.RemoteError{Type: "TypeError", Message: fmt.Sprintf("plugins.%s takes one spec object", method)}
}

func (n *node) parseOptLang(ctx context.Context, r bcn.Request, method string) (string, error) {
	if len(r.Args) > 1 || len(r.Kwargs) > 0 {
		return "", &bcn.RemoteError{Type: "TypeError", Message: fmt.Sprintf("plugins.%s takes at most one argument: lang", method)}
	}
	var lang string
	if len(r.Args) == 1 && r.Args[0] != nil {
		s, ok := r.Args[0].(string)
		if !ok {
			return "", &bcn.RemoteError{Type: "TypeError", Message: fmt.Sprintf("plugins.%s lang must be a string", method)}
		}
		lang = s
	}
	return n.resolveLang(ctx, lang)
}

func (n *node) makePluginsRemote(nodeRef **bcn.Node) bcn.Remote {
	applyInstalled := func(ctx context.Context) error {
		if nodeRef == nil || *nodeRef == nil {
			return errors.New("node is not running")
		}
		installed, err := n.plugins().Plugins()
		if err != nil {
			return err
		}
		return (*nodeRef).Apply(ctx, installed...)
	}
	return func(ctx context.Context, r bcn.Request) (any, error) {
		switch r.Method {
		case "apply":
			return nil, applyInstalled(ctx)

		case "providers":
			lang, err := n.parseOptLang(ctx, r, "providers")
			if err != nil {
				return nil, err
			}
			return n.plugins().Providers(lang)

		case "list":
			lang, err := n.parseOptLang(ctx, r, "list")
			if err != nil {
				return nil, err
			}
			installed, err := n.plugins().List()
			if err != nil {
				return nil, err
			}
			items := make([]remotePluginItem, 0, len(installed))
			for _, p := range installed {
				m, err := p.Package.Localized(lang)
				if err != nil {
					m = p.Package.Manifest
				}
				lines := p.Approved.Lines()
				if lines == nil {
					lines = []string{}
				}
				item := remotePluginItem{
					Name:                    p.Name,
					Version:                 p.Version,
					Kind:                    p.Kind,
					Source:                  p.Source,
					Registry:                p.Registry,
					SHA256:                  p.SHA256,
					Description:             m.Description,
					ApprovedPermissions:     p.Approved,
					ApprovedPermissionsHash: p.Approved.Hash(),
					ApprovedPermissionLines: lines,
					Options:                 m.Options,
				}
				if p.Pending != nil {
					added := p.Approved.Added(p.Pending.Permissions).Lines()
					if added == nil {
						added = []string{}
					}
					item.Pending = &remotePendingInfo{
						Version:              p.Pending.Version,
						SHA256:               p.Pending.SHA256,
						Permissions:          p.Pending.Permissions,
						PermissionsHash:      p.Pending.Permissions.Hash(),
						AddedPermissionLines: added,
					}
				}
				items = append(items, item)
			}
			return items, nil

		case "inspect":
			spec, err := parseSpecArg(r, "inspect")
			if err != nil {
				return nil, err
			}
			lang, _ := spec["lang"].(string)
			lang, err = n.resolveLang(ctx, lang)
			if err != nil {
				return nil, err
			}
			pkg, origin, err := n.stageFromSpec(ctx, spec)
			if err != nil {
				return nil, err
			}
			store := n.plugins()
			defer store.Discard(pkg)

			m, err := pkg.Localized(lang)
			if err != nil {
				m = pkg.Manifest
			}
			allLines := m.Permissions.Lines()
			if allLines == nil {
				allLines = []string{}
			}
			addedLines := allLines
			alreadyInstalled := false
			currentVersion := ""
			sourceConflict := ""
			if cur, gerr := store.Get(m.Name); gerr == nil {
				alreadyInstalled = true
				currentVersion = cur.Version
				addedLines = cur.Approved.Added(m.Permissions).Lines()
				if addedLines == nil {
					addedLines = []string{}
				}
				if cerr := cur.CheckUpgradeOrigin(m.Name, m.Kind, origin); cerr != nil {
					sourceConflict = cerr.Error()
				}
			} else if !errors.Is(gerr, plugins.ErrNotInstalled) {
				return nil, gerr
			}
			return remoteInspectResult{
				Name:                 m.Name,
				Version:              m.Version,
				Kind:                 m.Kind,
				Source:               origin.Source,
				Registry:             origin.Registry,
				SHA256:               pkg.SHA256,
				Description:          m.Description,
				Permissions:          m.Permissions,
				PermissionsHash:      m.Permissions.Hash(),
				PermissionLines:      allLines,
				AddedPermissionLines: addedLines,
				AlreadyInstalled:     alreadyInstalled,
				CurrentVersion:       currentVersion,
				NeedsApproval:        len(addedLines) > 0,
				SourceConflict:       sourceConflict,
				Options:              m.Options,
			}, nil

		case "install":
			spec, err := parseSpecArg(r, "install")
			if err != nil {
				return nil, err
			}
			approvedHash, _ := spec["approved_permissions_hash"].(string)
			approvedHash = strings.TrimSpace(approvedHash)
			var optValues map[string]any
			if rawOpts, ok := spec["options"]; ok && rawOpts != nil {
				m, ok := rawOpts.(map[string]any)
				if !ok {
					return nil, &bcn.RemoteError{Type: "TypeError", Message: "plugins.install options must be an object"}
				}
				optValues = m
			}

			store := n.plugins()
			pkg, origin, err := n.stageFromSpec(ctx, spec)
			if err != nil {
				return nil, err
			}
			m := pkg.Manifest
			if len(optValues) > 0 {
				cfg, _, err := n.load(ctx)
				if err != nil {
					store.Discard(pkg)
					return nil, err
				}
				if _, err := cfg.SetPluginOptions(string(m.Kind), m.Name, optValues); err != nil {
					store.Discard(pkg)
					return nil, &bcn.RemoteError{Type: "ValueError", Message: err.Error()}
				}
			}

			receipt, err := store.InstallRemote(pkg, origin, approvedHash, len(optValues) > 0)
			if err != nil {
				var needApproval *plugins.ErrApprovalRequired
				if errors.As(err, &needApproval) {
					return nil, &bcn.RemoteError{
						Type:    "PermissionError",
						Message: needApproval.Error(),
					}
				}
				return nil, err
			}
			if receipt.Pending != nil {
				return remoteInstallResult{
					Name:                 receipt.Name,
					Version:              receipt.Version,
					Kind:                 receipt.Kind,
					Source:               receipt.Source,
					Registry:             receipt.Registry,
					SHA256:               receipt.Pending.SHA256,
					Pending:              true,
					PendingVersion:       receipt.Pending.Version,
					PermissionsHash:      receipt.Pending.Permissions.Hash(),
					AddedPermissionLines: receipt.Approved.Added(receipt.Pending.Permissions).Lines(),
				}, nil
			}
			if err := applyInstalled(ctx); err != nil {
				return nil, err
			}
			if len(optValues) > 0 {
				rawOpts, err := json.Marshal(optValues)
				if err != nil {
					return nil, err
				}
				if _, err := (*nodeRef).Call(ctx, bcn.Request{
					Service: "plugin-configuration",
					Method:  "set",
					Args:    []any{string(m.Kind), m.Name, string(rawOpts)},
				}); err != nil {
					return nil, err
				}
			}
			return remoteInstallResult{
				Name:            receipt.Name,
				Version:         receipt.Version,
				Kind:            receipt.Kind,
				Source:          receipt.Source,
				Registry:        receipt.Registry,
				SHA256:          receipt.SHA256,
				Pending:         false,
				PermissionsHash: receipt.Approved.Hash(),
			}, nil

		case "approve":
			if len(r.Args) != 2 || len(r.Kwargs) > 0 {
				return nil, &bcn.RemoteError{Type: "TypeError", Message: "plugins.approve takes (name, approved_permissions_hash)"}
			}
			name, ok1 := r.Args[0].(string)
			wantHash, ok2 := r.Args[1].(string)
			if !ok1 || !ok2 || strings.TrimSpace(name) == "" || strings.TrimSpace(wantHash) == "" {
				return nil, &bcn.RemoteError{Type: "TypeError", Message: "plugins.approve requires non-empty name and approved_permissions_hash"}
			}
			store := n.plugins()
			receipt, err := store.ApproveWithHash(name, wantHash)
			if err != nil {
				var mismatch *plugins.ErrPermissionHashMismatch
				if errors.As(err, &mismatch) {
					return nil, &bcn.RemoteError{Type: "PermissionError", Message: mismatch.Error()}
				}
				return nil, err
			}
			if err := applyInstalled(ctx); err != nil {
				return nil, err
			}
			return remoteInstallResult{
				Name:            receipt.Name,
				Version:         receipt.Version,
				Kind:            receipt.Kind,
				Source:          receipt.Source,
				Registry:        receipt.Registry,
				SHA256:          receipt.SHA256,
				Pending:         false,
				PermissionsHash: receipt.Approved.Hash(),
			}, nil

		case "remove":
			if len(r.Args) != 1 || len(r.Kwargs) > 0 {
				return nil, &bcn.RemoteError{Type: "TypeError", Message: "plugins.remove takes one argument: name"}
			}
			name, ok := r.Args[0].(string)
			if !ok || strings.TrimSpace(name) == "" {
				return nil, &bcn.RemoteError{Type: "TypeError", Message: "plugins.remove name must be a non-empty string"}
			}
			store := n.plugins()
			if err := store.Remove(name); err != nil {
				return nil, err
			}
			if err := applyInstalled(ctx); err != nil {
				return nil, err
			}
			return map[string]any{"name": name, "removed": true}, nil

		default:
			return nil, &bcn.RemoteError{Type: "LookupError", Message: fmt.Sprintf("unknown plugins.%s", r.Method)}
		}
	}
}
