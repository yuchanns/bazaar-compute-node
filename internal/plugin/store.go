package plugin

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

// ReceiptStatus records whether an installed plugin has user-approved permissions.
type ReceiptStatus string

const (
	StatusApproved        ReceiptStatus = "approved"
	StatusPendingApproval ReceiptStatus = "pending_approval"
)

var (
	ErrNotInstalled         = errors.New("plugin: not installed")
	ErrSourceMismatch       = errors.New("plugin: package source does not match bound origin")
	ErrKindMismatch         = errors.New("plugin: package kind cannot change across updates")
	ErrDigestMismatch       = errors.New("plugin: archive SHA-256 does not match expected digest")
	ErrApprovalRequired     = errors.New("plugin: explicit permission approval is required")
	ErrApprovalDenied       = errors.New("plugin: permission approval denied by user")
	ErrApprovalHashMismatch = errors.New("plugin: --approve-hash does not match requested permissions")
	ErrNoPendingApproval    = errors.New("plugin: no pending approval for this plugin")
)

// PermissionOverrides records explicit user-approved local overrides in receipts.json.
type PermissionOverrides struct {
	ExecOverrides map[string]string `json:"execOverrides,omitempty"`
	Network       []string          `json:"network,omitempty"`
	PrivateHosts  []string          `json:"privateHosts,omitempty"`
}

// PendingRelease holds an unapproved install or permission-expanding upgrade waiting for human approval.
type PendingRelease struct {
	Version              string         `json:"version"`
	SHA256               string         `json:"sha256"`
	Source               string         `json:"source"`
	DownloadURL          string         `json:"downloadUrl,omitempty"`
	AssetName            string         `json:"assetName,omitempty"`
	ArchiveFile          string         `json:"archiveFile"`
	RequestedPermissions Permissions    `json:"requestedPermissions"`
	RequestedHash        string         `json:"requestedHash"`
	AddedPermissions     PermissionDiff `json:"addedPermissions"`
	StagedAt             time.Time      `json:"stagedAt"`
}

// Receipt persists metadata, provenance, and approved permissions for an installed plugin.
type Receipt struct {
	ID                  string              `json:"id"`
	Name                string              `json:"name"`
	Description         string              `json:"description,omitempty"`
	Kind                Kind                `json:"kind"`
	Version             string              `json:"version"`
	SHA256              string              `json:"sha256"`
	Source              string              `json:"source"`
	DownloadURL         string              `json:"downloadUrl,omitempty"`
	AssetName           string              `json:"assetName,omitempty"`
	Enabled             bool                `json:"enabled"`
	Status              ReceiptStatus       `json:"status"`
	ApprovedPermissions Permissions         `json:"approvedPermissions"`
	ApprovedHash        string              `json:"approvedHash"`
	ApprovedAt          *time.Time          `json:"approvedAt,omitempty"`
	WriteOnlyFields     []string            `json:"writeOnlyFields,omitempty"`
	Overrides           PermissionOverrides `json:"overrides"`
	Pending             *PendingRelease     `json:"pending,omitempty"`
}

type receiptsFile struct {
	Version  int                `json:"version"`
	Receipts map[string]Receipt `json:"receipts"`
}

// InspectResult holds the full pre-install validation result for a plugin archive.
type InspectResult struct {
	Archive      *Archive
	ApprovalHash string
	Exports      []string
}

// ApprovalPrompt provides structured details for interactive or programmatic approval decisions.
type ApprovalPrompt struct {
	Manifest     *Manifest
	Source       string
	SHA256       string
	IsUpdate     bool
	Existing     *Receipt
	Diff         PermissionDiff
	ApprovalHash string
}

// ApproverFunc decides whether to approve a plugin installation or permission expansion.
type ApproverFunc func(prompt ApprovalPrompt) (bool, error)

// InstallOptions controls PackageStore.Install behavior.
type InstallOptions struct {
	ArchivePath    string
	Source         string
	DownloadURL    string
	AssetName      string
	ExpectedID     string
	ExpectedSHA256 string
	ApproveHash    string
	PendingOnly    bool
	Approver       ApproverFunc
}

// InstallResult summarizes the outcome of Install or Update.
type InstallResult struct {
	Receipt            Receipt
	Updated            bool
	PermissionsChanged bool
	Pending            bool
	ApprovalHash       string
	Diff               PermissionDiff
}

// ReconcileIssue describes an on-disk integrity or permission mismatch detected at startup.
type ReconcileIssue struct {
	PluginID string
	Reason   string
}

type embeddedPlugin struct {
	archive *Archive
	receipt Receipt
}

// PackageStore manages ~/.bcn/plugins/ receipts, staging, atomic package replacement, rollbacks,
// and optional compile-time embedded plugins registered via RegisterFS.
type PackageStore struct {
	Root        string
	HostKind    HostKind
	HostVersion string
	Limits      ArchiveLimits

	embedMu  sync.RWMutex
	embedded map[string]*embeddedPlugin
}

// NewPackageStore creates a store rooted at <home>/plugins.
func NewPackageStore(homeDir string, hostKind HostKind, hostVersion string) *PackageStore {
	return &PackageStore{
		Root:        filepath.Join(homeDir, "plugins"),
		HostKind:    hostKind,
		HostVersion: hostVersion,
		Limits:      DefaultArchiveLimits(),
	}
}

// RegisterFS discovers, validates, statically compiles, and registers compile-time embedded
// plugins from fsys in memory without touching disk. Embedded plugins are pre-trusted by the
// Go host application (StatusApproved, Enabled=true, Source="embedded") while still running
// full manifest validation, static Lua verification, secret redaction, and the Lua VM sandbox.
func (s *PackageStore) RegisterFS(ctx context.Context, fsys fs.FS, hostModules map[string]HostModule) ([]Receipt, error) {
	archives, err := InspectPluginsFS(fsys, s.HostKind, s.HostVersion, s.Limits)
	if err != nil {
		return nil, err
	}
	staged := make([]*embeddedPlugin, 0, len(archives))
	for _, arc := range archives {
		m := arc.Manifest
		if m.Kind.UsesCode() {
			info := PluginInfo{ID: m.ID, Kind: m.Kind, InstanceID: m.ID}
			_, allowedNames, authErr := AuthorizedHostModules(hostModules, info)
			if authErr != nil {
				return nil, authErr
			}
			if _, err := CompileAndVerifyArchiveWithModules(ctx, arc, allowedNames); err != nil {
				return nil, err
			}
		}
		now := time.Now().UTC()
		rec := Receipt{
			ID:                  m.ID,
			Name:                m.Name,
			Description:         m.Description,
			Kind:                m.Kind,
			Version:             m.Version,
			SHA256:              arc.SHA256,
			Source:              "embedded",
			Enabled:             true,
			Status:              StatusApproved,
			ApprovedPermissions: m.Permissions.Normalize(),
			ApprovedHash:        m.Permissions.ApprovalHash(),
			ApprovedAt:          &now,
			WriteOnlyFields:     m.WriteOnlyFields(),
		}
		staged = append(staged, &embeddedPlugin{archive: arc, receipt: rec})
	}

	s.embedMu.Lock()
	defer s.embedMu.Unlock()
	if s.embedded == nil {
		s.embedded = make(map[string]*embeddedPlugin, len(staged))
	}
	for _, ep := range staged {
		if _, dup := s.embedded[ep.receipt.ID]; dup {
			return nil, fmt.Errorf("plugin: embedded plugin %q is already registered", ep.receipt.ID)
		}
	}
	out := make([]Receipt, 0, len(staged))
	for _, ep := range staged {
		s.embedded[ep.receipt.ID] = ep
		out = append(out, ep.receipt)
	}
	return out, nil
}

// EmbeddedArchive returns the registered in-memory archive and receipt for id, if present.
func (s *PackageStore) EmbeddedArchive(id string) (*Archive, Receipt, bool) {
	s.embedMu.RLock()
	ep, ok := s.embedded[id]
	s.embedMu.RUnlock()
	if !ok || ep == nil {
		return nil, Receipt{}, false
	}
	return ep.archive, ep.receipt, true
}

func (s *PackageStore) ReceiptsPath() string { return filepath.Join(s.Root, "receipts.json") }
func (s *PackageStore) StagingDir() string   { return filepath.Join(s.Root, ".staging") }
func (s *PackageStore) PackageDir(id string) string {
	return filepath.Join(s.Root, "packages", id)
}
func (s *PackageStore) PackagePath(id string) string {
	return filepath.Join(s.PackageDir(id), "plugin.zip")
}
func (s *PackageStore) PendingPackagePath(id string) string {
	return filepath.Join(s.PackageDir(id), "pending.zip")
}

// InspectArchive safely validates a plugin.zip and runs static moelua compile/export verification
// without mutating store state or executing any plugin code.
func (s *PackageStore) InspectArchive(ctx context.Context, archivePath, expectedSHA256 string) (*InspectResult, error) {
	arc, err := InspectArchiveFile(archivePath, s.HostKind, s.HostVersion, s.Limits)
	if err != nil {
		return nil, err
	}
	if expectedSHA256 != "" && !strings.EqualFold(arc.SHA256, strings.TrimSpace(expectedSHA256)) {
		return nil, fmt.Errorf("%w: got %s, want %s", ErrDigestMismatch, arc.SHA256, expectedSHA256)
	}
	mod, err := CompileAndVerifyArchive(ctx, arc)
	if err != nil {
		return nil, err
	}
	var exports []string
	if mod != nil {
		exports = mod.Exports()
	}
	return &InspectResult{
		Archive:      arc,
		ApprovalHash: arc.Manifest.Permissions.ApprovalHash(),
		Exports:      exports,
	}, nil
}

// List returns all installed and embedded plugin receipts sorted by ID.
func (s *PackageStore) List() ([]Receipt, error) {
	rf, err := s.loadReceipts()
	if err != nil {
		return nil, err
	}
	merged := make(map[string]Receipt, len(rf.Receipts))
	for id, r := range rf.Receipts {
		merged[id] = r
	}
	s.embedMu.RLock()
	for id, ep := range s.embedded {
		if ep != nil {
			merged[id] = ep.receipt
		}
	}
	s.embedMu.RUnlock()

	out := make([]Receipt, 0, len(merged))
	for _, r := range merged {
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b Receipt) int {
		return strings.Compare(a.ID, b.ID)
	})
	return out, nil
}

// Get returns the receipt for id (checking registered embedded plugins first, then disk).
func (s *PackageStore) Get(id string) (Receipt, bool, error) {
	if _, rec, ok := s.EmbeddedArchive(id); ok {
		return rec, true, nil
	}
	rf, err := s.loadReceipts()
	if err != nil {
		return Receipt{}, false, err
	}
	r, ok := rf.Receipts[id]
	return r, ok, nil
}

// Install stages, verifies, checks source binding & permissions, and atomically installs or updates a plugin.
func (s *PackageStore) Install(ctx context.Context, opts InstallOptions) (*InstallResult, error) {
	if opts.ArchivePath == "" {
		return nil, errors.New("plugin: archive path is required")
	}
	if err := os.MkdirAll(s.StagingDir(), 0o700); err != nil {
		return nil, fmt.Errorf("plugin: create staging dir: %w", err)
	}

	// Copy into staging first so external modifications during verification cannot cause TOCTOU races.
	stagedPath, err := s.stageFile(opts.ArchivePath)
	if err != nil {
		return nil, err
	}
	defer os.Remove(stagedPath)

	insp, err := s.InspectArchive(ctx, stagedPath, opts.ExpectedSHA256)
	if err != nil {
		return nil, err
	}
	m := insp.Archive.Manifest
	if opts.ExpectedID != "" && m.ID != opts.ExpectedID {
		return nil, fmt.Errorf("plugin: archive id %q does not match requested plugin %q", m.ID, opts.ExpectedID)
	}
	source := normalizeSource(opts.Source, opts.ArchivePath)

	unlock, err := s.lockStore()
	if err != nil {
		return nil, err
	}
	defer unlock()

	rf, err := s.loadReceipts()
	if err != nil {
		return nil, err
	}

	existing, exists := rf.Receipts[m.ID]
	if exists {
		if existing.Source != "" && source != "" && existing.Source != source {
			return nil, fmt.Errorf("%w: installed from %q, refusing %q", ErrSourceMismatch, existing.Source, source)
		}
		if existing.Kind != m.Kind {
			return nil, fmt.Errorf("%w: installed as %q, incoming is %q", ErrKindMismatch, existing.Kind, m.Kind)
		}
	}

	var diff PermissionDiff
	needsApproval := false
	if !exists {
		diff = AddedPermissions(Permissions{}, m.Permissions)
		needsApproval = !m.Permissions.IsEmpty()
	} else {
		diff = AddedPermissions(existing.ApprovedPermissions, m.Permissions)
		needsApproval = !diff.IsEmpty() || existing.Status != StatusApproved
	}

	if opts.PendingOnly {
		return s.stagePending(rf, existing, exists, stagedPath, insp, source, opts.DownloadURL, opts.AssetName, diff)
	}

	if needsApproval {
		if opts.ApproveHash != "" {
			if !strings.EqualFold(strings.TrimSpace(opts.ApproveHash), insp.ApprovalHash) {
				return nil, fmt.Errorf("%w: got %s, want %s", ErrApprovalHashMismatch, opts.ApproveHash, insp.ApprovalHash)
			}
		} else if opts.Approver != nil {
			var existingPtr *Receipt
			if exists {
				cp := existing
				existingPtr = &cp
			}
			ok, err := opts.Approver(ApprovalPrompt{
				Manifest:     m,
				Source:       source,
				SHA256:       insp.Archive.SHA256,
				IsUpdate:     exists,
				Existing:     existingPtr,
				Diff:         diff,
				ApprovalHash: insp.ApprovalHash,
			})
			if err != nil {
				return nil, err
			}
			if !ok {
				return nil, ErrApprovalDenied
			}
		} else {
			return nil, fmt.Errorf("%w: approval_hash=%s", ErrApprovalRequired, insp.ApprovalHash)
		}
	}

	downloadURL := opts.DownloadURL
	if downloadURL == "" && exists {
		downloadURL = existing.DownloadURL
	}
	assetName := opts.AssetName
	if assetName == "" && exists {
		assetName = existing.AssetName
	}
	receipt := Receipt{
		ID:                  m.ID,
		Name:                m.Name,
		Description:         m.Description,
		Kind:                m.Kind,
		Version:             m.Version,
		SHA256:              insp.Archive.SHA256,
		Source:              source,
		DownloadURL:         downloadURL,
		AssetName:           assetName,
		Enabled:             true,
		Status:              StatusApproved,
		ApprovedPermissions: m.Permissions.Normalize(),
		ApprovedHash:        insp.ApprovalHash,
		ApprovedAt:          new(time.Now().UTC()),
		WriteOnlyFields:     m.WriteOnlyFields(),
		Pending:             nil,
	}
	if exists {
		receipt.Enabled = existing.Enabled
		receipt.Overrides = existing.Overrides
		if !needsApproval && existing.ApprovedAt != nil {
			receipt.ApprovedAt = existing.ApprovedAt
		}
	}

	if err := s.atomicReplacePackage(rf, m.ID, stagedPath, receipt); err != nil {
		return nil, err
	}
	// Clean any stale pending.zip once approved and promoted.
	_ = os.Remove(s.PendingPackagePath(m.ID))

	return &InstallResult{
		Receipt:            receipt,
		Updated:            exists,
		PermissionsChanged: !diff.IsEmpty(),
		Pending:            false,
		ApprovalHash:       insp.ApprovalHash,
		Diff:               diff,
	}, nil
}

func (s *PackageStore) stagePending(
	rf *receiptsFile,
	existing Receipt,
	exists bool,
	stagedPath string,
	insp *InspectResult,
	source string,
	downloadURL string,
	assetName string,
	diff PermissionDiff,
) (*InstallResult, error) {
	m := insp.Archive.Manifest
	pkgDir := s.PackageDir(m.ID)
	if err := os.MkdirAll(pkgDir, 0o700); err != nil {
		return nil, fmt.Errorf("plugin: create package dir: %w", err)
	}
	pendingPath := s.PendingPackagePath(m.ID)
	if err := copyFileAtomic(stagedPath, pendingPath, 0o600); err != nil {
		return nil, fmt.Errorf("plugin: write pending archive: %w", err)
	}
	pending := &PendingRelease{
		Version:              m.Version,
		SHA256:               insp.Archive.SHA256,
		Source:               source,
		DownloadURL:          downloadURL,
		AssetName:            assetName,
		ArchiveFile:          "pending.zip",
		RequestedPermissions: m.Permissions.Normalize(),
		RequestedHash:        insp.ApprovalHash,
		AddedPermissions:     diff,
		StagedAt:             time.Now().UTC(),
	}

	var rec Receipt
	if exists {
		rec = existing
		rec.Pending = pending
		if existing.Status != StatusApproved {
			rec.Status = StatusPendingApproval
		}
	} else {
		rec = Receipt{
			ID:              m.ID,
			Name:            m.Name,
			Description:     m.Description,
			Kind:            m.Kind,
			Version:         m.Version,
			SHA256:          insp.Archive.SHA256,
			Source:          source,
			DownloadURL:     downloadURL,
			AssetName:       assetName,
			Enabled:         false,
			Status:          StatusPendingApproval,
			WriteOnlyFields: m.WriteOnlyFields(),
			Pending:         pending,
		}
	}
	rf.Receipts[m.ID] = rec
	if err := s.saveReceipts(rf); err != nil {
		return nil, err
	}
	return &InstallResult{
		Receipt:            rec,
		Updated:            exists,
		PermissionsChanged: !diff.IsEmpty(),
		Pending:            true,
		ApprovalHash:       insp.ApprovalHash,
		Diff:               diff,
	}, nil
}

// Approve reviews and promotes a pending_approval plugin (or a pending upgrade) into active approved state.
func (s *PackageStore) Approve(ctx context.Context, id, approveHash string, approver ApproverFunc) (*Receipt, error) {
	unlock, err := s.lockStore()
	if err != nil {
		return nil, err
	}
	defer unlock()

	rf, err := s.loadReceipts()
	if err != nil {
		return nil, err
	}
	rec, ok := rf.Receipts[id]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrNotInstalled, id)
	}
	if rec.Status != StatusPendingApproval && rec.Pending == nil {
		return nil, fmt.Errorf("%w: %s", ErrNoPendingApproval, id)
	}

	archivePath := s.PackagePath(id)
	expectedSHA := rec.SHA256
	source := rec.Source
	downloadURL := rec.DownloadURL
	assetName := rec.AssetName
	if rec.Pending != nil && rec.Pending.ArchiveFile != "" {
		archivePath = filepath.Join(s.PackageDir(id), rec.Pending.ArchiveFile)
		expectedSHA = rec.Pending.SHA256
		if rec.Pending.Source != "" {
			source = rec.Pending.Source
		}
		if rec.Pending.DownloadURL != "" {
			downloadURL = rec.Pending.DownloadURL
		}
		if rec.Pending.AssetName != "" {
			assetName = rec.Pending.AssetName
		}
	}

	insp, err := s.InspectArchive(ctx, archivePath, expectedSHA)
	if err != nil {
		return nil, err
	}
	m := insp.Archive.Manifest
	if m.ID != id {
		return nil, fmt.Errorf("plugin: pending archive id %q does not match %q", m.ID, id)
	}
	if m.Kind != rec.Kind {
		return nil, fmt.Errorf("%w: installed as %q, pending is %q", ErrKindMismatch, rec.Kind, m.Kind)
	}

	diff := AddedPermissions(rec.ApprovedPermissions, m.Permissions)
	if approveHash != "" {
		if !strings.EqualFold(strings.TrimSpace(approveHash), insp.ApprovalHash) {
			return nil, fmt.Errorf("%w: got %s, want %s", ErrApprovalHashMismatch, approveHash, insp.ApprovalHash)
		}
	} else if approver != nil {
		accepted, err := approver(ApprovalPrompt{
			Manifest:     m,
			Source:       source,
			SHA256:       insp.Archive.SHA256,
			IsUpdate:     rec.Status == StatusApproved,
			Existing:     new(rec),
			Diff:         diff,
			ApprovalHash: insp.ApprovalHash,
		})
		if err != nil {
			return nil, err
		}
		if !accepted {
			return nil, ErrApprovalDenied
		}
	} else {
		return nil, fmt.Errorf("%w: approval_hash=%s", ErrApprovalRequired, insp.ApprovalHash)
	}

	enabled := true
	if rec.ApprovedAt != nil {
		enabled = rec.Enabled
	}
	updated := Receipt{
		ID:                  m.ID,
		Name:                m.Name,
		Description:         m.Description,
		Kind:                m.Kind,
		Version:             m.Version,
		SHA256:              insp.Archive.SHA256,
		Source:              source,
		DownloadURL:         downloadURL,
		AssetName:           assetName,
		Enabled:             enabled,
		Status:              StatusApproved,
		ApprovedPermissions: m.Permissions.Normalize(),
		ApprovedHash:        insp.ApprovalHash,
		ApprovedAt:          new(time.Now().UTC()),
		WriteOnlyFields:     m.WriteOnlyFields(),
		Overrides:           rec.Overrides,
		Pending:             nil,
	}

	if archivePath != s.PackagePath(id) {
		if err := s.atomicReplacePackage(rf, id, archivePath, updated); err != nil {
			return nil, err
		}
		_ = os.Remove(archivePath)
	} else {
		rf.Receipts[id] = updated
		if err := s.saveReceipts(rf); err != nil {
			return nil, err
		}
	}
	return &updated, nil
}

// SetEnabled toggles whether an installed plugin is enabled.
func (s *PackageStore) SetEnabled(id string, enabled bool) error {
	unlock, err := s.lockStore()
	if err != nil {
		return err
	}
	defer unlock()

	rf, err := s.loadReceipts()
	if err != nil {
		return err
	}
	rec, ok := rf.Receipts[id]
	if !ok {
		return fmt.Errorf("%w: %s", ErrNotInstalled, id)
	}
	rec.Enabled = enabled
	rf.Receipts[id] = rec
	return s.saveReceipts(rf)
}

// SetOverrides persists user-approved instance-level overrides in receipts.json.
func (s *PackageStore) SetOverrides(id string, overrides PermissionOverrides) error {
	unlock, err := s.lockStore()
	if err != nil {
		return err
	}
	defer unlock()

	rf, err := s.loadReceipts()
	if err != nil {
		return err
	}
	rec, ok := rf.Receipts[id]
	if !ok {
		return fmt.Errorf("%w: %s", ErrNotInstalled, id)
	}
	overrides.PrivateHosts = normalizeList(overrides.PrivateHosts, true)
	rec.Overrides = overrides
	rf.Receipts[id] = rec
	return s.saveReceipts(rf)
}

// Remove deletes an installed plugin's receipt and package directory.
func (s *PackageStore) Remove(id string) error {
	unlock, err := s.lockStore()
	if err != nil {
		return err
	}
	defer unlock()

	rf, err := s.loadReceipts()
	if err != nil {
		return err
	}
	if _, ok := rf.Receipts[id]; !ok {
		return fmt.Errorf("%w: %s", ErrNotInstalled, id)
	}
	delete(rf.Receipts, id)
	if err := s.saveReceipts(rf); err != nil {
		return err
	}
	if err := os.RemoveAll(s.PackageDir(id)); err != nil {
		return fmt.Errorf("plugin: remove package dir: %w", err)
	}
	return nil
}

// Reconcile checks every installed plugin on disk against receipts.json at startup.
// Any package modified out-of-band with unapproved permissions (or newly dropped in packages/)
// is transitioned to pending_approval (fail-closed) so it will not execute without approval.
func (s *PackageStore) Reconcile(ctx context.Context) ([]ReconcileIssue, error) {
	unlock, err := s.lockStore()
	if err != nil {
		return nil, err
	}
	defer unlock()

	rf, err := s.loadReceipts()
	if err != nil {
		return nil, err
	}
	var issues []ReconcileIssue
	dirty := false

	for id, rec := range rf.Receipts {
		if rec.Status != StatusApproved {
			continue
		}
		pkgPath := s.PackagePath(id)
		insp, err := s.InspectArchive(ctx, pkgPath, "")
		if err != nil {
			rec.Status = StatusPendingApproval
			rf.Receipts[id] = rec
			dirty = true
			issues = append(issues, ReconcileIssue{PluginID: id, Reason: fmt.Sprintf("archive invalid or missing: %v", err)})
			continue
		}
		diff := AddedPermissions(rec.ApprovedPermissions, insp.Archive.Manifest.Permissions)
		if insp.Archive.SHA256 != rec.SHA256 || !diff.IsEmpty() {
			rec.Status = StatusPendingApproval
			rec.SHA256 = insp.Archive.SHA256
			rec.Pending = &PendingRelease{
				Version:              insp.Archive.Manifest.Version,
				SHA256:               insp.Archive.SHA256,
				Source:               rec.Source,
				ArchiveFile:          "plugin.zip",
				RequestedPermissions: insp.Archive.Manifest.Permissions.Normalize(),
				RequestedHash:        insp.ApprovalHash,
				AddedPermissions:     diff,
				StagedAt:             time.Now().UTC(),
			}
			rf.Receipts[id] = rec
			dirty = true
			issues = append(issues, ReconcileIssue{PluginID: id, Reason: "on-disk archive changed or expanded permissions without approval"})
		}
	}

	// Detect dropped-in packages/<id>/plugin.zip that have no receipt yet (fail-closed).
	pkgRoot := filepath.Join(s.Root, "packages")
	entries, err := os.ReadDir(pkgRoot)
	if err == nil {
		for _, entry := range entries {
			if !entry.IsDir() {
				continue
			}
			id := entry.Name()
			if _, ok := rf.Receipts[id]; ok {
				continue
			}
			pkgPath := s.PackagePath(id)
			insp, err := s.InspectArchive(ctx, pkgPath, "")
			if err != nil {
				issues = append(issues, ReconcileIssue{PluginID: id, Reason: fmt.Sprintf("untracked invalid package: %v", err)})
				continue
			}
			m := insp.Archive.Manifest
			if m.ID != id {
				issues = append(issues, ReconcileIssue{PluginID: id, Reason: fmt.Sprintf("directory name %q mismatches manifest id %q", id, m.ID)})
				continue
			}
			rf.Receipts[id] = Receipt{
				ID:              m.ID,
				Name:            m.Name,
				Description:     m.Description,
				Kind:            m.Kind,
				Version:         m.Version,
				SHA256:          insp.Archive.SHA256,
				Source:          "local:untracked",
				Enabled:         false,
				Status:          StatusPendingApproval,
				WriteOnlyFields: m.WriteOnlyFields(),
				Pending: &PendingRelease{
					Version:              m.Version,
					SHA256:               insp.Archive.SHA256,
					Source:               "local:untracked",
					ArchiveFile:          "plugin.zip",
					RequestedPermissions: m.Permissions.Normalize(),
					RequestedHash:        insp.ApprovalHash,
					AddedPermissions:     AddedPermissions(Permissions{}, m.Permissions),
					StagedAt:             time.Now().UTC(),
				},
			}
			dirty = true
			issues = append(issues, ReconcileIssue{PluginID: id, Reason: "unapproved package detected on disk; marked pending_approval"})
		}
	}

	if dirty {
		if err := s.saveReceipts(rf); err != nil {
			return issues, err
		}
	}
	return issues, nil
}

func (s *PackageStore) atomicReplacePackage(rf *receiptsFile, id, stagedPath string, receipt Receipt) error {
	pkgDir := s.PackageDir(id)
	if err := os.MkdirAll(pkgDir, 0o700); err != nil {
		return fmt.Errorf("plugin: create package dir: %w", err)
	}
	dstPath := s.PackagePath(id)
	bakPath := dstPath + ".bak"
	newPath := dstPath + ".new"

	if err := copyFileAtomic(stagedPath, newPath, 0o600); err != nil {
		return fmt.Errorf("plugin: prepare new package: %w", err)
	}

	hadExisting := false
	if _, err := os.Stat(dstPath); err == nil {
		hadExisting = true
		_ = os.Remove(bakPath)
		if err := os.Rename(dstPath, bakPath); err != nil {
			_ = os.Remove(newPath)
			return fmt.Errorf("plugin: backup existing package: %w", err)
		}
	}

	if err := os.Rename(newPath, dstPath); err != nil {
		_ = os.Remove(newPath)
		if hadExisting {
			_ = os.Rename(bakPath, dstPath)
		}
		return fmt.Errorf("plugin: activate new package: %w", err)
	}

	rf.Receipts[id] = receipt
	if err := s.saveReceipts(rf); err != nil {
		// Roll back archive replacement on receipt write failure.
		_ = os.Remove(dstPath)
		if hadExisting {
			_ = os.Rename(bakPath, dstPath)
		}
		return fmt.Errorf("plugin: persist receipts (rolled back): %w", err)
	}

	if hadExisting {
		_ = os.Remove(bakPath)
	}
	return nil
}

func (s *PackageStore) stageFile(srcPath string) (string, error) {
	in, err := os.Open(srcPath)
	if err != nil {
		return "", fmt.Errorf("plugin: open source archive: %w", err)
	}
	defer in.Close()

	tmp, err := os.CreateTemp(s.StagingDir(), "stage-*.zip")
	if err != nil {
		return "", fmt.Errorf("plugin: create staging file: %w", err)
	}
	tmpPath := tmp.Name()
	if _, err := io.Copy(tmp, io.LimitReader(in, s.Limits.withDefaults().MaxZipBytes+1)); err != nil {
		tmp.Close()
		os.Remove(tmpPath)
		return "", fmt.Errorf("plugin: stage archive: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		os.Remove(tmpPath)
		return "", err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpPath)
		return "", err
	}
	return tmpPath, nil
}

func (s *PackageStore) loadReceipts() (*receiptsFile, error) {
	raw, err := os.ReadFile(s.ReceiptsPath())
	if errors.Is(err, os.ErrNotExist) {
		return &receiptsFile{Version: 1, Receipts: map[string]Receipt{}}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("plugin: read receipts.json: %w", err)
	}
	var rf receiptsFile
	if err := json.Unmarshal(raw, &rf); err != nil {
		return nil, fmt.Errorf("plugin: parse receipts.json: %w", err)
	}
	if rf.Receipts == nil {
		rf.Receipts = map[string]Receipt{}
	}
	return &rf, nil
}

func (s *PackageStore) saveReceipts(rf *receiptsFile) error {
	if err := os.MkdirAll(s.Root, 0o700); err != nil {
		return fmt.Errorf("plugin: create plugins root: %w", err)
	}
	rf.Version = 1
	data, err := json.MarshalIndent(rf, "", "  ")
	if err != nil {
		return fmt.Errorf("plugin: marshal receipts: %w", err)
	}
	data = append(data, '\n')
	tmp, err := os.CreateTemp(s.Root, "receipts-*.json.tmp")
	if err != nil {
		return fmt.Errorf("plugin: create temp receipts: %w", err)
	}
	tmpPath := tmp.Name()
	if err := tmp.Chmod(0o600); err != nil {
		tmp.Close()
		os.Remove(tmpPath)
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		os.Remove(tmpPath)
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		os.Remove(tmpPath)
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, s.ReceiptsPath()); err != nil {
		os.Remove(tmpPath)
		return fmt.Errorf("plugin: replace receipts.json: %w", err)
	}
	return nil
}

func copyFileAtomic(src, dst string, mode os.FileMode) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()

	dir := filepath.Dir(dst)
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	if err := tmp.Chmod(mode); err != nil {
		tmp.Close()
		os.Remove(tmpPath)
		return err
	}
	if _, err := io.Copy(tmp, in); err != nil {
		tmp.Close()
		os.Remove(tmpPath)
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		os.Remove(tmpPath)
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, dst); err != nil {
		os.Remove(tmpPath)
		return err
	}
	return nil
}

func normalizeSource(source, archivePath string) string {
	s := strings.TrimSpace(source)
	if s != "" {
		return s
	}
	abs, err := filepath.Abs(archivePath)
	if err != nil {
		return "local:" + archivePath
	}
	return "local:" + abs
}

// ExtractWriteOnlySecrets extracts secret values for manifest-declared writeOnly fields.
// Direct string values in opts[field] are always supported. Environment variable references
// (opts[field+"Env"] or opts[snake(field)+"_env"]) are resolved via os.Getenv ONLY when the
// installed plugin's ApprovedPermissions.Env is true (fail-closed) and only for the exact
// variable name explicitly configured by the user.
func ExtractWriteOnlySecrets(store *PackageStore, pluginID string, opts map[string]any) map[string]string {
	if len(opts) == 0 || store == nil {
		return nil
	}
	rec, ok, err := store.Get(pluginID)
	if err != nil || !ok || len(rec.WriteOnlyFields) == 0 {
		return nil
	}
	out := make(map[string]string)
	envApproved := rec.Status == StatusApproved && rec.ApprovedPermissions.Env
	for _, field := range rec.WriteOnlyFields {
		if s, ok := opts[field].(string); ok && strings.TrimSpace(s) != "" {
			out[field] = s
			continue
		}
		snakeField := camelToSnake(field)
		if snakeField != field {
			if s, ok := opts[snakeField].(string); ok && strings.TrimSpace(s) != "" {
				out[field] = s
				continue
			}
		}
		if !envApproved {
			continue
		}
		envName := ""
		if s, ok := opts[field+"Env"].(string); ok && strings.TrimSpace(s) != "" {
			envName = strings.TrimSpace(s)
		} else if snakeEnv := snakeField + "_env"; snakeEnv != field+"Env" {
			if s, ok := opts[snakeEnv].(string); ok && strings.TrimSpace(s) != "" {
				envName = strings.TrimSpace(s)
			}
		}
		if envName != "" {
			if val := os.Getenv(envName); val != "" {
				out[field] = val
			}
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func camelToSnake(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 4)
	for i, r := range s {
		if r >= 'A' && r <= 'Z' {
			if i > 0 {
				b.WriteByte('_')
			}
			b.WriteRune(r + ('a' - 'A'))
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}

// FileSHA256 computes the hex SHA-256 of a file on disk.
func FileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
