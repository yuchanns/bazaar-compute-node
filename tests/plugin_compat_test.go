package tests

import (
	"errors"
	"strings"
	"testing"
	"testing/fstest"

	bcn "github.com/yuchanns/bazaar-compute-node"
)

func intPtr(v int) *int          { return &v }
func strPtr(v string) *string    { return &v }

func TestCheckPluginCompatibility(t *testing.T) {
	cases := []struct {
		name         string
		manifest     bcn.Manifest
		hostVersion  string
		wantOK       bool
		wantCode     bcn.PluginCompatibilityCode
		wantRequired string
	}{
		{
			name:        "omitted fields stay compatible",
			manifest:    bcn.Manifest{Name: "legacy", Version: "1.0.0", Kind: bcn.KindChannel, Main: "main.lua"},
			hostVersion: "0.5.0-alpha.9",
			wantOK:      true,
			wantCode:    bcn.PluginCompatibilityCompatible,
		},
		{
			name: "matching api_version and satisfied min_bcn_version",
			manifest: bcn.Manifest{
				Name:          "ok",
				Version:       "1.0.0",
				Kind:          bcn.KindHarness,
				APIVersion:    intPtr(bcn.PluginAPIVersion),
				MinBCNVersion: strPtr("0.5.0-alpha.8"),
				Main:          "main.lua",
			},
			hostVersion: "0.5.0-alpha.9",
			wantOK:      true,
			wantCode:    bcn.PluginCompatibilityCompatible,
		},
		{
			name: "equal version with build metadata on host",
			manifest: bcn.Manifest{
				Name:          "dirty-host",
				Version:       "1.0.0",
				Kind:          bcn.KindStarlink,
				APIVersion:    intPtr(1),
				MinBCNVersion: strPtr("0.5.0-alpha.9"),
				Main:          "main.lua",
			},
			hostVersion: "0.5.0-alpha.9+devel",
			wantOK:      true,
			wantCode:    bcn.PluginCompatibilityCompatible,
		},
		{
			name: "go vcs pseudo-version newer than baseline",
			manifest: bcn.Manifest{
				Name:          "pseudo-host",
				Version:       "1.0.0",
				Kind:          bcn.KindLocale,
				MinBCNVersion: strPtr("0.5.0-alpha.9"),
			},
			hostVersion: "0.5.0-alpha.9.0.20261208094253-3790a0ae5ad3+dirty",
			wantOK:      true,
			wantCode:    bcn.PluginCompatibilityCompatible,
		},
		{
			name: "higher api_version rejected as protocol",
			manifest: bcn.Manifest{
				Name:       "future-api",
				Version:    "1.0.0",
				Kind:       bcn.KindChannel,
				APIVersion: intPtr(bcn.PluginAPIVersion + 1),
				Main:       "main.lua",
			},
			hostVersion: "0.5.0-alpha.9",
			wantOK:      false,
			wantCode:    bcn.PluginCompatibilityProtocol,
		},
		{
			name: "non-positive api_version rejected as invalid_manifest",
			manifest: bcn.Manifest{
				Name:       "zero-api",
				Version:    "1.0.0",
				Kind:       bcn.KindChannel,
				APIVersion: intPtr(0),
				Main:       "main.lua",
			},
			hostVersion: "0.5.0-alpha.9",
			wantOK:      false,
			wantCode:    bcn.PluginCompatibilityInvalidManifest,
		},
		{
			name: "higher min_bcn_version rejected as bcn_version",
			manifest: bcn.Manifest{
				Name:          "too-new",
				Version:       "1.0.0",
				Kind:          bcn.KindChannel,
				MinBCNVersion: strPtr("0.6.0"),
				Main:          "main.lua",
			},
			hostVersion:  "0.5.0-alpha.9",
			wantOK:       false,
			wantCode:     bcn.PluginCompatibilityBCNVersion,
			wantRequired: "0.6.0",
		},
		{
			name: "dev host version has no bypass",
			manifest: bcn.Manifest{
				Name:          "no-dev-bypass",
				Version:       "1.0.0",
				Kind:          bcn.KindChannel,
				MinBCNVersion: strPtr("0.5.0-alpha.9"),
				Main:          "main.lua",
			},
			hostVersion:  "dev",
			wantOK:       false,
			wantCode:     bcn.PluginCompatibilityBCNVersion,
			wantRequired: "0.5.0-alpha.9",
		},
		{
			name: "leading v in min_bcn_version rejected",
			manifest: bcn.Manifest{
				Name:          "leading-v",
				Version:       "1.0.0",
				Kind:          bcn.KindChannel,
				MinBCNVersion: strPtr("v0.5.0"),
				Main:          "main.lua",
			},
			hostVersion: "0.5.0",
			wantOK:      false,
			wantCode:    bcn.PluginCompatibilityInvalidManifest,
		},
		{
			name: "build metadata in min_bcn_version rejected",
			manifest: bcn.Manifest{
				Name:          "build-meta",
				Version:       "1.0.0",
				Kind:          bcn.KindChannel,
				MinBCNVersion: strPtr("0.5.0+1"),
				Main:          "main.lua",
			},
			hostVersion: "0.5.0",
			wantOK:      false,
			wantCode:    bcn.PluginCompatibilityInvalidManifest,
		},
		{
			name: "empty min_bcn_version rejected",
			manifest: bcn.Manifest{
				Name:          "empty-min",
				Version:       "1.0.0",
				Kind:          bcn.KindChannel,
				MinBCNVersion: strPtr(""),
				Main:          "main.lua",
			},
			hostVersion: "0.5.0",
			wantOK:      false,
			wantCode:    bcn.PluginCompatibilityInvalidManifest,
		},
		{
			name: "short non-canonical min_bcn_version rejected",
			manifest: bcn.Manifest{
				Name:          "short-min",
				Version:       "1.0.0",
				Kind:          bcn.KindChannel,
				MinBCNVersion: strPtr("0.5"),
				Main:          "main.lua",
			},
			hostVersion: "0.5.0",
			wantOK:      false,
			wantCode:    bcn.PluginCompatibilityInvalidManifest,
		},
		{
			name: "unsupported kind rejected",
			manifest: bcn.Manifest{
				Name:    "future-kind",
				Version: "1.0.0",
				Kind:    bcn.Kind("future"),
				Main:    "main.lua",
			},
			hostVersion: "0.5.0-alpha.9",
			wantOK:      false,
			wantCode:    bcn.PluginCompatibilityUnsupportedKind,
		},
		{
			name: "api_version takes precedence over unsupported kind",
			manifest: bcn.Manifest{
				Name:       "future-api-and-kind",
				Version:    "1.0.0",
				Kind:       bcn.Kind("future"),
				APIVersion: intPtr(2),
				Main:       "main.lua",
			},
			hostVersion: "0.5.0-alpha.9",
			wantOK:      false,
			wantCode:    bcn.PluginCompatibilityProtocol,
		},
		{
			name: "min_bcn_version takes precedence over unsupported kind",
			manifest: bcn.Manifest{
				Name:          "future-ver-and-kind",
				Version:       "1.0.0",
				Kind:          bcn.Kind("future"),
				MinBCNVersion: strPtr("99.0.0"),
				Main:          "main.lua",
			},
			hostVersion:  "0.5.0-alpha.9",
			wantOK:       false,
			wantCode:     bcn.PluginCompatibilityBCNVersion,
			wantRequired: "99.0.0",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := bcn.CheckPluginCompatibility(tc.manifest, tc.hostVersion)
			if got.Compatible != tc.wantOK || got.Code != tc.wantCode || got.RequiredVersion != tc.wantRequired {
				t.Fatalf("CheckPluginCompatibility = %+v, want compatible=%v code=%q required=%q", got, tc.wantOK, tc.wantCode, tc.wantRequired)
			}
			if tc.wantOK && (got.Err() != nil || got.Reason() != "") {
				t.Fatalf("compatible result returned err=%v reason=%q", got.Err(), got.Reason())
			}
			if !tc.wantOK {
				if !errors.Is(got.Err(), bcn.ErrIncompatible) {
					t.Fatalf("incompatible Err() = %v, want wrapping ErrIncompatible", got.Err())
				}
				if got.Reason() == "" {
					t.Fatal("incompatible Reason() is empty")
				}
			}
		})
	}
}

func TestSDKRejectsIncompatibleLuaPlugin(t *testing.T) {
	incompatible := &bcn.LuaPlugin{
		Manifest: bcn.Manifest{
			Name:          "too-new",
			Version:       "1.0.0",
			Kind:          bcn.KindChannel,
			APIVersion:    intPtr(1),
			MinBCNVersion: strPtr("99.0.0"),
			Main:          "main.lua",
		},
		Files: fstest.MapFS{"main.lua": {Data: []byte("local bcn = require 'bcn'\nbcn.start({})\n")}},
	}
	if _, err := bcn.New(bcn.WithHome(t.TempDir()), bcn.WithPlugin(incompatible)); !errors.Is(err, bcn.ErrIncompatible) {
		t.Fatalf("bcn.New(incompatible LuaPlugin) = %v, want ErrIncompatible", err)
	}

	// GoPlugin is not compatibility-checked and loads cleanly alongside compatible Lua plugins.
	good := luaPackage("good", "1")
	n := pluginNode(t, good, newTestHarness().plugin("go-harness"))
	workspace := t.TempDir()
	started, err := nodeCall(t, n, ".plugins", "start", "good-1", "good", "agent-1", workspace)
	if err != nil || started[0] != "ok" {
		t.Fatalf("start good: %v %v", started, err)
	}

	// Node.Apply rejects incompatible LuaPlugin atomically without disrupting running plugins.
	if err := n.Apply(t.Context(), good, incompatible); !errors.Is(err, bcn.ErrIncompatible) {
		t.Fatalf("Apply(incompatible LuaPlugin) = %v, want ErrIncompatible", err)
	}
	echo, err := nodeCall(t, n, started[1].(string), "echo", "still-alive")
	if err != nil || len(echo) != 1 || echo[0] != "still-alive" {
		t.Fatalf("running plugin affected by rejected Apply: %v %v", echo, err)
	}
}

func TestIncompatiblePluginIsolation(t *testing.T) {
	compat := bcn.CheckPluginCompatibility(bcn.Manifest{
		Name:          "future-harness",
		Version:       "2.0.0",
		Kind:          bcn.KindHarness,
		MinBCNVersion: strPtr("99.0.0"),
		Main:          "main.lua",
	}, bcn.Version)
	marker := &bcn.IncompatiblePlugin{
		Name:          "future-harness",
		Version:       "2.0.0",
		Kind:          bcn.KindHarness,
		Compatibility: compat,
	}
	ch := &testChannel{prepared: map[string]map[any]any{}}
	socket, _, _ := startNode(t, &memory{},
		bcn.WithPlugin(ch.plugin("telegram")),
		bcn.WithPlugin(newTestHarness().plugin("codex")),
		bcn.WithPlugin(marker),
	)

	// agent-configuration.inspect returns structured incompatibility instead of "is not installed".
	raw, err := remote(socket, "agent-configuration", "inspect", "future-harness")
	if err != nil {
		t.Fatalf("agent-configuration.inspect(future-harness): %v", err)
	}
	res, ok := raw.(map[string]any)
	if !ok {
		t.Fatalf("inspect result = %#v, want map", raw)
	}
	if res["available"] != false || res["compatible"] != false || res["version"] != "2.0.0" {
		t.Fatalf("inspect result = %#v", res)
	}
	errMsg, _ := res["error"].(string)
	if !strings.Contains(errMsg, "99.0.0") || strings.Contains(errMsg, "not installed") {
		t.Fatalf("inspect error = %q, want incompatibility reason", errMsg)
	}
	cMap, ok := res["compatibility"].(map[string]any)
	if !ok || cMap["compatible"] != false || cMap["code"] != string(bcn.PluginCompatibilityBCNVersion) || cMap["required_version"] != "99.0.0" {
		t.Fatalf("inspect compatibility = %#v", res["compatibility"])
	}
	for _, field := range []string{"models", "skills", "mcp_servers"} {
		if arr, ok := res[field].([]any); !ok || len(arr) != 0 {
			t.Fatalf("inspect %s = %#v, want empty array", field, res[field])
		}
	}

	// Direct .plugins start on an incompatible marker reports incompatibility rather than "is not installed".
	n := pluginNode(t, luaPackage("healthy", "1"), marker)
	started, err := nodeCall(t, n, ".plugins", "start", "h-1", "healthy", "agent-1", t.TempDir())
	if err != nil || started[0] != "ok" {
		t.Fatalf("healthy plugin did not start alongside incompatible marker: %v %v", started, err)
	}
	badStart, err := nodeCall(t, n, ".plugins", "start", "bad-1", "future-harness", "agent-1", t.TempDir(), "harness")
	if err != nil || len(badStart) < 2 || badStart[0] != "error" {
		t.Fatalf("incompatible start = %v %v, want error response", badStart, err)
	}
	msg, _ := badStart[1].(string)
	if !strings.Contains(msg, "incompatible") || !strings.Contains(msg, "99.0.0") || strings.Contains(msg, "not installed") {
		t.Fatalf("incompatible start message = %q", msg)
	}
}
