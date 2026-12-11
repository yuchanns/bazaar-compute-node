package bcn

import (
	"strings"
	"testing"

	"golang.org/x/mod/semver"
)

func TestVersionIsValidSemVer(t *testing.T) {
	if Version == "" || Version == "dev" {
		t.Fatalf("Version = %q, want a valid semantic version", Version)
	}
	if strings.HasPrefix(Version, "v") {
		t.Fatalf("Version = %q must not have a leading v", Version)
	}
	v := "v" + Version
	if !semver.IsValid(v) {
		t.Fatalf("Version = %q is not valid SemVer", Version)
	}
	if semver.Canonical(v) != strings.TrimSuffix(v, semver.Build(v)) {
		t.Fatalf("Version = %q is not canonical SemVer", Version)
	}
}

func TestCleanBuildVersion(t *testing.T) {
	cases := map[string]string{
		"":                                                   "",
		"   ":                                                "",
		"(devel)":                                            "",
		"v0.5.0-alpha.9":                                     "0.5.0-alpha.9",
		"0.5.0-alpha.9":                                      "0.5.0-alpha.9",
		"v0.5.0-alpha.9.0.20261208094253-3790a0ae5ad3+dirty": "0.5.0-alpha.9.0.20261208094253-3790a0ae5ad3+dirty",
	}
	for in, want := range cases {
		if got := cleanBuildVersion(in); got != want {
			t.Errorf("cleanBuildVersion(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestVersionCompatibleWithSelfAndPseudoVersion(t *testing.T) {
	min := defaultVersion
	api := PluginAPIVersion
	m := Manifest{
		Name:          "demo",
		Version:       "1.0.0",
		Kind:          KindChannel,
		APIVersion:    &api,
		MinBCNVersion: &min,
		Main:          "main.lua",
	}
	if c := CheckPluginCompatibility(m, Version); !c.Compatible {
		t.Fatalf("CheckPluginCompatibility against Version %q = %+v", Version, c)
	}
	pseudo := defaultVersion + ".0.20261208094253-3790a0ae5ad3+dirty"
	if c := CheckPluginCompatibility(m, pseudo); !c.Compatible {
		t.Fatalf("CheckPluginCompatibility against pseudo-version %q = %+v", pseudo, c)
	}
}
