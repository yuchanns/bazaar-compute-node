package upgrade_test

import (
	"testing"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/upgrade"
)

func TestCompareVersions(t *testing.T) {
	if upgrade.CompareVersions("0.4.0", "0.4.1") >= 0 {
		t.Fatal("expected 0.4.0 < 0.4.1")
	}
	if upgrade.CompareVersions("v0.4.1", "0.4.1") != 0 {
		t.Fatal("expected v0.4.1 == 0.4.1")
	}
	if upgrade.CompareVersions("0.4.0", "0.4.0-rc.1") <= 0 {
		t.Fatal("expected release 0.4.0 > prerelease 0.4.0-rc.1")
	}
	if upgrade.CompareVersions("0.4.0-rc.10", "0.4.0-rc.2") <= 0 {
		t.Fatal("expected 0.4.0-rc.10 > 0.4.0-rc.2 (numeric SemVer prerelease comparison)")
	}
	if upgrade.CompareVersions("1.0.0", "0.9.9") <= 0 {
		t.Fatal("expected 1.0.0 > 0.9.9")
	}
}

func TestIsReleaseTagRejectsAllGoPseudoVersionForms(t *testing.T) {
	valid := []string{"v0.4.0", "v0.4.0-rc.1", "v1.2.3-beta.2", "0.4.1"}
	for _, v := range valid {
		if !upgrade.IsReleaseTag(v) {
			t.Errorf("expected IsReleaseTag(%q) == true", v)
		}
	}
	invalid := []string{
		"v0.0.0-20261128115837-71fd02fd9fb8",
		"v0.2.4-0.20261128115837-71fd02fd9fb8",
		"v0.4.0-rc.1.0.20261128115837-71fd02fd9fb8",
		"(devel)",
	}
	for _, v := range invalid {
		if upgrade.IsReleaseTag(v) {
			t.Errorf("expected IsReleaseTag(%q) == false", v)
		}
	}
}
