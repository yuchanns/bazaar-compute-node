package main

import (
	"fmt"
	"strings"
	"testing"

	"github.com/yuchanns/bazaar-compute-node/internal/config"
)

func TestLanguageSurvivesEveryMigrationBoundary(t *testing.T) {
	data := []byte(strings.Replace(v1Config, "[node]", "[node]\nlang = \"zh-CN\"", 1))
	home := t.TempDir()
	migration := configMigration{Context: t.Context(), home: home}
	for _, version := range configurationVersions().versions {
		if version.fromPrevious != nil {
			var err error
			data, err = version.fromPrevious(&migration, data)
			if err != nil {
				t.Fatal(err)
			}
		}
		document := append([]byte(fmt.Sprintf("version = %q\n", version.number)), data...)
		out, _, err := convertConfig(t.Context(), document, home)
		if err != nil {
			t.Fatal(err)
		}
		cfg, err := config.Parse(out)
		if err != nil || cfg.Lang != "zh-CN" {
			t.Fatalf("v%s language=%q error=%v", version.number, cfg.Lang, err)
		}
		encoded, err := cfg.Encode()
		if err != nil {
			t.Fatal(err)
		}
		roundtrip, err := config.Parse(encoded)
		if err != nil || roundtrip.Lang != cfg.Lang {
			t.Fatal("configuration edit loses language")
		}
	}
}
