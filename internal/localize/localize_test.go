package localize

import (
	"runtime"
	"testing"
	"testing/fstest"
)

func TestLanguageSelectionAndFallback(t *testing.T) {
	if runtime.GOOS == "linux" {
		for _, key := range []string{"LC_ALL", "LC_MESSAGES", "LANGUAGE"} {
			t.Setenv(key, "")
		}
		t.Setenv("LANG", "zh_CN.UTF-8")
		if lang, err := Resolve(""); err != nil || lang != "zh-CN" {
			t.Fatalf("system language: %s %v", lang, err)
		}
	}
	if lang, err := Resolve("en-US"); err != nil || lang != "en-US" {
		t.Fatalf("explicit: %s %v", lang, err)
	}
	catalog := New("fr")
	if err := catalog.Add(fstest.MapFS{"en.json": {Data: []byte(`{"count":{"one":"{{.PluralCount}} item","other":"{{.PluralCount}} items"}}`)}}, map[string]string{"en": "en.json"}); err != nil {
		t.Fatal(err)
	}
	if got, err := catalog.Text("count", "", nil, 2); err != nil || got != "2 items" {
		t.Fatalf("plural fallback: %s %v", got, err)
	}
}
