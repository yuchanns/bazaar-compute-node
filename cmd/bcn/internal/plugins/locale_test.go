package plugins

import "testing"

func TestPackValidationAndLocalizedOptions(t *testing.T) {
	store := Store{Dir: t.TempDir()}
	pkg, err := open(t, store, map[string]string{
		"plugin.toml": manifest("1.0.0", "description = \"English description\"\n[locales]\nen = \"en.json\"\nzh-CN = \"zh-CN.json\"\n[options.model]\ntype = \"string\"\ndescription = \"Model\"\nrequired = true"),
		"main.lua":    "", "en.json": `{}`, "zh-CN.json": `{"plugin.description":"插件介绍","options.model.description":"模型"}`,
	})
	if err != nil {
		t.Fatal(err)
	}
	m, err := pkg.Localized("zh-CN")
	if err != nil || m.Description != "插件介绍" || m.Options["model"].Description != "模型" || !m.Options["model"].Required {
		t.Fatalf("localized manifest: %+v %v", m, err)
	}
	if pkg.Manifest.Options["model"].Description != "Model" {
		t.Fatal("modified original option schema")
	}
	pack := map[string]string{"plugin.toml": "name = \"chinese\"\nversion = \"1.0.0\"\nkind = \"locale\"\n[locales]\nzh-CN = \"zh-CN.json\"", "zh-CN.json": `{"approval.approve":"同意"}`}
	if _, err := open(t, store, pack); err != nil {
		t.Fatal(err)
	}
	pack["plugin.toml"] += "\n[permissions]\nnetwork = [\"example.com\"]"
	if _, err := open(t, store, pack); err == nil {
		t.Fatal("locale package accepted executable permissions")
	}
}
