package config

import (
	"reflect"
	"strings"
	"testing"
)

const sample = `[logging]
level = "debug"

[[agents]]
id = "a1"
name = "kana"
mode = "session"
sandbox = "danger-full-access"
idle_timeout = 30
harness = [{ kind = "claudecode", model = "opus" }]

[[agents.channel]]
kind = "telegram"
`

func TestParseKeepsOtherSectionsAndRoundTrips(t *testing.T) {
	c, err := Parse([]byte(sample))
	if err != nil {
		t.Fatal(err)
	}
	if a := c.Agents[0]; a.Sandbox != "danger-full-access" || a.IdleTimeout != 30 || a.Harness[0]["model"] != "opus" {
		t.Fatalf("agent %+v", a)
	}
	encoded, err := c.Encode()
	if err != nil {
		t.Fatal(err)
	}
	again, err := Parse(encoded)
	if err != nil || again.Agents[0].Name != "kana" || again.Section("logging").(map[string]any)["level"] != "debug" {
		t.Fatalf("round trip %+v %v\n%s", again, err, encoded)
	}
}

func TestParseRejectsWhat03Rejects(t *testing.T) {
	for name, doc := range map[string]string{
		"bad id":           strings.Replace(sample, `id = "a1"`, `id = "-a"`, 1),
		"no channel":       strings.Replace(sample, "[[agents.channel]]\nkind = \"telegram\"\n", "", 1),
		"bad mode":         strings.Replace(sample, `mode = "session"`, `mode = "solo"`, 1),
		"bad sandbox":      strings.Replace(sample, `sandbox = "danger-full-access"`, `sandbox = "open"`, 1),
		"negative idle":    strings.Replace(sample, `idle_timeout = 30`, `idle_timeout = -1`, 1),
		"nan idle":         strings.Replace(sample, `idle_timeout = 30`, `idle_timeout = nan`, 1),
		"inf idle":         strings.Replace(sample, `idle_timeout = 30`, `idle_timeout = inf`, 1),
		"neg inf idle":     strings.Replace(sample, `idle_timeout = 30`, `idle_timeout = -inf`, 1),
		"nan provider opt": strings.Replace(sample, `model = "opus"`, `model = "opus", timeout = nan`, 1),
		"inf provider opt": strings.Replace(sample, `model = "opus"`, `model = "opus", timeout = inf`, 1),
		"duplicate":        sample + strings.Replace(sample[strings.Index(sample, "[[agents]]"):], `id = "a1"`, `id = "a2"`, 1),
	} {
		if _, err := Parse([]byte(doc)); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
}

func TestAddEditRemoveKeepIDs(t *testing.T) {
	c, _ := Parse([]byte(sample))
	c, added, err := c.Add(Agent{Name: "arima", Channel: []Provider{{"kind": "lark"}}, Harness: []Provider{{"kind": "codex"}}})
	if err != nil || added.ID == "" || added.Mode != "session" {
		t.Fatalf("add %+v %v", added, err)
	}
	c, edited, err := c.Edit("arima", func(a *Agent) { a.Name, a.ID = "yuki", "forged" })
	if err != nil || edited.ID != added.ID {
		t.Fatalf("edit %+v %v", edited, err)
	}
	if _, err := c.Select("arima"); err == nil {
		t.Fatal("old name still selects")
	}
	c, removed, err := c.Remove(added.ID)
	if err != nil || removed.Name != "yuki" || len(c.Agents) != 1 {
		t.Fatalf("remove %+v %v", removed, err)
	}
}

func TestAddCustomAndDuplicateAgentID(t *testing.T) {
	c, _ := Parse([]byte(sample))
	c, added, err := c.Add(Agent{
		ID:      "conv-42",
		Name:    "arima",
		Channel: []Provider{{"kind": "lark"}},
		Harness: []Provider{{"kind": "codex"}},
	})
	if err != nil || added.ID != "conv-42" || added.Mode != "session" {
		t.Fatalf("add custom id = %+v, %v", added, err)
	}
	if _, _, err := c.Add(Agent{
		ID:      "conv-42",
		Name:    "other",
		Channel: []Provider{{"kind": "lark"}},
		Harness: []Provider{{"kind": "codex"}},
	}); err == nil || !strings.Contains(err.Error(), "unique") {
		t.Fatalf("duplicate custom id = %v, want unique error", err)
	}
	for _, bad := range []string{"../escape", "bad id", "-leading"} {
		if _, _, err := c.Add(Agent{
			ID:      bad,
			Name:    "bad-" + bad,
			Channel: []Provider{{"kind": "lark"}},
			Harness: []Provider{{"kind": "codex"}},
		}); err == nil {
			t.Errorf("Add accepted invalid custom id %q", bad)
		}
	}
}

func TestAgentFromMapAndLuaRejectNonNumericIdleTimeout(t *testing.T) {
	baseMap := map[string]any{
		"name":         "kana",
		"mode":         "session",
		"idle_timeout": "30s",
		"channel":      []any{map[string]any{"kind": "telegram"}},
		"harness":      []any{map[string]any{"kind": "codex"}},
	}
	if _, err := AgentFromMap(baseMap); err == nil {
		t.Fatal("AgentFromMap accepted non-numeric idle_timeout string")
	}
	baseMap["idle_timeout"] = true
	if _, err := AgentFromMap(baseMap); err == nil {
		t.Fatal("AgentFromMap accepted boolean idle_timeout")
	}
	baseMap["idle_timeout"] = int64(30)
	baseMap["mode"] = int64(1)
	if _, err := AgentFromMap(baseMap); err == nil {
		t.Fatal("AgentFromMap accepted non-string mode")
	}

	luaTbl := map[any]any{
		"name":         "kana",
		"mode":         "session",
		"idle_timeout": "30s",
	}
	if _, err := AgentFromLua(luaTbl); err == nil {
		t.Fatal("AgentFromLua accepted non-numeric idle_timeout string")
	}
}

func TestParseStarlinkRoundTripAndValidation(t *testing.T) {
	doc := sample + `
[[starlink]]
kind = "starlink-legacy"
server = "http://127.0.0.1:8765"
token_env = "LOCAL_STARLINK_TOKEN"

[[starlink]]
kind = "starlink-legacy"
server = "https://bazaar.example.com"
token_env = "REMOTE_STARLINK_TOKEN"

[[starlink]]
kind = "starlink"
server = "https://next.example.com"
`
	c, err := Parse([]byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Starlink) != 3 {
		t.Fatalf("len(Starlink) = %d, want 3: %+v", len(c.Starlink), c.Starlink)
	}
	if c.Starlink[0].Kind() != "starlink-legacy" || c.Starlink[0]["server"] != "http://127.0.0.1:8765" || c.Starlink[0]["token_env"] != "LOCAL_STARLINK_TOKEN" {
		t.Fatalf("unexpected starlink[0]: %+v", c.Starlink[0])
	}
	if c.Starlink[1].Kind() != "starlink-legacy" || c.Starlink[1]["server"] != "https://bazaar.example.com" || c.Starlink[1]["token_env"] != "REMOTE_STARLINK_TOKEN" {
		t.Fatalf("unexpected starlink[1]: %+v", c.Starlink[1])
	}
	if c.Starlink[2].Kind() != "starlink" || c.Starlink[2]["server"] != "https://next.example.com" {
		t.Fatalf("unexpected starlink[2]: %+v", c.Starlink[2])
	}
	encoded, err := c.Encode()
	if err != nil {
		t.Fatal(err)
	}
	again, err := Parse(encoded)
	if err != nil || len(again.Starlink) != 3 ||
		again.Starlink[0]["server"] != "http://127.0.0.1:8765" ||
		again.Starlink[1]["server"] != "https://bazaar.example.com" ||
		again.Starlink[2].Kind() != "starlink" {
		t.Fatalf("round trip %+v %v\n%s", again.Starlink, err, encoded)
	}
	for name, bad := range map[string]string{
		"single table":     sample + "\n[starlink]\nkind = \"starlink-legacy\"\nserver = \"https://bazaar.example.com\"\n",
		"missing kind":     sample + "\n[[starlink]]\nserver = \"https://bazaar.example.com\"\n",
		"second bad kind":  sample + "\n[[starlink]]\nkind = \"starlink-legacy\"\n[[starlink]]\nserver = \"https://bazaar.example.com\"\n",
		"non-finite float": sample + "\n[[starlink]]\nkind = \"starlink\"\ntimeout = nan\n",
	} {
		if _, err := Parse([]byte(bad)); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
}

func TestPluginOptionsAndEffectiveProviders(t *testing.T) {
	c, err := Parse([]byte(sample))
	if err != nil {
		t.Fatal(err)
	}
	c, err = c.SetPluginOptions("starlink", "demo-sl", map[string]any{"server": "https://a.test", "token": "t1"})
	if err != nil {
		t.Fatal(err)
	}
	c, err = c.SetPluginOptions("starlink", "demo-sl", map[string]any{"token_env": "SL_TOKEN"})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(c.Starlink, []Provider{{"kind": "demo-sl", "server": "https://a.test", "token_env": "SL_TOKEN"}}) {
		t.Fatalf("starlink = %#v", c.Starlink)
	}

	c, err = c.SetPluginOptions("channel", "telegram", map[string]any{"token_env": "TG_DEFAULT", "parse_mode": "HTML"})
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := c.Encode()
	if err != nil {
		t.Fatal(err)
	}
	again, err := Parse(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(again.Plugins["telegram"], map[string]any{"token_env": "TG_DEFAULT", "parse_mode": "HTML"}) {
		t.Fatalf("round-trip plugins = %#v", again.Plugins)
	}

	got := effectiveProvidersToLua([]Provider{
		{"kind": "telegram"},
		{"kind": "telegram", "token": "override"},
	}, again.Plugins)
	want := []any{
		map[string]any{"kind": "telegram", "token_env": "TG_DEFAULT", "parse_mode": "HTML"},
		map[string]any{"kind": "telegram", "token": "override", "parse_mode": "HTML"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("effectiveProvidersToLua = %#v, want %#v", got, want)
	}

	if _, err := again.SetPluginOptions("locale", "zh", map[string]any{"a": "b"}); err == nil {
		t.Fatal("locale accepted options")
	}
	if _, err := again.SetPluginOptions("starlink", "demo-sl", map[string]any{"token": "a", "token_env": "B"}); err == nil {
		t.Fatal("both field and field_env accepted")
	}
	again.Starlink = append(again.Starlink, Provider{"kind": "demo-sl", "server": "https://b.test"})
	if _, err := again.SetPluginOptions("starlink", "demo-sl", map[string]any{"token": "x"}); err == nil {
		t.Fatal("ambiguous multiple starlink entries accepted")
	}
}
