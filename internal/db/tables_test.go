package db

import (
	"strings"
	"testing"
)

func TestNewTablesDefaultAndPrefixed(t *testing.T) {
	def, err := NewTables("")
	if err != nil {
		t.Fatalf("NewTables empty: %v", err)
	}
	if def.Prefix != "" || def.ChannelSessions != "channel_sessions" || def.Threads != "threads" ||
		def.Messages != "messages" || def.MessageSearch != "message_search" ||
		def.InboundAttachments != "inbound_attachments" || def.ConsumerCursors != "consumer_cursors" ||
		def.Reminders != "reminders" || def.RuntimeAttempts != "runtime_attempts" || def.Settings != "settings" {
		t.Fatalf("unexpected default tables: %+v", def)
	}

	pref, err := NewTables("app_bcn_")
	if err != nil {
		t.Fatalf("NewTables prefixed: %v", err)
	}
	if pref.Prefix != "app_bcn_" || pref.ChannelSessions != "app_bcn_channel_sessions" ||
		pref.Threads != "app_bcn_threads" || pref.Messages != "app_bcn_messages" ||
		pref.MessageSearch != "app_bcn_message_search" || pref.InboundAttachments != "app_bcn_inbound_attachments" ||
		pref.ConsumerCursors != "app_bcn_consumer_cursors" || pref.Reminders != "app_bcn_reminders" ||
		pref.RuntimeAttempts != "app_bcn_runtime_attempts" || pref.Settings != "app_bcn_settings" {
		t.Fatalf("unexpected prefixed tables: %+v", pref)
	}

	if norm := (Tables{}).Normalize(); norm != def {
		t.Fatalf("zero Normalize = %+v, want %+v", norm, def)
	}
}

func TestValidateTablePrefixRejectsUnsafeValues(t *testing.T) {
	bad := []string{
		"123_",
		"app-prefix_",
		"app.prefix_",
		"app prefix_",
		"app;DROP TABLE messages;--",
		"app`_",
		"app\"_",
		"app'_",
		"中文_",
		strings.Repeat("a", 41),
	}
	for _, p := range bad {
		if _, err := NewTables(p); err == nil {
			t.Errorf("NewTables(%q) succeeded, want validation error", p)
		}
	}
}
