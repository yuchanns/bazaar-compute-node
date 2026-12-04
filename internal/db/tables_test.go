package db

import (
	"strings"
	"testing"
)

func TestValidateTablePrefixAndNewTables(t *testing.T) {
	def, err := NewTables("")
	if err != nil {
		t.Fatal(err)
	}
	if def.Prefix != "" || def.Messages != "messages" || def.MessageSearch != "message_search" ||
		def.ChannelSessions != "channel_sessions" || def.Threads != "threads" ||
		def.InboundAttachments != "inbound_attachments" || def.ConsumerCursors != "consumer_cursors" ||
		def.Reminders != "reminders" || def.RuntimeAttempts != "runtime_attempts" || def.Settings != "settings" {
		t.Fatalf("unexpected default tables: %+v", def)
	}

	prefixed, err := NewTables("app_")
	if err != nil {
		t.Fatal(err)
	}
	if prefixed.Prefix != "app_" || prefixed.Messages != "app_messages" || prefixed.MessageSearch != "app_message_search" ||
		prefixed.ChannelSessions != "app_channel_sessions" || prefixed.Threads != "app_threads" ||
		prefixed.InboundAttachments != "app_inbound_attachments" || prefixed.ConsumerCursors != "app_consumer_cursors" ||
		prefixed.Reminders != "app_reminders" || prefixed.RuntimeAttempts != "app_runtime_attempts" ||
		prefixed.Settings != "app_settings" {
		t.Fatalf("unexpected prefixed tables: %+v", prefixed)
	}

	for _, valid := range []string{"", "a", "_", "_tenant_1_", "App2_", strings.Repeat("a", maxTablePrefixLen)} {
		if err := ValidateTablePrefix(valid); err != nil {
			t.Errorf("ValidateTablePrefix(%q) = %v, want nil", valid, err)
		}
	}
	for _, invalid := range []string{
		"1app_",
		"app-1_",
		"app.x_",
		"app x",
		"app;DROP",
		"app`",
		`app"`,
		"app'",
		strings.Repeat("a", maxTablePrefixLen+1),
	} {
		if err := ValidateTablePrefix(invalid); err == nil {
			t.Errorf("ValidateTablePrefix(%q) = nil, want error", invalid)
		}
	}
}
