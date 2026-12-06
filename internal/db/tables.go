package db

import (
	"fmt"
	"regexp"
)

const maxTablePrefixLen = 40

var tablePrefixPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// Tables holds the physical SQL table names for Core storage derived from a validated
// table name prefix. An empty prefix preserves the default table names.
type Tables struct {
	ChannelSessions    string
	Threads            string
	Messages           string
	InboundAttachments string
	ConsumerCursors    string
	Reminders          string
	RuntimeAttempts    string
	Settings           string
	ChannelValues      string
}

// NewTables validates prefix and returns the physical Core table names.
// A non-empty prefix must match ^[A-Za-z_][A-Za-z0-9_]*$ and be at most 40 bytes.
func NewTables(prefix string) (Tables, error) {
	if prefix != "" {
		if len(prefix) > maxTablePrefixLen {
			return Tables{}, fmt.Errorf("db: table prefix %q exceeds maximum length %d", prefix, maxTablePrefixLen)
		}
		if !tablePrefixPattern.MatchString(prefix) {
			return Tables{}, fmt.Errorf("db: invalid table prefix %q: must match ^[A-Za-z_][A-Za-z0-9_]*$", prefix)
		}
	}
	return Tables{
		ChannelSessions:    prefix + "channel_sessions",
		Threads:            prefix + "threads",
		Messages:           prefix + "messages",
		InboundAttachments: prefix + "inbound_attachments",
		ConsumerCursors:    prefix + "consumer_cursors",
		Reminders:          prefix + "reminders",
		RuntimeAttempts:    prefix + "runtime_attempts",
		Settings:           prefix + "settings",
		ChannelValues:      prefix + "channel_values",
	}, nil
}

// DefaultTables returns the default unprefixed Core table names.
func DefaultTables() Tables {
	t, _ := NewTables("")
	return t
}
