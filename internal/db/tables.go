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
	Prefix             string
	ChannelSessions    string
	Threads            string
	Messages           string
	MessageSearch      string
	InboundAttachments string
	ConsumerCursors    string
	Reminders          string
	RuntimeAttempts    string
	Settings           string
}

// ValidateTablePrefix checks that prefix is either empty or a plain ASCII SQL
// identifier prefix matching ^[A-Za-z_][A-Za-z0-9_]*$ with length at most 40 bytes.
func ValidateTablePrefix(prefix string) error {
	if prefix == "" {
		return nil
	}
	if len(prefix) > maxTablePrefixLen {
		return fmt.Errorf("db: table prefix %q exceeds maximum length %d", prefix, maxTablePrefixLen)
	}
	if !tablePrefixPattern.MatchString(prefix) {
		return fmt.Errorf("db: invalid table prefix %q: must match ^[A-Za-z_][A-Za-z0-9_]*$", prefix)
	}
	return nil
}

// NewTables validates prefix and returns the physical Core table names.
func NewTables(prefix string) (Tables, error) {
	if err := ValidateTablePrefix(prefix); err != nil {
		return Tables{}, err
	}
	return Tables{
		Prefix:             prefix,
		ChannelSessions:    prefix + "channel_sessions",
		Threads:            prefix + "threads",
		Messages:           prefix + "messages",
		MessageSearch:      prefix + "message_search",
		InboundAttachments: prefix + "inbound_attachments",
		ConsumerCursors:    prefix + "consumer_cursors",
		Reminders:          prefix + "reminders",
		RuntimeAttempts:    prefix + "runtime_attempts",
		Settings:           prefix + "settings",
	}, nil
}

// DefaultTables returns the default unprefixed Core table names.
func DefaultTables() Tables {
	t, _ := NewTables("")
	return t
}

// Normalize fills in default table names when t is zero-valued.
func (t Tables) Normalize() Tables {
	if t.Messages == "" {
		return DefaultTables()
	}
	return t
}
