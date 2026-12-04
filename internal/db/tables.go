package db

import "fmt"

const maxTablePrefixLen = 40

// Tables holds the physical SQL table names for Core storage, derived from an
// optional table prefix. Empty prefix produces the default table names.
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

// ValidateTablePrefix checks that prefix is either empty or an unquoted ASCII SQL
// identifier prefix matching ^[A-Za-z_][A-Za-z0-9_]*$ short enough to keep all
// derived Core table names within standard 63-byte identifier limits.
func ValidateTablePrefix(prefix string) error {
	if prefix == "" {
		return nil
	}
	if len(prefix) > maxTablePrefixLen {
		return fmt.Errorf("db: table prefix %q exceeds maximum length of %d bytes", prefix, maxTablePrefixLen)
	}
	for i := 0; i < len(prefix); i++ {
		c := prefix[i]
		letter := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
		digit := c >= '0' && c <= '9'
		if i == 0 && !letter {
			return fmt.Errorf("db: invalid table prefix %q: must start with an ASCII letter or underscore", prefix)
		}
		if !letter && !digit {
			return fmt.Errorf("db: invalid table prefix %q: must contain only ASCII letters, digits, and underscores", prefix)
		}
	}
	return nil
}

// NewTables validates prefix and returns the prefixed Core storage table names.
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

// DefaultTables returns the default unprefixed Core storage table names.
func DefaultTables() Tables {
	t, _ := NewTables("")
	return t
}

// Normalize returns DefaultTables when t is the zero value, otherwise t unchanged.
func (t Tables) Normalize() Tables {
	if t.Messages == "" {
		return DefaultTables()
	}
	return t
}
